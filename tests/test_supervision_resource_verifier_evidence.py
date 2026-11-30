"""The G17 probe only reads already persisted exact cleanup receipts."""
import contextlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.admission import AdmissionCancelled, AdmissionPool


spec = importlib.util.spec_from_file_location(
    'resource_probe', Path(__file__).resolve().parents[1] / 'scripts' / 'verify_agent_supervision_resources.py')
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class SupervisionResourceVerifierEvidenceTests(unittest.TestCase):
    def test_case_selection_keeps_default_and_diagnostic_scopes_separate(self):
        self.assertEqual(probe.selected_resource_cases('all'),
                         (('resources_limited', True), ('resources_disabled', False)))
        self.assertEqual(probe.selected_resource_cases('resources_limited'),
                         (('resources_limited', True),))
        self.assertEqual(probe.selected_resource_cases('resources_disabled'),
                         (('resources_disabled', False),))

    def test_cli_selection_preserves_not_run_and_original_budget(self):
        program = '''
import importlib.util, sys
spec = importlib.util.spec_from_file_location("probe", sys.argv[1])
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
def fake(output, executable, model, provider_resources, seconds, limited):
    return {"status": "passed", "seconds": seconds, "limited": limited}
probe.collect_resources = fake
sys.argv = ["probe", "--output", sys.argv[2], "--seconds", "123"] + sys.argv[3:]
raise SystemExit(probe.main())
'''
        script = str(Path(__file__).resolve().parents[1] / 'scripts' / 'verify_agent_supervision_resources.py')
        with tempfile.TemporaryDirectory() as temp:
            for case, selected in [('all', {'resources_limited', 'resources_disabled'}),
                                   ('resources_limited', {'resources_limited'}),
                                   ('resources_disabled', {'resources_disabled'})]:
                output = Path(temp) / case
                args = [] if case == 'all' else ['--case', case]
                process = subprocess.run([sys.executable, '-I', '-c', program, script, str(output), *args],
                                         capture_output=True, text=True, timeout=10)
                self.assertEqual(process.returncode, 1, process.stderr)
                report = json.loads((output / 'report.json').read_text())
                for key in ('resources_limited', 'resources_disabled'):
                    self.assertEqual(report[key]['status'], 'passed' if key in selected else 'not_run')
                    if key in selected:
                        self.assertEqual(report[key]['seconds'], 123)
                self.assertEqual(report['G17']['status'], 'not_run')
                self.assertEqual(report['supervision']['status'], 'not_run')

    def test_outer_failure_keeps_checkpoints_and_exception_types_without_messages(self):
        def failure(*args, trace, **kwargs):
            trace.update(checkpoints=['application_opened', 'parent_submitted'])
            try:
                raise ValueError('sensitive provider detail')
            except ValueError as exc:
                raise RuntimeError('sensitive cleanup detail') from exc

        with patch.object(probe, 'run_resources', side_effect=failure):
            result = probe.collect_resources(Path('/tmp'), 'opencode', 'model', None, 360, False)
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['facts']['checkpoints'], ['application_opened', 'parent_submitted'])
        self.assertEqual(result['exception_chain_types'], ['RuntimeError', 'ValueError'])
        self.assertEqual(len(result['exception_probe_locations']), 2)
        self.assertEqual(result['exception_probe_locations'][0][0]['function'], 'collect_resources')
        self.assertEqual(result['exception_probe_locations'][1], [])
        self.assertNotIn('sensitive', json.dumps(result))

    def test_environment_failure_keeps_scenario_identity(self):
        with patch.object(probe, 'load_environment', side_effect=RuntimeError('private')):
            result = probe.collect_resources(Path('/tmp'), 'opencode', 'model', None, 360, False)
        self.assertEqual(result['facts'], {'limited': False, 'budget_seconds': 360, 'checkpoints': []})
        self.assertEqual(result['exception_type'], 'RuntimeError')
        self.assertEqual([location['function'] for location in result['exception_probe_locations'][0]],
                         ['collect_resources', 'run_resources'])
        self.assertTrue(all(type(location['line']) is int and location['line'] > 0
                            for location in result['exception_probe_locations'][0]))
        self.assertNotIn('private', json.dumps(result))

    def test_failure_diagnostics_follow_causes_without_exception_truthiness(self):
        class FalseCause(Exception):
            def __bool__(self):
                return False

        class ExplodingCause(Exception):
            def __bool__(self):
                raise RuntimeError('truthiness must not execute')

        for cause in (FalseCause('private'), ExplodingCause('private')):
            with self.subTest(cause=type(cause).__name__):
                failure = RuntimeError('private')
                failure.__cause__ = cause
                with patch.object(probe, 'run_resources', side_effect=failure):
                    result = probe.collect_resources(Path('/tmp'), 'opencode', 'model', None, 360, False)
                self.assertEqual(result['status'], 'failed')
                self.assertEqual(result['exception_chain_types'], ['RuntimeError', 'ExternalException'])
                self.assertEqual(len(result['exception_probe_locations']), 2)
                self.assertNotIn('private', json.dumps(result))

    def test_failure_diagnostics_do_not_record_dynamic_exception_class_name(self):
        dynamic_exception = type('provider-token-very-secret-987', (Exception,), {})
        with patch.object(probe, 'run_resources', side_effect=dynamic_exception('private')):
            result = probe.collect_resources(Path('/tmp'), 'opencode', 'model', None, 360, False)
        self.assertEqual(result['exception_type'], 'ExternalException')
        self.assertEqual(result['exception_chain_types'], ['ExternalException'])
        self.assertNotIn('secret', json.dumps(result))
        self.assertNotIn('private', json.dumps(result))

    def test_exit_failure_preserves_provisional_unknown(self):
        class FailingExit:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                raise RuntimeError('private cleanup detail')

        def failure(*args, trace, **kwargs):
            with FailingExit():
                return probe.scenario_result(trace, 'unknown', reason='proof unavailable')

        with patch.object(probe, 'run_resources', side_effect=failure):
            result = probe.collect_resources(Path('/tmp'), 'opencode', 'model', None, 360, True)
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['facts']['scenario_result_before_close'],
                         {'status': 'unknown', 'reason': 'proof unavailable'})
        self.assertEqual(result['exception_chain_types'], ['RuntimeError'])
        self.assertNotIn('private', json.dumps(result))

    def test_cleanup_observation_requires_exact_persisted_receipt(self):
        identity = dict(operation_id='op', invocation_id='inv', execution_id='exec',
                        lease_id='lease', attempt=1, fence=2, effect_id='effect', deadline=42.0)
        operation = {**identity, 'state': 'authorized', 'receipt': None}
        self.assertFalse(probe.persisted_native_cleanup([]))
        self.assertFalse(probe.persisted_native_cleanup([operation]))
        operation.update(state='cleaned', receipt={**identity, 'tree_cleanup': 'confirmed'})
        self.assertTrue(probe.persisted_native_cleanup([operation]))
        operation['receipt'] = {**operation['receipt'], 'attempt': True}
        self.assertFalse(probe.persisted_native_cleanup([operation]))
        operation['receipt'] = {**identity, 'tree_cleanup': 'confirmed', 'lease_id': 'another'}
        self.assertFalse(probe.persisted_native_cleanup([operation]))


    def test_live_native_state_and_identity_must_belong_to_same_operation(self):
        identity = dict(invocation_id='parent', execution_id='exec', lease_id='lease',
                        attempt=1, fence=2, effect_id='runtime:parent', deadline=42.0)
        exact_cleaned = {**identity, 'state': 'cleaned'}
        wrong_authorized = {**identity, 'lease_id': 'different', 'state': 'authorized'}
        self.assertFalse(probe.exact_live_native_operation([exact_cleaned, wrong_authorized], identity))
        self.assertTrue(probe.exact_live_native_operation([{**identity, 'state': 'authorized'}], identity))
        self.assertFalse(probe.exact_live_native_operation(
            [{**identity, 'attempt': True, 'state': 'authorized'}], identity))
        self.assertFalse(probe.exact_live_native_operation(
            [{**identity, 'effect_id': 'runtime:other', 'state': 'authorized'}], identity))
        self.assertFalse(probe.exact_live_native_operation(
            [{**identity, 'deadline': 43.0, 'state': 'authorized'}], identity))
        self.assertFalse(probe.exact_live_native_operation([], identity))

    def test_overlap_requires_live_exact_parent_and_gate(self):
        entry = {'parent_kernel_state': 'running', 'parent_gate_held': True,
                 'parent_exact_native_live': True}
        self.assertTrue(probe.exact_parent_overlap(entry))
        for key, value in [('parent_kernel_state', 'succeeded'),
                           ('parent_gate_held', False), ('parent_exact_native_live', False)]:
            self.assertFalse(probe.exact_parent_overlap({**entry, key: value}))

    def test_admission_identity_requires_exact_types_across_sources(self):
        identity = dict(effect_id='effect', execution_id='exec', lease_id='lease', attempt=1, fence=2)
        effect = SimpleNamespace(**identity)
        snapshot = SimpleNamespace(execution_id='exec', attempt=1, fence=2)
        self.assertTrue(probe.exact_admission_identity(effect, identity, snapshot))
        self.assertFalse(probe.exact_admission_identity(effect, {**identity, 'attempt': True}, snapshot))
        self.assertFalse(probe.exact_admission_identity(effect, identity,
            SimpleNamespace(execution_id='exec', attempt=True, fence=2)))

    def test_child_cleanup_requires_receipt_and_exact_execution_generation(self):
        identity = dict(invocation_id='child', execution_id='exec', lease_id='lease',
                        attempt=1, fence=2, effect_id='runtime:child', deadline=42.0)
        operation = {'operation_id': 'op', **identity, 'state': 'cleaned'}
        operation['receipt'] = {'operation_id': 'op', **identity, 'tree_cleanup': 'confirmed'}
        self.assertTrue(probe.exact_native_cleanup([operation], identity))
        self.assertFalse(probe.exact_native_cleanup([{**operation, 'receipt': None}], identity))
        self.assertFalse(probe.exact_native_cleanup([operation], {**identity, 'fence': 3}))
        self.assertFalse(probe.exact_native_cleanup([operation], {**identity, 'attempt': True}))
        self.assertFalse(probe.exact_native_cleanup([operation], {**identity, 'lease_id': 'old'}))
        self.assertFalse(probe.exact_native_cleanup([], identity))

    def test_before_grant_requires_exact_committed_parent_release_and_receipts(self):
        identity = dict(invocation_id='parent', execution_id='exec', lease_id='lease',
                        attempt=1, fence=2, effect_id='runtime:parent', deadline=42.0)
        operation = {'operation_id': 'op', **identity, 'state': 'cleaned'}
        operation['receipt'] = {'operation_id': 'op', **identity, 'tree_cleanup': 'confirmed'}
        row = {'host_id': 'host', 'state': 'released', 'capacity_contract': 'contract',
               'identity': {**identity, 'memory': 96 * probe.MIB},
               'proof': {'kind': 'native_cleanup', 'receipts': [operation['receipt']]}}
        self.assertTrue(probe.exact_released_reservation(row, identity, [operation], 'host', 'contract'))
        for changed in ({**row, 'state': 'reserved'}, {**row, 'host_id': 'other'},
                        {**row, 'capacity_contract': 'different'},
                        {**row, 'identity': {**row['identity'], 'fence': 3}},
                        {**row, 'identity': {**row['identity'], 'memory': 64 * probe.MIB}},
                        {**row, 'proof': {'kind': 'native_cleanup', 'receipts': []}},
                        {**row, 'proof': {'kind': 'ordinary_runtime_commit', 'receipts': [operation['receipt']]}}):
            self.assertFalse(probe.exact_released_reservation(changed, identity, [operation], 'host', 'contract'))
        wrong = {**operation, 'receipt': {**operation['receipt'], 'attempt': True}}
        self.assertFalse(probe.exact_released_reservation(row, identity, [wrong], 'host', 'contract'))

    def test_observer_runs_before_real_pool_grant_after_parent_release(self):
        pool = AdmissionPool(2, memory_capacity=128)
        pool.acquire('parent', 'parent', memory=96, deadline=time.monotonic() + 2, active=lambda: True)
        identity = {'invocation_id': 'parent'}
        observed = {'child_id': 'child', 'parent_native_identity': identity, 'child_grant': None}
        trace = {}
        app = SimpleNamespace(admission=pool, store=SimpleNamespace(path=Path('/unused')),
                              resource_ownership=SimpleNamespace(host_id='host', capacity_contract='contract'))
        probe.install_grant_observer(app, observed, limited=True, trace=trace)
        entered = threading.Event()
        errors = []
        def acquire():
            try:
                pool.acquire('child', 'child', memory=64, deadline=time.monotonic() + 2, active=lambda: True)
                entered.set()
            except Exception as error:
                errors.append(error)
        def read_before_grant(*args):
            self.assertFalse(entered.is_set())
            self.assertEqual(pool._entries['child'].state, 'pending')
            return {'state': 'released'}, []
        with patch.object(probe, 'read_release_and_native', side_effect=read_before_grant), \
             patch.object(probe, 'exact_released_reservation', return_value=True):
            worker = threading.Thread(target=acquire)
            worker.start()
            try:
                self.assertFalse(entered.wait(.05))
                pool.release('parent', cleanup_confirmed=True)
                self.assertTrue(entered.wait(1))
                self.assertTrue(observed['child_grant']['parent_release_before_grant'])
                self.assertEqual(trace['child_grant'], observed['child_grant'])
                self.assertEqual(pool._entries['child'].state, 'active')
            finally:
                worker.join(2)
        self.assertFalse(errors)
        pool.release('child', cleanup_confirmed=True)

    def test_grant_observation_does_not_record_dynamic_exception_class_name(self):
        pool = AdmissionPool(2, memory_capacity=128)
        observed = {'child_id': 'child', 'parent_native_identity': {'invocation_id': 'parent'}, 'child_grant': None}
        app = SimpleNamespace(admission=pool, store=SimpleNamespace(path=Path('/unused')),
                              resource_ownership=SimpleNamespace(host_id='host', capacity_contract='contract'))
        probe.install_grant_observer(app, observed, limited=True)
        dynamic_exception = type('provider-token-very-secret-987', (Exception,), {})
        with patch.object(probe, 'read_release_and_native', side_effect=dynamic_exception('private')):
            pool.acquire('child', 'child', memory=64, deadline=time.monotonic() + 2, active=lambda: True)
        try:
            self.assertEqual(observed['child_grant']['observation_error'], 'ExternalException')
            self.assertFalse(observed['child_grant']['parent_release_before_grant'])
            self.assertNotIn('secret', json.dumps(observed))
            self.assertNotIn('private', json.dumps(observed))
        finally:
            pool.release('child', cleanup_confirmed=True)

    def test_later_failure_report_retains_actual_pool_grant_observation(self):
        pool = AdmissionPool(2, memory_capacity=128)
        observed = {'child_id': 'child', 'parent_native_identity': {'invocation_id': 'parent'},
                    'child_grant': None}
        app = SimpleNamespace(admission=pool, store=SimpleNamespace(path=Path('/unused')),
                              resource_ownership=SimpleNamespace(host_id='host', capacity_contract='contract'))

        def failing_scenario(*args, trace, **kwargs):
            probe.install_grant_observer(app, observed, limited=True, trace=trace)
            pool.acquire('child', 'child', memory=64, deadline=time.monotonic() + 2, active=lambda: True)
            raise RuntimeError('later failure')

        with patch.object(probe, 'run_resources', side_effect=failing_scenario), \
             patch.object(probe, 'read_release_and_native', return_value=({'state': 'released'}, [])), \
             patch.object(probe, 'exact_released_reservation', return_value=True):
            result = probe.collect_resources(Path('/tmp'), 'opencode', 'model', None, 360, True)
        try:
            self.assertEqual(result['status'], 'failed')
            self.assertEqual(result['facts']['child_grant'], observed['child_grant'])
            self.assertTrue(result['facts']['child_grant']['parent_release_before_grant'])
            self.assertEqual(pool._entries['child'].state, 'active')
        finally:
            pool.release('child', cleanup_confirmed=True)

    def test_observation_crossing_deadline_does_not_grant(self):
        pool = AdmissionPool(2, memory_capacity=128)
        observed = {'child_id': 'child', 'parent_native_identity': {'invocation_id': 'parent'}, 'child_grant': None}
        app = SimpleNamespace(admission=pool, store=SimpleNamespace(path=Path('/unused')),
                              resource_ownership=SimpleNamespace(host_id='host', capacity_contract='contract'))
        probe.install_grant_observer(app, observed, limited=True)
        def slow_read(*args):
            time.sleep(.08)
            return {'state': 'released'}, []
        with patch.object(probe, 'read_release_and_native', side_effect=slow_read), \
             patch.object(probe, 'exact_released_reservation', return_value=True):
            with self.assertRaises(AdmissionCancelled):
                pool.acquire('child', 'child', memory=64, deadline=time.monotonic() + .03, active=lambda: True)
        self.assertNotIn('child', pool._entries)
        self.assertIsNone(observed['child_grant'])

    def test_observation_followed_by_cancellation_does_not_grant(self):
        pool = AdmissionPool(2, memory_capacity=128)
        observed = {'child_id': 'child', 'parent_native_identity': {'invocation_id': 'parent'}, 'child_grant': None}
        trace = {}
        app = SimpleNamespace(admission=pool, store=SimpleNamespace(path=Path('/unused')),
                              resource_ownership=SimpleNamespace(host_id='host', capacity_contract='contract'))
        probe.install_grant_observer(app, observed, limited=True, trace=trace)
        cancelled = threading.Event()
        def cancel_during_read(*args):
            cancelled.set()
            return {'state': 'released'}, []
        with patch.object(probe, 'read_release_and_native', side_effect=cancel_during_read), \
             patch.object(probe, 'exact_released_reservation', return_value=True):
            with self.assertRaises(AdmissionCancelled):
                pool.acquire('child', 'child', memory=64, deadline=time.monotonic() + 2,
                             active=lambda: not cancelled.is_set())
        self.assertNotIn('child', pool._entries)
        self.assertIsNone(observed['child_grant'])
        self.assertNotIn('child_grant', trace)
        cancelled.clear()
        with patch.object(probe, 'read_release_and_native', return_value=({'state': 'released'}, [])), \
             patch.object(probe, 'exact_released_reservation', return_value=True):
            pool.acquire('child', 'child', memory=64, deadline=time.monotonic() + 2,
                         active=lambda: not cancelled.is_set())
        self.assertTrue(observed['child_grant']['parent_release_before_grant'])
        pool.release('child', cleanup_confirmed=True)

    def test_readonly_snapshot_sees_only_committed_product_shaped_records(self):
        identity = dict(invocation_id='parent', execution_id='exec', lease_id='lease',
                        attempt=1, fence=2, effect_id='runtime:parent', deadline=42.0)
        receipt = {'operation_id': 'op', **identity, 'tree_cleanup': 'confirmed'}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'state.sqlite'
            with contextlib.closing(sqlite3.connect(path)) as db:
                db.execute('CREATE TABLE agent_resource_ownership (invocation_id TEXT, host_id TEXT, '
                           'identity TEXT, capacity_contract TEXT, state TEXT, proof TEXT)')
                db.execute('CREATE TABLE agent_native_ownership (operation_id TEXT, invocation_id TEXT, '
                           'identity TEXT, state TEXT, receipt TEXT, created REAL)')
                db.execute('INSERT INTO agent_resource_ownership VALUES(?,?,?,?,?,?)',
                           ('parent', 'host', json.dumps({**identity, 'memory': 96 * probe.MIB}),
                            'contract', 'reserved', None))
                db.execute('INSERT INTO agent_native_ownership VALUES(?,?,?,?,?,?)',
                           ('op', 'parent', json.dumps(identity), 'cleaned', json.dumps(receipt), 1))
                db.commit()
                db.execute('UPDATE agent_resource_ownership SET state=?,proof=?',
                           ('released', json.dumps({'kind': 'native_cleanup', 'receipts': [receipt]})))
                self.assertEqual(probe.read_release_and_native(path, 'parent'), (None, []))
                db.commit()
                before = tuple(db.execute('SELECT * FROM agent_resource_ownership').fetchall())
                files_before = {item.name for item in Path(directory).iterdir()}
                row, operations = probe.read_release_and_native(path, 'parent')
                self.assertTrue(probe.exact_released_reservation(row, identity, operations, 'host', 'contract'))
                self.assertEqual(tuple(db.execute('SELECT * FROM agent_resource_ownership').fetchall()), before)
                self.assertEqual({item.name for item in Path(directory).iterdir()}, files_before)

    def test_parent_cleanup_rejects_other_effect_deadline_and_generation(self):
        parent = dict(invocation_id='parent', execution_id='exec', lease_id='lease',
                      attempt=1, fence=2, effect_id='runtime:parent', deadline=42.0)
        for key, value in [('effect_id', 'runtime:other'), ('deadline', 43.0), ('fence', 3)]:
            wrong = {**parent, key: value}
            operation = {'operation_id': 'op', **wrong, 'state': 'cleaned',
                         'receipt': {'operation_id': 'op', **wrong, 'tree_cleanup': 'confirmed'}}
            self.assertTrue(probe.persisted_native_cleanup([operation]))
            self.assertFalse(probe.exact_native_cleanup([operation], parent))
