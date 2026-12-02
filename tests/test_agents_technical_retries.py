"""Actual SDK effects with synthetic native prelaunch boundaries; no model calls."""
import errno
import json
import os
import socket
import subprocess
import sys
import time
import tempfile
import threading
import traceback
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from contextlib import ExitStack, contextmanager, nullcontext

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodePrelaunchError, OpenCodeUnknownResultError


_RETAINED_OBSERVER_FIXTURES = []


@contextmanager
def _retry_directory():
    """Keep failed live storage; context shutdown must not delete evidence."""
    import shutil
    directory = tempfile.mkdtemp(prefix='sdk-supervised-retry-state-')
    try:
        yield directory
    except BaseException:
        print('supervised_retry_retained_state=' + directory, file=sys.stderr, flush=True)
        raise
    else:
        shutil.rmtree(directory)


class Adapter:
    def __init__(self, failures, mode='normal'):
        self.failures, self.mode, self.calls = list(failures), mode, 0
        self.boundary_reached = False
        self.prepared_context = None
        self.prepared_operation = None
        self.dirty_resource = None
        self.native = OpenCodeAdapter()
        self.boundary_timings = []
        self.deadline_abort_operation = None
        self.deadline_request = None
        self.deadline_abort_returned_at = None
    def capabilities(self):
        return {'technical_retries': 'verified_native_prelaunch', 'resume': True}
    def execute(self, request, context):
        self.calls += 1
        if self.mode == 'deadline':
            self.boundary_timings.append({'phase': 'adapter_entered', 'at': time.monotonic(),
                                          'remaining': request.deadline-time.time()})
        if self.mode == 'unknown':
            raise OpenCodeUnknownResultError('unknown synthetic submission')
        if self.mode == 'invalid':
            op = context.prepare_native()
            self.prepared_context, self.prepared_operation = context, op
            raise OpenCodePrelaunchError(op['operation_id'], True)
        if self.failures:
            error = self.failures.pop(0)
            if self.mode == 'dirty':
                class SyntheticResource:
                    cleanup_complete = False
                self.dirty_resource = SyntheticResource()
                context.register_resource(self.dirty_resource)
            proxy = SimpleNamespace(base_url='http://127.0.0.1:1', token='fixture')
            original_prepare = context.prepare_native
            original_abort = context.abort_native_prelaunch
            def tracked_abort(operation_id):
                receipt = original_abort(operation_id)
                self.deadline_abort_returned_at = time.time()
                return receipt
            def tracked_prepare():
                began = time.monotonic()
                self.boundary_timings.append({'phase': 'prepare_entered', 'at': began,
                                              'remaining': request.deadline-time.time()})
                try:
                    with context.app._lock:
                        acquired = time.monotonic()
                        self.boundary_timings.append({'phase': 'app_lock_acquired', 'at': acquired,
                                                      'waited': acquired-began})
                        return original_prepare()
                finally:
                    self.boundary_timings.append({'phase': 'prepare_left', 'at': time.monotonic(),
                                                  'elapsed': time.monotonic()-began})
            # This matrix requires a definite pre-resource failure. An opaque
            # socket factory can allocate and then raise, so its exception is
            # not proof of quiescence (covered by socket ownership tests).
            with patch('dispatcher_sdk.agents.opencode._prepare_native_workdir',
                       side_effect=OSError(error, 'synthetic pre-resource failure')), \
                    patch.object(context, 'prepare_native', tracked_prepare if self.mode == 'deadline' else original_prepare), \
                    patch.object(context, 'abort_native_prelaunch', tracked_abort if self.mode == 'deadline' else original_abort):
                try:
                    return self.native._execute_metered(request, context, 'unused', 'local', 'model', proxy,
                                                        '@ai-sdk/openai-compatible')
                except OpenCodePrelaunchError as prelaunch_error:
                    if self.mode == 'cancel':
                        context.app.store.cancel(request.invocation_id)
                    if self.mode == 'unknown_budget':
                        budget = context.app.budget
                        budget.reserve(context.row['run_id'], 'agents', 'model_turns', 'unknown-test', amount=1)
                        budget.settle(context.row['run_id'], 'agents', 'model_turns', 'unknown-test', actual=None)
                    if self.mode == 'fence':
                        from dispatcher_sdk.execution_kernel import EffectRecoveryRequiredError
                        try:
                            context.app.runtime.kernel.cancel(context.kernel_context.lease, reason='test revocation')
                        except EffectRecoveryRequiredError:
                            pass
                        self.boundary_reached = True
                    if self.mode == 'deadline':
                        operations = context.app.native_ownership.for_invocation(request.invocation_id)
                        selected = [op for op in operations
                                    if op['operation_id'] == prelaunch_error.operation_id]
                        if len(selected) != 1 or selected[0]['state'] != 'not_launched':
                            raise AssertionError('deadline injection requires an exact durable abort')
                        self.deadline_abort_operation = selected[0]
                        self.deadline_request = request.deadline
                        self.boundary_timings.append({'phase': 'abort_confirmed', 'at': time.monotonic(),
                                                      'remaining': request.deadline-time.time()})
                        self.boundary_reached = True
                        time.sleep(max(0, request.deadline - time.time()) + .05)
                    raise
        context.charge_turn()
        return RuntimeResult('OK', 'synthetic-session')


def spec(retries):
    return ApplicationSpec({'worker': {'recovery': {'technical_retries': retries}}}, defaults={
        'runtime': {'model': 'local/model'}, 'budget': {'seconds': 40, 'agent_calls': 5, 'model_turns': 5}})


def supervised_spec(retries):
    return ApplicationSpec({
        'worker': {'recovery': {'technical_retries': retries}, 'supervision': {
            'enabled': True, 'interval_seconds': 10, 'metrics': ['artifact_versions'],
            'diagnostic_agent': 'reviewer', 'actions': ['diagnose']}},
        'reviewer': {'access': {'send': ['worker']}},
    }, defaults={'runtime': {'model': 'local/model'},
                 'budget': {'seconds': 40, 'agent_calls': 5, 'model_turns': 5}})


_FAILED_OBSERVER_JOIN_FIXTURES = []


class TechnicalRetryTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest(str(exc))
        # Matrix failures have moved between cases. Capture every unexpected
        # wait timeout before the case's context manager tears down its owners.
        from dispatcher_sdk.agents.application import AgentRun
        original_wait = AgentRun.wait
        test_id = self.id()
        def observed_wait(run, *args, **kwargs):
            try:
                return original_wait(run, *args, **kwargs)
            except (TimeoutError, AgentExecutionError) as failure:
                if (not isinstance(failure, TimeoutError) and not test_id.endswith(
                        '.test_supervised_retry_joins_original_before_new_observer')):
                    raise
                import faulthandler
                from tests._acceptance_evidence import retained_directory
                try:
                    root = retained_directory('sdk-retry-matrix-wait-timeout-')
                    with (root / 'threads.txt').open('w') as stream:
                        faulthandler.dump_traceback(file=stream, all_threads=True)
                    (root / 'identity.json').write_text(json.dumps({
                        'test': test_id, 'run_id': run.run_id,
                        'invocation_id': run.root_invocation_id,
                        'state_dir': str(run.app.state_dir),
                        'captured_at': time.time(), 'monotonic': time.monotonic(),
                    }))
                    facts = {'error_type': type(failure).__name__,
                             'error_snapshot': getattr(failure, 'snapshot', None)}
                    def observe(label, scope, callback):
                        try:
                            with scope(time.monotonic() + .2):
                                facts[label] = callback()
                        except Exception as error:
                            facts[label] = {'unavailable': type(error).__name__}
                    observe('rows', run.app.store._caller_control_deadline,
                            lambda: run.app.store.run_rows(run.run_id))
                    observe('sdk_run', run.app.orchestrator._caller_control_deadline,
                            lambda: run.app.orchestrator.get_run(run.run_id))
                    observe('controls', run.app.store._caller_control_deadline,
                            lambda: run.app.control_operations.pending())
                    def sample_owners():
                        kernel = run.app.runtime.kernel
                        with kernel._control_lock(.1):
                            result = []
                            for token, owner in kernel._budget_sample_owners.items():
                                item = {'token': token, 'execution_id': owner.execution_id}
                                if not owner._lock.acquire(blocking=False):
                                    item['owner_state'] = 'busy'
                                else:
                                    try:
                                        pending = owner._pending
                                        lease = owner._entry_publication_lease
                                        item.update(pending_token=None if pending is None else pending[0],
                                            captured=None if pending is None else pending[1] is not None,
                                            entry_lease=None if lease is None else lease.to_dict(),
                                            error_type=None if owner._error is None else type(owner._error).__name__)
                                    finally:
                                        owner._lock.release()
                                result.append(item)
                            return result
                    observe('sample_owners', run.app.runtime.kernel._caller_control_deadline, sample_owners)
                    for row in facts.get('rows', []) if isinstance(facts.get('rows'), list) else []:
                        if row['command'] is not None:
                            execution_id = row['command']['execution_id']
                            observe(execution_id, run.app.runtime.kernel._caller_control_deadline,
                                    lambda execution_id=execution_id: run.app.runtime.kernel.get(execution_id))
                    (root / 'facts.json').write_text(json.dumps(facts, default=str, indent=2))
                    print('retry_matrix_wait_timeout_evidence=' + str(root), file=sys.stderr)
                except Exception as observation_error:
                    print('retry_matrix_wait_timeout_capture_error=' + type(observation_error).__name__,
                          file=sys.stderr)
                raise
        observer = patch.object(AgentRun, 'wait', observed_wait)
        observer.start()
        self.addCleanup(observer.stop)

    def test_transient_proof_then_success_same_effect_and_budget(self):
        adapter = Adapter([errno.EMFILE])
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec(1), state_dir=directory, adapter=adapter) as app:
            item = app.worker('input', request_id='request')
            try:
                self.assertEqual(item.run.wait(30), 'OK')
            except BaseException:
                # Capture owners before context-manager shutdown can change
                # the interleaving. Keep the original wait deadline intact.
                import faulthandler
                from tests._acceptance_evidence import retained_directory
                evidence = retained_directory('sdk-technical-retry-wait-')
                with (evidence / 'threads.txt').open('w') as stream:
                    faulthandler.dump_traceback(file=stream, all_threads=True)
                (evidence / 'identity.json').write_text(json.dumps({
                    'invocation_id': item.invocation_id, 'state_dir': directory,
                    'adapter_calls': adapter.calls, 'captured_at': time.time(),
                }))
                # Read each store through its public observation API under a
                # fresh, bounded diagnostic cutoff. Preserve unknown on failure;
                # these observations never authorize completion or a retry.
                facts = {}
                for label, scope, read in (
                    ('invocation', app.store._caller_control_deadline,
                     lambda: app.store.get(item.invocation_id)),
                    ('run', app.orchestrator._caller_control_deadline,
                     lambda: app.orchestrator.get_run(facts['invocation']['run_id'])),
                ):
                    try:
                        with scope(time.monotonic() + .2):
                            facts[label] = read()
                    except BaseException as observation_error:
                        facts[label] = {'observation_error': type(observation_error).__name__}
                (evidence / 'observations.json').write_text(json.dumps(facts, default=str))
                print('Retained technical retry wait evidence:', evidence, file=sys.stderr)
                raise
            row = app.store.get(item.invocation_id)
            self.assertEqual(row['result']['value']['metadata']['technical_retries'], 1)
            self.assertEqual(adapter.calls, 2)
            ops = app.native_ownership.for_invocation(item.invocation_id)
            self.assertEqual([op['state'] for op in ops], ['not_launched'])
            effect = app.runtime.kernel.get_effect('runtime:' + item.invocation_id)
            self.assertEqual(effect.state, 'committed')
            self.assertEqual(item.run.usage['agent_calls']['spent'], 1)
            self.assertEqual(item.run.usage['model_turns']['spent'], 1)
            self.assertEqual(ops[0]['execution_id'], effect.execution_id)
            self.assertEqual(ops[0]['fence'], effect.fence)

    def test_supervised_retry_joins_original_before_new_observer(self):
        class RecordingAdapter(Adapter):
            def __init__(self):
                super().__init__([errno.EMFILE])
                self.observers = []
                self.requests = []
            def execute(self, request, context):
                if self.observers:
                    self.assert_prior_exited = not self.observers[-1].is_alive()
                self.observers.append(context._observer)
                self.requests.append((request.invocation_id, request.deadline,
                                      context.kernel_context.lease.execution_id,
                                      context.kernel_context.lease.fence))
                return super().execute(request, context)
        adapter = RecordingAdapter()
        with _retry_directory() as directory, AgentApp(supervised_spec(1), state_dir=directory, adapter=adapter) as app:
            item = app.worker('input', request_id='supervised-retry')
            self.assertEqual(item.run.wait(30), 'OK')
            self.assertEqual(adapter.calls, 2)
            self.assertEqual(adapter.requests[0], adapter.requests[1])
            self.assertIsNot(adapter.observers[0], adapter.observers[1])
            self.assertTrue(adapter.assert_prior_exited)
            self.assertTrue(all(not owner.is_alive() for owner in adapter.observers))
            self.assertEqual(item.run.usage['model_turns']['spent'], 1)
            self.assertEqual(app.runtime.kernel.get_effect('runtime:' + item.invocation_id).state, 'committed')

    def test_supervised_retry_rejects_unconfirmed_observer_join(self):
        from dispatcher_sdk.agents.application import _InvocationContext
        original = _InvocationContext._worker_finished
        seen = []
        def fail_first_observer_join(context, worker, timeout=0):
            if worker is context._observer and not seen:
                seen.append(worker)
                return False
            return original(context, worker, timeout)
        adapter = Adapter([errno.EMFILE])
        directory = tempfile.mkdtemp(prefix='sdk-unconfirmed-observer-join-')
        started = {'wall': time.time(), 'monotonic': time.monotonic()}
        app = None
        def retain_failure(failure, phase):
            retained = {'app': app, 'adapter': adapter, 'observers': seen,
                        'failure': failure, 'directory': directory, 'phase': phase}
            _FAILED_OBSERVER_JOIN_FIXTURES.append(retained)
            try:
                from pathlib import Path
                record = {
                    'phase': phase, 'started': started,
                    'observed': {'wall': time.time(), 'monotonic': time.monotonic()},
                    'adapter_calls': adapter.calls, 'observer_join_rejections': len(seen),
                    'observers_alive': [worker.is_alive() for worker in seen],
                    'error_type': type(failure).__name__, 'error': str(failure),
                    'cause_type': (type(failure.__cause__).__name__
                                   if failure.__cause__ is not None else None),
                }
                (Path(directory) / (phase + '.json')).write_text(json.dumps(record, indent=2))
                print('unconfirmed_observer_join_state=' + directory, file=sys.stderr)
            except Exception as observation_error:
                retained['capture_error'] = observation_error
        with patch.object(_InvocationContext, '_worker_finished', fail_first_observer_join):
            try:
                app = AgentApp(supervised_spec(1), state_dir=directory, adapter=adapter)
                with app:
                    try:
                        item = app.worker('input')
                        with self.assertRaises(AgentExecutionError):
                            item.run.wait(30)
                        self.assertEqual(adapter.calls, 1)
                        self.assertEqual(len(seen), 1)
                        self.assertFalse(seen[0].is_alive())
                        self.assertNotEqual(app.runtime.kernel.get_effect('runtime:' + item.invocation_id).state, 'committed')
                    except BaseException as failure:
                        retain_failure(failure, 'before-close')
                        raise
            except BaseException as failure:
                retain_failure(failure, 'after-close')
                raise
            else:
                import shutil
                shutil.rmtree(directory)

    def test_supervised_retry_does_not_execute_after_observer_start_raises(self):
        original = threading.Thread.start
        observers = []
        def start_then_raise_second(thread):
            if thread.name.startswith('agent-supervision-'):
                observers.append(thread)
                result = original(thread)
                if len(observers) == 2:
                    if not thread._agent_entered.wait(3):
                        raise RuntimeError('observer entry was not confirmed')
                    raise RuntimeError('synthetic observer start interruption')
                return result
            return original(thread)
        adapter = Adapter([errno.EMFILE])
        with patch.object(threading.Thread, 'start', start_then_raise_second):
            with _retry_directory() as directory, AgentApp(supervised_spec(1), state_dir=directory, adapter=adapter) as app:
                item = app.worker('input')
                with self.assertRaises(AgentExecutionError):
                    item.run.wait(30)
                self.assertEqual(adapter.calls, 1, {
                    'result': app.store.get(item.invocation_id)['result'],
                    'observer_count': len(observers),
                    'observer_alive': [owner.is_alive() for owner in observers],
                })
                self.assertEqual(len(observers), 2)
                self.assertTrue(all(not owner.is_alive() for owner in observers))
                self.assertNotEqual(app.runtime.kernel.get_effect('runtime:' + item.invocation_id).state, 'committed')

    def test_unentered_observer_start_retains_exact_owner_and_blocks_adapter(self):
        original = threading.Thread.start
        owners = []
        failure = RuntimeError('observer never started')
        def fail_start(thread):
            if thread.name.startswith('agent-supervision-'):
                owners.append(thread)
                raise failure
            return original(thread)
        adapter = Adapter([errno.EMFILE])
        directory = tempfile.mkdtemp(prefix='agent-unentered-observer-')
        app = AgentApp(supervised_spec(1), state_dir=directory, adapter=adapter)
        fixture = {'app': app, 'owners': owners, 'directory': directory, 'errors': [], 'closer': None}
        _RETAINED_OBSERVER_FIXTURES.append(fixture)
        try:
            with patch.object(threading.Thread, 'start', fail_start):
                item = app.worker('input')
                with self.assertRaises(AgentExecutionError):
                    item.run.wait(30)
            self.assertEqual(adapter.calls, 0)
            self.assertEqual(len(owners), 1)
            self.assertFalse(owners[0]._agent_entered.is_set())
            self.assertIsNone(owners[0].ident)
        finally:
            primary = sys.exc_info()[1]
            fixture['primary'] = primary
            def cleanup():
                try:
                    # The injection alone proves this exact owner never started.
                    if owners and owners[0].ident is None:
                        original(owners[0])
                    if owners:
                        owners[0].join(15 if os.name == 'nt' else 5)
                        if owners[0].is_alive():
                            raise TimeoutError('observer remains active')
                    app.close()
                except BaseException as error:
                    fixture['errors'].append(error)
            closer = threading.Thread(target=cleanup, daemon=True)
            fixture['closer'] = closer
            try:
                closer.start()
                closer.join(30 if os.name == 'nt' else 8)
                if closer.is_alive():
                    raise TimeoutError('fixture app cleanup remains active')
                if fixture['errors']:
                    raise fixture['errors'][0]
            except BaseException as error:
                fixture['cleanup_error'] = error
                if primary is None or (isinstance(primary, Exception) and not isinstance(error, Exception)):
                    raise
            else:
                _RETAINED_OBSERVER_FIXTURES.remove(fixture)

    def test_exhausted_and_nontransient_settle_definitely(self):
        for errors, retries, expected, count in (([errno.EMFILE]*3, 2, 'prelaunch_retries_exhausted', 3),
                                                  ([errno.EINVAL], 2, 'prelaunch_failure', 1)):
            with self.subTest(expected=expected), tempfile.TemporaryDirectory() as directory:
                adapter = Adapter(errors)
                with AgentApp(spec(retries), state_dir=directory, adapter=adapter) as app:
                    item = app.worker('input', request_id='request')
                    try:
                        with self.assertRaises(AgentExecutionError):
                            item.run.wait(30)
                    except BaseException:
                        import faulthandler
                        from tests._acceptance_evidence import retained_directory
                        evidence = retained_directory('sdk-retry-exhausted-wait-')
                        with (evidence / 'threads.txt').open('w') as stream:
                            faulthandler.dump_traceback(file=stream, all_threads=True)
                        (evidence / 'identity.json').write_text(json.dumps({
                            'invocation_id': item.invocation_id, 'state_dir': directory,
                            'adapter_calls': adapter.calls, 'expected': expected,
                            'captured_at': time.time(),
                        }))
                        print('Retained exhausted retry wait evidence:', evidence, file=sys.stderr)
                        raise
                    row = app.store.get(item.invocation_id)
                    self.assertEqual(row['result']['value']['failure']['code'], expected)
                    self.assertEqual(adapter.calls, count)
                    self.assertEqual(len(app.native_ownership.for_invocation(item.invocation_id)), count)
                    self.assertEqual(item.run.usage['model_turns']['spent'], 0)
                    self.assertEqual(app.runtime.kernel.get_effect('runtime:' + item.invocation_id).state, 'committed')

    def _negative_retry_case(self, mode, directory, evidence):
        adapter = Adapter([errno.EMFILE], mode=mode)
        app = AgentApp(spec(2), state_dir=directory, adapter=adapter)
        item = app.worker('input', request_id='request')
        with self.assertRaises(AgentExecutionError):
            item.run.wait(30)
        self.assertEqual(adapter.calls, 1)
        effect = app.runtime.kernel.get_effect('runtime:' + item.invocation_id)
        self.assertNotEqual(effect.state, 'committed')
        before = app.native_ownership.for_invocation(item.invocation_id)
        evidence.update(mode=mode, invocation_id=item.invocation_id, effect_state=effect.state,
                        adapter_calls=adapter.calls, native_before=before)
        with app._resources_lock:
            evidence['local_owner_before'] = item.invocation_id in app._local_resource_owners
            evidence['resource_registered_before'] = (adapter.dirty_resource in app._resources
                if adapter.dirty_resource is not None else None)
        if mode == 'invalid':
            # This synthetic adapter only prepares the exact operation. It
            # never creates a guard or attempts launch; the original retry
            # decision and effect assertions above precede this cleanup proof.
            self.assertIsNotNone(adapter.prepared_context)
            self.assertIsNotNone(adapter.prepared_operation)
            operation_id = adapter.prepared_operation['operation_id']
            self.assertEqual(len(before), 1)
            self.assertEqual(before[0]['operation_id'], operation_id)
            self.assertEqual(before[0]['state'], 'prepared')
            receipt = adapter.prepared_context.abort_native_prelaunch(operation_id)
            evidence['cleanup_receipt'] = receipt
            self.assertEqual(receipt['operation_id'], operation_id)
        elif mode == 'dirty':
            # This test-only object owns no external resource. Its false state
            # is held through the retry decision and released explicitly now.
            self.assertIsNotNone(adapter.dirty_resource)
            self.assertFalse(adapter.dirty_resource.cleanup_complete)
            self.assertTrue(evidence['resource_registered_before'])
            adapter.dirty_resource.cleanup_complete = True
        evidence['native_after'] = app.native_ownership.for_invocation(item.invocation_id)
        if mode == 'invalid':
            self.assertEqual(evidence['native_after'][0]['operation_id'], operation_id)
            self.assertEqual(evidence['native_after'][0]['state'], 'not_launched')
        app.close(timeout=8)
        self.assertTrue(app._closed)
        with app._resources_lock:
            evidence['local_owner_after'] = item.invocation_id in app._local_resource_owners
            evidence['resource_registered_after'] = (adapter.dirty_resource in app._resources
                if adapter.dirty_resource is not None else None)
        evidence['closed'] = True

    def test_invalid_proof_unknown_and_cleanup_never_retry(self):
        for mode in ('invalid', 'unknown', 'dirty'):
            with self.subTest(mode=mode):
                directory = tempfile.mkdtemp(prefix='agent-retry-cleanup-evidence-')
                result = subprocess.run([sys.executable, __file__, '--negative-retry-child', directory, mode],
                                        capture_output=True, text=True, timeout=55)
                self.assertEqual(result.returncode, 0, (directory, result.stdout, result.stderr))
                with (Path(directory) / 'fixture-evidence.json').open(encoding='utf-8') as stream:
                    evidence = json.load(stream)
                self.assertTrue(evidence['ok'], (directory, evidence))
                self.assertTrue(evidence['facts']['closed'])

    def test_cap_and_unsupported_adapter(self):
        with self.assertRaises(ValueError): spec(17)
        class Unverified(Adapter):
            def capabilities(self): return {}
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(1), state_dir=directory, adapter=Unverified([])) as app:
                with self.assertRaises(ValueError):
                    app.worker('input')

    def test_cancelled_authority_cannot_retry(self):
        adapter = Adapter([errno.EMFILE], mode='cancel')
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec(2), state_dir=directory, adapter=adapter)
            try:
                item = app.worker('input')
                with self.assertRaises(AgentExecutionError): item.run.wait(30)
                self.assertEqual(adapter.calls, 1)
                self.assertTrue(app.store.get(item.invocation_id)['cancel_requested'])
            finally:
                try: app.close(timeout=3)
                except Exception: pass

    def test_unknown_budget_reservation_blocks_retry_with_available_capacity(self):
        adapter = Adapter([errno.EMFILE], mode='unknown_budget')
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec(2), state_dir=directory, adapter=adapter) as app:
            item = app.worker('input')
            with self.assertRaises(AgentExecutionError): item.run.wait(30)
            budget = item.run.usage['model_turns']
            self.assertGreater(budget['allowance'] - budget['spent'] - budget['reserved'], 0)
            self.assertGreater(budget['unknown_count'], 0)
            self.assertEqual(adapter.calls, 1)

    def test_kernel_fence_revocation_after_abort_blocks_retry(self):
        adapter = Adapter([errno.EMFILE], mode='fence')
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec(2), state_dir=directory, adapter=adapter)
            try:
                item = app.worker('input')
                with self.assertRaises(AgentExecutionError): item.run.wait(30)
                self.assertTrue(adapter.boundary_reached)
                self.assertEqual(adapter.calls, 1)
                self.assertNotEqual(app.runtime.kernel.get_effect('runtime:' + item.invocation_id).state, 'committed')
            finally:
                try: app.close(timeout=3)
                except Exception: pass

    def test_deadline_expiry_during_runtime_setup_blocks_adapter_entry(self):
        from dispatcher_sdk.agents.application import _InvocationContext
        from tests._acceptance_evidence import retained_directory

        adapter = Adapter([])
        configuration = ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'local/model'}, 'budget': {'seconds': 5}})
        reached = threading.Event()
        resumed = threading.Event()
        original = _InvocationContext.token_budget_required

        def expire_after_setup(context):
            required = original(context)
            reached.set()
            # Consume this actual invocation's original window without
            # changing its deadline or mocking the authority clock.
            time.sleep(max(0., context.row['deadline'] - time.time()) + .02)
            resumed.set()
            return required

        directory = retained_directory('sdk-adapter-entry-expiry-')
        with patch.object(_InvocationContext, 'token_budget_required', expire_after_setup):
            with AgentApp(configuration, state_dir=directory, adapter=adapter) as app:
                item = app.worker('input')
                with self.assertRaises(AgentExecutionError):
                    item.run.wait(30)
                self.assertTrue(reached.is_set(), 'setup boundary was never reached')
            # Confirm owned handler cleanup before inspecting calls; the wait
            # may report expiry before the sleeping handler resumes.
            self.assertTrue(resumed.is_set(), 'setup gate never resumed')
            self.assertEqual(0, adapter.calls)

    def test_original_deadline_expiry_after_abort_blocks_retry(self):
        self._assert_original_deadline_expiry_after_abort_blocks_retry(seconds=2, wait_seconds=30)

    def test_declared_deadline_expires_after_confirmed_abort_without_retry(self):
        # Complement the original short-window regression; do not change its
        # two-second budget or treat pre-entry expiry as a post-abort witness.
        self._assert_original_deadline_expiry_after_abort_blocks_retry(seconds=40, wait_seconds=70)

    def _assert_original_deadline_expiry_after_abort_blocks_retry(self, *, seconds, wait_seconds):
        import dataclasses
        import json
        from tests._acceptance_evidence import retained_directory

        started = {'wall': time.time(), 'monotonic': time.monotonic(), 'declared_seconds': seconds}
        adapter = Adapter([errno.EMFILE], mode='deadline')
        short = ApplicationSpec({'worker': {'recovery': {'technical_retries': 2}}}, defaults={
            # This tests one invocation's post-abort deadline, not idle-worker
            # competition. Keep the real deadline and boundary assertion intact.
            'concurrency': {'application': 1},
            'runtime': {'model': 'local/model'}, 'budget': {'seconds': seconds}})
        directory = str(retained_directory('sdk-prelaunch-deadline-state-'))
        app = AgentApp(short, state_dir=directory, adapter=adapter)
        item = None
        handler_futures = []
        entry_timings = []
        timing_patches = ExitStack()
        from dispatcher_sdk.execution_kernel.context import HandlerContext
        from dispatcher_sdk.agents.tools import ToolServer

        # Record exact control-lock admission separately from inclusive method
        # spans. Overlapping claim/progress spans alone cannot identify the
        # owner that delayed native prepare or abort. Keep the context manager's
        # yielded value and exception behavior, including cleanup exceptions.
        if seconds == 2:
            kernel = app.runtime.kernel
            original_control_lock = kernel._control_lock

            @contextmanager
            def observed_control_lock(*args, **kwargs):
                span = {'boundary': 'kernel_control_lock',
                        'thread': threading.get_ident(), 'start': time.monotonic()}
                # The generator is entered by contextlib.__enter__; retain
                # only the caller's code name, never frames/locals/arguments.
                span['caller'] = sys._getframe(2).f_code.co_name
                entry_timings.append(span)
                try:
                    with original_control_lock(*args, **kwargs) as value:
                        span['admitted'] = time.monotonic()
                        yield value
                except BaseException as error:
                    span['error_type'] = type(error).__name__
                    raise
                finally:
                    span['end'] = time.monotonic()

            timing_patches.enter_context(patch.object(kernel, '_control_lock', observed_control_lock))

        def observe_boundary(owner, method, label):
            original_method = getattr(owner, method)

            def observed(*args, **kwargs):
                span = {'boundary': label, 'thread': threading.get_ident(),
                        'start': time.monotonic()}
                entry_timings.append(span)
                try:
                    return original_method(*args, **kwargs)
                except BaseException as error:
                    span['error_type'] = type(error).__name__
                    chain, seen = [], set()
                    current = error
                    while current is not None and id(current) not in seen and len(chain) < 8:
                        seen.add(id(current))
                        chain.append({'type': type(current).__name__, 'frames': [
                            {'file': frame.filename, 'line': frame.lineno, 'function': frame.name}
                            for frame in traceback.extract_tb(current.__traceback__, limit=16)]})
                        current = current.__cause__ if current.__cause__ is not None else (
                            None if current.__suppress_context__ else current.__context__)
                    span['exception_locations'] = chain
                    raise
                finally:
                    span['end'] = time.monotonic()

            timing_patches.enter_context(patch.object(owner, method, observed))

        # Test-only in-memory observations: no arguments, messages, I/O or
        # authority changes inside the measured methods.
        if seconds == 2:
            for owner, method, label in (
                (type(app.store), 'accept', 'accept'),
                (AgentApp, '_submit', 'submit'),
                (type(app.host.runtime_host), 'wake', 'host_wake'),
                (type(app.host.runtime_host), '_pump', 'host_pump'),
                (type(app.host.runtime_host), '_run_progress_hook', 'host_progress'),
                (type(app.host.runtime_host), '_fill_workers', 'host_fill'),
                (type(app.orchestrator), 'flush', 'dispatch_flush'),
                (type(app.runtime), 'run_once', 'worker_run_once'),
                (type(app.runtime.kernel), 'claim_and_start', 'kernel_claim'),
                (type(app.runtime), '_prepare_handler_admission', 'handler_admission'),
                (HandlerContext, '_enter_handler', 'handler_budget_entry'),
                (AgentApp, '_execute', 'agent_execute'),
                (AgentApp, '_execute_runtime', 'runtime_setup'),
                (ToolServer, '__init__', 'tool_construct'),
                (ToolServer, '__enter__', 'tool_enter'),
                (type(adapter), 'execute', 'adapter_entry'),
            ):
                observe_boundary(owner, method, label)
        submit = app.runtime._thread_executor.submit

        def observed_submit(*args, **kwargs):
            future = submit(*args, **kwargs)
            handler_futures.append(future)
            return future

        try:
            # This case targets expiry after a confirmed native abort. Prepare
            # the public host before creating the unchanged request budget;
            # cold-host setup is not the fault boundary under test.
            app.start()
            observation_deadline = time.monotonic() + wait_seconds
            with patch.object(app.runtime._thread_executor, 'submit', observed_submit):
                item = app.worker('input')
                original = app.store.get(item.invocation_id)
                with self.assertRaises(AgentExecutionError) as observed_error:
                    item.run.wait(wait_seconds)
                from concurrent.futures import wait
                self.assertEqual(1, len(handler_futures))
                # Observe the actual handler before checking no replay, within
                # the original overall observation window (not a new budget).
                _, pending = wait(handler_futures, timeout=min(
                    10, max(0, observation_deadline - time.monotonic())))
                self.assertFalse(pending, 'handler has not exited; retry outcome remains unknown')
                self.assertFalse(handler_futures[0].cancelled())
            self.assertTrue(adapter.boundary_reached)
            self.assertEqual(adapter.calls, 1)
            self.assertEqual(app.store.get(item.invocation_id)['deadline'], original['deadline'])
            self.assertEqual(adapter.deadline_request, original['deadline'])
            self.assertLess(adapter.deadline_abort_returned_at, original['deadline'],
                            'expiry before abort does not exercise expiry after abort')
            self.assertEqual(original['command']['deadline_at'], original['deadline'])
            operation = adapter.deadline_abort_operation
            self.assertIsNotNone(operation)
            self.assertEqual(operation['receipt'], {
                key: operation[key] for key in ('operation_id', 'invocation_id', 'execution_id',
                                                'lease_id', 'attempt', 'fence', 'effect_id', 'deadline')
            } | {'launch': 'not_launched'})
            effect = app.runtime.kernel.get_effect('runtime:' + item.invocation_id)
            self.assertEqual(effect.state, 'indeterminate')
            execution = app.runtime.kernel.get(original['command']['execution_id'])
            self.assertEqual((execution.attempt, execution.fence, execution.redelivery_count),
                             (1, 1, 0))
            expected_operation = {
                'invocation_id': item.invocation_id,
                'execution_id': original['command']['execution_id'],
                'lease_id': effect.lease_id,
                'attempt': 1, 'fence': 1,
                'effect_id': 'runtime:' + item.invocation_id,
                'deadline': original['deadline'],
            }
            for key, value in expected_operation.items():
                self.assertEqual(operation[key], value, key)
                self.assertEqual(operation['receipt'][key], value, key)
            self.assertEqual(execution.execution_id, effect.execution_id)
            self.assertEqual((effect.attempt, effect.fence), (1, 1))
            authority = {'state': execution.state}
            if execution.state == 'running':
                # A done Future proves physical return, not authority to
                # settle a fact received after foreground ownership ended.
                self.assertEqual(observed_error.exception.completion_state, 'unknown')
                self.assertIsNone(execution.result)
                self.assertIsNotNone(execution.lease)
                lease = execution.lease.to_dict()
                identity = {key: lease[key] for key in ('execution_id', 'attempt', 'fence')}
                self.assertEqual(identity['execution_id'], original['command']['execution_id'])
                for key in ('execution_id', 'lease_id', 'attempt', 'fence'):
                    self.assertEqual(getattr(effect, key), lease[key])
                def receipts():
                    remaining = observation_deadline - time.monotonic()
                    self.assertGreater(remaining, 0, 'original observation window expired')
                    return app.runtime._settlement_journal.inspect(
                        execution.execution_id, timeout_seconds=min(.1, remaining))
                before = receipts()
                self.assertEqual(len(before), 1)
                receipt = before[0]
                self.assertEqual(receipt['identity'], identity)
                self.assertEqual(receipt['lease'], lease)
                self.assertEqual(receipt['state'], 'pending')
                self.assertIsNone(receipt['result'])
                self.assertIsNone(receipt.get('resolved_result'))
                self.assertEqual(receipt['deferred']['kind'], 'late_thread_fact')
                outcome = receipt['deferred']['outcome']
                self.assertEqual(outcome['kind'], 'recovery_required')
                self.assertIs(outcome['completion_time_known'], False)
                self.assertEqual(outcome['effect_id'], effect.effect_id)
                self.assertIs(receipt['evidence']['completion_time_known'], False)
                remaining = observation_deadline - time.monotonic()
                self.assertGreater(remaining, 0, 'original observation window expired')
                reports = app.runtime.recover_completions(timeout_seconds=min(.5, remaining))
                self.assertTrue(any(all(report.get(key) == value for key, value in identity.items())
                    and report.get('state') == 'unknown' for report in reports), reports)
                after = app.runtime.kernel.get(execution.execution_id)
                self.assertEqual((after.execution_id, after.state, after.result,
                                  after.attempt, after.fence, after.redelivery_count),
                                 (execution.execution_id, execution.state, execution.result,
                                  execution.attempt, execution.fence, execution.redelivery_count))
                self.assertIsNotNone(after.lease)
                self.assertEqual(after.lease.lease_id, execution.lease.lease_id)
                self.assertEqual(app.runtime.kernel.get_effect(effect.effect_id), effect)
                self.assertEqual(receipts(), before)
                authority.update(identity=identity, receipt=receipt, recovery_reports=reports)
            else:
                self.assertEqual(execution.state, 'recovery_required')
                self.assertEqual(execution.recovery_effect_id, effect.effect_id)
                self.assertEqual(execution.execution_id, effect.execution_id)
                self.assertEqual((execution.attempt, execution.fence), (effect.attempt, effect.fence))
            self.assertEqual(original['deadline'], original['created'] + seconds)
            operations = app.native_ownership.for_invocation(item.invocation_id)
            self.assertEqual([operation['operation_id']], [op['operation_id'] for op in operations])
            usage = item.run.usage
            self.assertEqual(1, usage['agent_calls']['spent'])
            self.assertEqual(original['deadline'], usage['agent_calls']['deadline'])
            self.assertEqual(original['deadline'], usage['model_turns']['deadline'])
            evidence = retained_directory('sdk-confirmed-abort-expiry-')
            (evidence / 'evidence.json').write_text(json.dumps({
                'scope': 'real SDK synthetic pre-resource abort; no model request; not full G12/G18',
                'declared_seconds': seconds, 'created': original['created'],
                'deadline': original['deadline'], 'command_deadline': original['command']['deadline_at'],
                'abort_returned_at': adapter.deadline_abort_returned_at,
                'observed_at': time.time(), 'adapter_calls': adapter.calls,
                'handler_future_done': handler_futures[0].done() if handler_futures else None,
                'entry_timings': entry_timings, 'boundary_timings': adapter.boundary_timings,
                'operation': operation, 'usage': usage,
                'execution_state': execution.state, 'effect_state': 'indeterminate',
                'settlement_authority': authority,
                'cleanup': 'not established by these assertions',
            }, indent=2), encoding='utf-8')
            print('confirmed_abort_expiry_evidence=' + str(evidence), flush=True)
        except Exception as exc:
            import faulthandler
            thread_evidence = retained_directory('sdk-prelaunch-deadline-threads-')
            with (thread_evidence / 'threads.txt').open('w') as stream:
                faulthandler.dump_traceback(file=stream, all_threads=True)
            print('prelaunch_deadline_thread_evidence=' + str(thread_evidence), file=sys.stderr)
            evidence = {'started': started, 'failed': {'wall': time.time(), 'monotonic': time.monotonic()},
                        'error_type': type(exc).__name__, 'error': str(exc),
                        'state_directory': directory,
                        'entry_timings': entry_timings,
                        'boundary_timings': adapter.boundary_timings,
                        'adapter_calls': adapter.calls, 'boundary_reached': adapter.boundary_reached}
            def capture(name, fn):
                try:
                    value = fn()
                    evidence[name] = dataclasses.asdict(value) if dataclasses.is_dataclass(value) else value
                except Exception as error:
                    evidence[name] = {'unavailable': type(error).__name__, 'detail': str(error)}
            if item is not None:
                capture('agent_row', lambda: app.store.get(item.invocation_id))
                capture('run_usage', lambda: item.run.usage)
                capture('kernel_effect', lambda: app.runtime.kernel.get_effect('runtime:' + item.invocation_id))
                capture('native_operations', lambda: app.native_ownership.for_invocation(item.invocation_id))
                def execution():
                    row = app.store.get(item.invocation_id)
                    return None if row['command'] is None else app.runtime.kernel.get(row['command']['execution_id'])
                capture('kernel_execution', execution)
                capture('settlement_pending', lambda: app.runtime._settlement_journal.pending(limit=20))
                capture('settlement_recovery_diagnostic', lambda: app.runtime.settlement_recovery_diagnostic)
                def late_owners():
                    with app.runtime._late_thread_lock:
                        return [{'generation': key, 'fields': {
                            name: value for name, value in owner.items()
                            if value is None or type(value) in (str, bool, int, float)
                        }} for key, owner in app.runtime._late_thread_owners.items()]
                capture('late_thread_owners', late_owners)
            try:
                root = retained_directory('sdk-prelaunch-deadline-failure-')
                (root / 'evidence.json').write_text(json.dumps(evidence, default=str, indent=2), encoding='utf-8')
                print('prelaunch_deadline_failure_evidence=' + str(root), flush=True)
            except Exception as error:
                print('prelaunch_deadline_evidence_error=' + type(error).__name__, flush=True)
            raise
        finally:
            failed = sys.exc_info()[0] is not None
            print('prelaunch_boundary_timings=' + json.dumps(adapter.boundary_timings), flush=True)
            try:
                app.close(timeout=3)
            except Exception:
                failed = True
            timing_patches.close()
            print('prelaunch_entry_timings=' + json.dumps(entry_timings), flush=True)
            if failed:
                try:
                    print('prelaunch_deadline_retained_state=' + directory, file=sys.stderr, flush=True)
                except Exception:
                    pass  # Diagnostics must not replace the original failure.
            else:
                import shutil
                shutil.rmtree(directory)

    @unittest.skipUnless(sys.platform.startswith('linux'), 'native guard requires Linux')
    def test_cleaned_operation_and_second_abort_in_one_attempt_cannot_retry(self):
        from dispatcher_sdk.agents.native_guard import _read_message, _send
        class MultipleOperationsAdapter(Adapter):
            def execute(self, request, context):
                op = context.prepare_native()
                host, child = socket.socketpair()
                proc = subprocess.Popen([sys.executable, '-m', 'dispatcher_sdk.agents.native_guard',
                    str(child.fileno()), sys.executable, '-c', 'pass'], pass_fds=(child.fileno(),),
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                child.close()
                try:
                    host.settimeout(5)
                    _send(host, op)
                    if _read_message(host) != {'ready': True}:
                        raise RuntimeError('guard did not start')
                    context.authorize_native(op['operation_id'])
                    _send(host, {'start': True})
                    if proc.wait(10) != 0:
                        raise RuntimeError('guard failed')
                    context.complete_native(op['operation_id'])
                finally:
                    host.close()
                return super().execute(request, context)
        adapter = MultipleOperationsAdapter([errno.EMFILE])
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec(2), state_dir=directory, adapter=adapter)
            try:
                item = app.worker('input')
                with self.assertRaises(AgentExecutionError): item.run.wait(30)
                self.assertEqual(adapter.calls, 1)
                self.assertEqual([op['state'] for op in app.native_ownership.for_invocation(item.invocation_id)],
                                 ['cleaned', 'not_launched'])
                self.assertNotEqual(app.runtime.kernel.get_effect('runtime:' + item.invocation_id).state, 'committed')
            finally:
                try: app.close(timeout=3)
                except Exception: pass

    def test_retry_counter_does_not_reset_on_goal_continuation(self):
        from dispatcher_sdk.agents.validation import ValidationResult
        class GoalAdapter(Adapter):
            def execute(self, request, context):
                if self.calls == 1:
                    self.failures.clear()
                elif self.calls == 2:
                    self.failures.append(errno.EMFILE)
                return super().execute(request, context)
        adapter = GoalAdapter([errno.EMFILE])
        goal = ApplicationSpec({'worker': {'recovery': {'technical_retries': 1},
            'completion': {'mode': 'goal', 'validator': 'check'}}}, defaults={
                'runtime': {'model': 'local/model'}, 'budget': {'seconds': 40}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(goal, state_dir=directory,
                adapter=adapter, validators={'check': lambda _: ValidationResult('continue')}) as app:
            item = app.worker('input')
            with self.assertRaises(AgentExecutionError): item.run.wait(30)
            self.assertEqual(adapter.calls, 3)
            self.assertEqual(app.store.get(item.invocation_id)['result']['value']['failure']['code'],
                             'prelaunch_retries_exhausted')
            self.assertEqual(len(app.native_ownership.for_invocation(item.invocation_id)), 2)

    def test_stale_prior_goal_operation_cannot_authorize_retry(self):
        from dispatcher_sdk.agents.validation import ValidationResult
        class StaleAdapter(Adapter):
            def execute(self, request, context):
                if self.calls == 1:
                    self.failures.clear()
                if self.calls == 2:
                    self.calls += 1
                    old = context.app.native_ownership.for_invocation(request.invocation_id)[0]
                    raise OpenCodePrelaunchError(old['operation_id'], True)
                return super().execute(request, context)
        adapter = StaleAdapter([errno.EMFILE])
        goal = ApplicationSpec({'worker': {'recovery': {'technical_retries': 2},
            'completion': {'mode': 'goal', 'validator': 'check'}}}, defaults={
                'runtime': {'model': 'local/model'}, 'budget': {'seconds': 40}})
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(goal, state_dir=directory, adapter=adapter,
                           validators={'check': lambda _: ValidationResult('continue')})
            try:
                item = app.worker('input')
                with self.assertRaises(AgentExecutionError): item.run.wait(30)
                self.assertEqual(adapter.calls, 3)
                self.assertNotEqual(app.runtime.kernel.get_effect('runtime:' + item.invocation_id).state, 'committed')
                self.assertEqual(len(app.native_ownership.for_invocation(item.invocation_id)), 1)
            finally:
                try: app.close(timeout=3)
                except Exception: pass


if __name__ == '__main__':
    if len(sys.argv) == 4 and sys.argv[1] == '--negative-retry-child':
        directory, mode = Path(sys.argv[2]), sys.argv[3]
        facts = {}
        try:
            TechnicalRetryTests()._negative_retry_case(mode, directory, facts)
            evidence, code = {'ok': True, 'facts': facts}, 0
        except BaseException:
            evidence, code = {'ok': False, 'facts': facts, 'traceback': traceback.format_exc()}, 1
        with (directory / 'fixture-evidence.json').open('w', encoding='utf-8') as stream:
            json.dump(evidence, stream, indent=2, default=str)
            stream.flush()
            os.fsync(stream.fileno())
        if code:
            # The failing child retains its evidence without hanging the
            # parent on an intentionally unresolved owner.
            os._exit(code)
        # A successful fixture must let Python join non-daemon threads. A
        # forced exit here would hide a host left running after app.close().
        sys.exit(0)
    unittest.main()
