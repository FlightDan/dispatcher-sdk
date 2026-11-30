"""Expiration before runtime effect admission must not strand a finite Run."""
import faulthandler
import json
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.execution_kernel.context import HandlerEffects
from tests._acceptance_evidence import retained_directory
from tests import test_runtime_delivery_v8_integration as fixture


class ExpiredEffectEntryTests(unittest.TestCase):
    def test_live_monitor_without_effects_commits_timeout(self):
        self.exercise_monitor('plain')

    def test_monitor_timeout_with_unfinished_effect_requires_recovery(self):
        self.exercise_monitor('effect')

    def test_monitor_timeout_commit_response_loss_uses_exact_receipt(self):
        self.exercise_monitor('response_loss')

    def test_stop_before_monitor_decision_forbids_timeout_commit(self):
        self.exercise_monitor('stop')

    def test_unknown_return_before_deadline_does_not_authorize_timeout(self):
        self.exercise_monitor('early_unknown')

    def exercise_monitor(self, mode):
        release = threading.Event()
        entered = threading.Event()
        def handler(payload, context):
            def perform():
                entered.set()
                if mode != 'early_unknown' and not release.wait(5):
                    raise AssertionError('live monitor did not decide while handler was held')
                return 'late'
            if mode == 'effect':
                return context.effects.execute_once('timeout-effect', 'test.effect', {}, perform)
            return perform()
        handler.__execution_kernel_revision__ = 'monitor-no-effects-timeout-v1'
        root = retained_directory('sdk-monitor-no-effects-')
        runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(root, handler, timeout_seconds=2)
        decisions = []
        attempts = []
        settlements = []
        original = runtime.kernel._complete_monitor_timeout
        settle = runtime._settle_outcome

        def observe_settlement(snapshot, lease, outcome, admission, **kwargs):
            settlements.append({'attempt': lease.attempt, 'fence': lease.fence,
                'fact_only': kwargs.get('fact_only', False), **{
                    key: outcome.get(key) for key in ('kind', 'code', 'reason', 'phase', 'monitor_recovery_error')}})
            return settle(snapshot, lease, outcome, admission, **kwargs)

        def observe(*args, **kwargs):
            attempts.append(args[1].to_json())
            try:
                if mode == 'stop':
                    runtime._stop_requested.set()
                answer = original(*args, **kwargs)
                if mode == 'response_loss':
                    raise TimeoutError('synthetic committed response loss')
                return answer
            except Exception as error:
                decisions.append({'type': type(error).__name__, 'message': str(error)})
                raise
            finally:
                release.set()
        try:
            with patch.object(runtime, '_settle_outcome', new=observe_settlement), \
                    patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=observe), patch.object(
                    runtime.kernel, '_capture_owned_return',
                    side_effect=RuntimeError('unconfirmed return') if mode == 'early_unknown' else None,
                    wraps=runtime.kernel._capture_owned_return):
                result = runtime.run_once(execution_id='job')
            expected = 'recovery_required' if mode == 'effect' else 'running' if mode in {'stop', 'early_unknown'} else 'timed_out'
            self.assertTrue(entered.is_set())
            self.assertEqual(result.state, expected)
            self.assertEqual(runtime.kernel.get('job').state, expected)
            self.assertEqual(len(attempts), 0 if mode == 'early_unknown' else 1, settlements)
            if mode in {'plain', 'response_loss'}:
                self.assertEqual(runtime.kernel.get('job').result.to_json(), attempts[0])
                self.assertEqual(result.result.to_json(), attempts[0])
            if mode == 'stop':
                self.assertIsNone(runtime.kernel.get('job').result)
        finally:
            release.set()
            (root / 'evidence.json').write_text(json.dumps({'mode': mode, 'decisions': decisions,
                'attempts': attempts, 'settlements': settlements,
                'diagnostic': runtime._diagnostic_errors.get('job'),
                'state': runtime.kernel.get('job').state}, indent=2))
            print('monitor_timeout_evidence=' + str(root / 'evidence.json'))
            runtime.close()
            activation.close(deadline_at=time.monotonic() + 2)

    def test_expiry_before_runtime_effect_settles_without_adapter_entry(self):
        class Adapter:
            calls = 0
            def capabilities(self):
                return {}
            def execute(self, request, context):
                self.calls += 1
                return RuntimeResult('unexpected')
        adapter = Adapter()
        root = retained_directory('sdk-expired-effect-entry-')
        app = AgentApp(ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'local/model'}, 'budget': {'seconds': 2}}),
            state_dir=root, adapter=adapter)
        original = HandlerEffects.execute_once
        admissions = []
        entries = []
        settled = threading.Event()
        decisions = []
        complete_timeout = app.runtime.kernel._complete_monitor_timeout
        def observed_timeout(*args, **kwargs):
            try:
                return complete_timeout(*args, **kwargs)
            except Exception as error:
                decisions.append({'type': type(error).__name__, 'message': str(error)})
                raise
        def delayed(effects, effect_id, name, request, perform):
            try:
                if name == 'agent.runtime':
                    row = app.store.get(request['invocation_id'])
                    admissions.append({'invocation_id': request['invocation_id'], 'attempt': effects._lease.attempt,
                                        'fence': effects._lease.fence, 'observed_at': time.time()})
                    time.sleep(max(0, row['deadline'] - time.time()) + .05)
                    entries.append(time.time())
                return original(effects, effect_id, name, request, perform)
            finally:
                if name == 'agent.runtime':
                    settled.set()
        item = None
        try:
            with patch.object(HandlerEffects, 'execute_once', delayed), \
                    patch.object(app.runtime.kernel, '_complete_monitor_timeout', side_effect=observed_timeout):
                item = app.worker('input')
                try:
                    with self.assertRaises(AgentExecutionError) as error:
                        item.run.wait(5)
                except TimeoutError:
                    try:
                        with (root / 'wait-threads.txt').open('w') as stacks:
                            faulthandler.dump_traceback(file=stacks)
                    except OSError as evidence_error:
                        print(f'expired_effect_wait_evidence_error={evidence_error!r}')
                    raise
            self.assertIsNone(error.exception.completion_state, error.exception.snapshot)
            self.assertEqual(error.exception.snapshot['state'], 'failed', error.exception.snapshot)
            self.assertTrue(settled.wait(2))
            self.assertEqual(adapter.calls, 0)
            self.assertEqual(len(entries), 1)
            row = app.store.get(item.invocation_id)
            self.assertGreaterEqual(entries[0], row['deadline'])
            self.assertEqual([], app.runtime.kernel.list_effects(row['command']['execution_id']))
        finally:
            evidence = {'adapter_calls': adapter.calls, 'admissions': admissions, 'entries': entries,
                        'decisions': decisions, 'effect_entry_exited': settled.is_set()}
            if item is not None:
                evidence['invocation_id'] = item.invocation_id
                try:
                    with app.store._caller_control_deadline(time.monotonic() + .1):
                        row = app.store.get(item.invocation_id)
                    evidence.update(state=row['state'], deadline=row['deadline'], run_id=row['run_id'])
                    evidence['runtime_effect_events'] = app.runtime.kernel.effect_events('runtime:' + item.invocation_id)
                except Exception as observation_error:
                    evidence['observation_error'] = repr(observation_error)
            try:
                app.close(timeout=3)
            except Exception as cleanup_error:
                evidence['cleanup_error'] = repr(cleanup_error)
            (root / 'evidence.json').write_text(json.dumps(evidence, indent=2))
            print('expired_effect_entry_evidence=' + str(root / 'evidence.json'))
