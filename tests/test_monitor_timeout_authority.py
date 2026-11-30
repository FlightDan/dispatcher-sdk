"""Live monitor timeout authority must fence effects and budget samples."""
import contextlib
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext
from dispatcher_sdk.execution_kernel.contracts import RetryPolicy
from tests import test_runtime_delivery_v8_integration as fixture


def _deadline_handler(payload, context):
    with open(payload['call_file'], 'a', encoding='utf-8') as stream:
        stream.write('entry\n')
    time.sleep(context.budget.remaining_work_seconds + .25)
    return 'late'


_deadline_handler.__execution_kernel_revision__ = 'monitor-command-deadline-retry-v1'


class MonitorTimeoutAuthorityTests(unittest.TestCase):
    def test_monitor_rechecks_live_projection_before_timeout_commit(self):
        self.exercise_coarse_projection(advances=True)

    def test_monitor_preserves_running_when_projection_stays_live(self):
        self.exercise_coarse_projection(advances=False)

    def exercise_coarse_projection(self, *, advances):
        release = threading.Event()
        live_views = []
        decision_views = []
        def handler(payload, context):
            live_views.append(context._project_budget())
            release.wait(5)
            return 'late'
        handler.__execution_kernel_revision__ = 'monitor-coarse-elapsed-clock-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                Path(directory), handler, timeout_seconds=1)
            project = HandlerContext._project_budget
            def coarse_projection(context):
                if threading.get_ident() == context._handler_thread_id or not live_views:
                    return project(context)
                # The first decision read sees the previous native clock tick.
                view = project(context) if advances and decision_views else live_views[0]
                decision_views.append(view)
                return view
            try:
                with patch.object(HandlerContext, '_project_budget', coarse_projection):
                    snapshot = runtime.run_once()
                self.assertGreater(decision_views[0].remaining_work_seconds, 0)
                if advances:
                    self.assertEqual(snapshot.state, 'timed_out', decision_views)
                    self.assertEqual(decision_views[-1].remaining_work_seconds, 0)
                    self.assertEqual(snapshot.result.to_dict(), runtime.kernel.get('job').result.to_dict())
                else:
                    self.assertGreater(decision_views[-1].remaining_work_seconds, 0)
                    self.assertEqual(snapshot.state, 'running')
                    self.assertIsNone(runtime.kernel.get('job').result)
            finally:
                release.set()
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_effect_preparation_races_monitor_decision(self):
        entered, release = threading.Event(), threading.Event()
        performed = []
        def handler(payload, context):
            return context.effects.execute_once('racing-effect', 'external', {},
                                                lambda: performed.append(True))
        handler.__execution_kernel_revision__ = 'monitor-racing-effect-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                Path(directory), handler, timeout_seconds=2)
            prepare = runtime.kernel.prepare_effect
            decide = runtime.kernel._complete_monitor_timeout
            def delayed_prepare(*args, **kwargs):
                entered.set()
                if not release.wait(4):
                    raise AssertionError('monitor never released effect preparation')
                return prepare(*args, **kwargs)
            def release_and_decide(*args, **kwargs):
                release.set()
                return decide(*args, **kwargs)
            try:
                with patch.object(runtime.kernel, 'prepare_effect', side_effect=delayed_prepare), \
                     patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=release_and_decide):
                    result = runtime.run_once(execution_id='job')
                self.assertTrue(entered.is_set())
                self.assertTrue(release.is_set())
                snapshot = runtime.kernel.get('job')
                self.assertEqual(result.state, snapshot.state)
                self.assertIn(snapshot.state, {'timed_out', 'recovery_required'})
                if snapshot.state == 'timed_out':
                    self.assertEqual(performed, [])
                else:
                    self.assertEqual(snapshot.recovery_effect_id, 'racing-effect')
                    self.assertEqual(runtime.kernel.get_effect('racing-effect').execution_id, 'job')
            finally:
                release.set()
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_expired_command_deadline_does_not_queue_timeout_retry(self):
        decisions = []
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                Path(directory), _deadline_handler, timeout_seconds=5)
            original = runtime.kernel._complete_monitor_timeout
            def decide(*args, **kwargs):
                decisions.append(True)
                try:
                    return original(*args, **kwargs)
                except Exception as error:
                    decisions.append((type(error).__name__, str(error)))
                    raise
            try:
                runtime.submit(runtime.command('work', execution_id='retry-job',
                    idempotency_key='retry-job', correlation_id='retry-job',
                    timeout_seconds=5, deadline_at=time.time() + 2,
                    payload={'call_file': str(Path(directory) / 'calls')},
                    retry_policy=RetryPolicy(max_attempts=2, retry_timeouts=True)))
                with patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=decide):
                    result = runtime.run_once(execution_id='retry-job')
                    self.assertEqual(result.state, 'timed_out', decisions)
                    self.assertEqual(runtime.kernel.get('retry-job').state, 'timed_out')
                    runtime.run_once(execution_id='retry-job')
                self.assertEqual(len(decisions), 1)
                self.assertEqual((Path(directory) / 'calls').read_text().splitlines(), ['entry'])
                self.assertEqual(runtime.kernel.get('retry-job').attempt, 1)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_unresolved_foreign_budget_sample_blocks_timeout_decision(self):
        state = {}
        monitor_decided = threading.Event()
        def handler(payload, context):
            state['context'] = context
            monitor_decided.wait(context.budget.remaining_work_seconds + 1.0)
            return 'late'
        handler.__execution_kernel_revision__ = 'monitor-foreign-sample-v1'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                root, handler, timeout_seconds=2)
            decide = runtime.kernel._complete_monitor_timeout
            owner = _KernelBudgetCapture(runtime.kernel, 'job')
            def arm_and_decide(*args, **kwargs):
                try:
                    try:
                        state['token'] = runtime.kernel._begin_budget_sample('job', _owner=owner)
                    except Exception as exc:
                        state['arm_error'] = repr(exc)
                        raise
                    return decide(*args, **kwargs)
                finally:
                    monitor_decided.set()
            try:
                with patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=arm_and_decide):
                    result = runtime.run_once(execution_id='job')
                self.assertIn('token', state, state.get('arm_error'))
                self.assertEqual(result.state, 'running')
                self.assertIsNone(runtime.kernel.get('job').result)
                self.assertIs(runtime.kernel._budget_sample_owners[state['token']], owner)
                with contextlib.closing(sqlite3.connect((root / 'kernel').as_uri() + '?mode=ro', uri=True)) as db, db:
                    self.assertEqual(db.execute('SELECT execution_id FROM kernel_budget_samples WHERE token=?',
                                                (state['token'],)).fetchone(), ('job',))
            finally:
                monitor_decided.set()
                if 'token' in state:
                    runtime.kernel._finish_budget_sample(state['token'], 'job',
                        state['context'].budget_envelope, _owner=owner)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)


if __name__ == '__main__':
    unittest.main()
