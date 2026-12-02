"""Live monitor timeout authority must fence effects and budget samples."""
import contextlib
from dataclasses import replace
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, ExecutionError, ExecutionResultV2, RetryPolicy
from tests import test_runtime_delivery_v8_integration as fixture


def _deadline_handler(payload, context):
    with open(payload['call_file'], 'a', encoding='utf-8') as stream:
        stream.write('entry\n')
    time.sleep(context.budget.remaining_work_seconds + .25)
    return 'late'


_deadline_handler.__execution_kernel_revision__ = 'monitor-command-deadline-retry-v1'


class MonitorTimeoutAuthorityTests(unittest.TestCase):
    def test_monitor_settles_after_transient_lifecycle_contention(self):
        self.exercise_lifecycle_contention('release')

    def test_monitor_retains_authority_unknown_if_lifecycle_wait_expires(self):
        self.exercise_lifecycle_contention('hold')

    def test_stop_wins_during_monitor_lifecycle_admission(self):
        self.exercise_lifecycle_contention('stop')

    def exercise_lifecycle_contention(self, mode):
        attempts = 3 if os.name == 'nt' else 2
        for attempt in range(attempts):
            entered, release_handler = threading.Event(), threading.Event()
            arm, held, release_holder = threading.Event(), threading.Event(), threading.Event()
            entry = []
            def handler(payload, context):
                envelope = context.budget_envelope
                entry.append((context.lease, envelope.view(sample=envelope.checkpoint).effective_work_deadline_at))
                arm.set()
                if not held.wait(2):
                    raise AssertionError('lifecycle lock holder did not start')
                entered.set()
                release_handler.wait(5)
                return 'late'
            handler.__execution_kernel_revision__ = 'monitor-lifecycle-admission-v1'
            with tempfile.TemporaryDirectory() as directory:
                runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                    Path(directory), handler, timeout_seconds=1)
                lifecycle = runtime._lifecycle_lock
                monitor_thread = threading.current_thread()
                admissions, decisions = [], []

                def hold_lifecycle():
                    if arm.wait(5):
                        with lifecycle:
                            held.set()
                            release_holder.wait(5)

                class ObservedLock:
                    def acquire(self, blocking=True, timeout=-1):
                        if (threading.current_thread() is not monitor_thread or not entered.is_set() or admissions):
                            return lifecycle.acquire(blocking, timeout)
                        with runtime._thread_lock:
                            deciding = any(gate._is_owned() for gate in runtime._thread_completion_gates.values())
                        if not deciding:
                            return lifecycle.acquire(blocking, timeout)
                        arm.set()
                        if not held.wait(1):
                            raise AssertionError('lifecycle lock holder did not start')
                        # In the passing case, release when the actual timed
                        # admission starts. A one-shot try still sees a busy lock.
                        if blocking and mode != 'hold':
                            if mode == 'stop':
                                runtime._stop_requested.set()
                            release_holder.set()
                        try:
                            acquired = lifecycle.acquire(blocking, timeout)
                            admissions.append((blocking, timeout, acquired))
                            return acquired
                        finally:
                            release_holder.set()

                    def __enter__(self):
                        return self.acquire()

                    def __exit__(self, *_):
                        lifecycle.release()

                    def __getattr__(self, name):
                        return getattr(lifecycle, name)

                decide = runtime.kernel._complete_monitor_timeout
                def observe_decision(lease, result, **kwargs):
                    decisions.append((lease.attempt, lease.fence, result))
                    return decide(lease, result, **kwargs)

                holder = threading.Thread(target=hold_lifecycle)
                holder.start()
                try:
                    with patch.object(runtime, '_lifecycle_lock', new=ObservedLock()), \
                         patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=observe_decision):
                        snapshot = runtime.run_once(execution_id='job')
                    self.assertTrue(entered.is_set())
                    self.assertTrue(held.is_set())
                    self.assertEqual(1, len(entry))
                    lease, work_deadline = entry[0]
                    current = runtime.kernel.get('job')
                    self.assertEqual((lease.attempt, lease.fence), (current.attempt, current.fence))
                    if mode == 'release' and attempt + 1 < attempts and current.state == 'running' and not decisions:
                        continue
                    if mode == 'release':
                        self.assertEqual('timed_out', current.state, (admissions, decisions))
                        self.assertEqual([(current.attempt, current.fence, current.result)], decisions)
                        self.assertEqual(current.result, snapshot.result)
                        self.assertGreaterEqual(current.result.completed_at, work_deadline)
                    else:
                        self.assertEqual([], decisions)
                        self.assertEqual('running', current.state)
                        self.assertIsNone(current.result)
                        self.assertEqual(lease, current.lease)
                    self.assertEqual(1, len(admissions), admissions)
                    blocking, timeout, acquired = admissions[0]
                    self.assertTrue(blocking)
                    self.assertGreater(timeout, 0)
                    self.assertLessEqual(timeout, .1)
                    self.assertEqual(acquired, mode != 'hold')
                    return
                finally:
                    arm.set()
                    release_holder.set()
                    release_handler.set()
                    holder.join(5)
                    runtime.close()
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_monitor_rechecks_live_projection_before_timeout_commit(self):
        self.exercise_coarse_projection(advances=True)

    def test_monitor_preserves_running_when_projection_stays_live(self):
        self.exercise_coarse_projection(advances=False)

    def exercise_coarse_projection(self, *, advances):
        attempts = 3 if os.name == 'nt' else 2
        for attempt in range(attempts):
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
                    if advances and attempt + 1 < attempts and len(decision_views) == 1 and snapshot.state == 'running':
                        continue
                    self.assertGreater(decision_views[0].remaining_work_seconds, 0)
                    if advances:
                        self.assertEqual(snapshot.state, 'timed_out', decision_views)
                        self.assertEqual(decision_views[-1].remaining_work_seconds, 0)
                        self.assertEqual(snapshot.result.to_dict(), runtime.kernel.get('job').result.to_dict())
                    else:
                        self.assertGreater(decision_views[-1].remaining_work_seconds, 0)
                        self.assertEqual(snapshot.state, 'running')
                        self.assertIsNone(runtime.kernel.get('job').result)
                    return
                finally:
                    release.set()
                    runtime.close()
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_effect_preparation_races_monitor_decision(self):
        attempts = 3 if os.name == 'nt' else 2
        for attempt in range(attempts):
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
                    if not release.wait(10 if os.name == 'nt' else 4):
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
                    if attempt + 1 < attempts and not release.is_set() and result.state == 'running':
                        continue
                    self.assertTrue(release.is_set())
                    snapshot = runtime.kernel.get('job')
                    self.assertEqual(result.state, snapshot.state)
                    self.assertIn(snapshot.state, {'timed_out', 'recovery_required'})
                    if snapshot.state == 'timed_out':
                        self.assertEqual(performed, [])
                    else:
                        self.assertEqual(snapshot.recovery_effect_id, 'racing-effect')
                        self.assertEqual(runtime.kernel.get_effect('racing-effect').execution_id, 'job')
                    return
                finally:
                    release.set()
                    runtime.close()
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_expired_command_deadline_does_not_queue_timeout_retry(self):
        attempts = 3 if os.name == 'nt' else 1
        for attempt in range(attempts):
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
                        timeout_seconds=10 if os.name == 'nt' else 5,
                        deadline_at=time.time() + (5 if os.name == 'nt' else 2),
                        payload={'call_file': str(Path(directory) / 'calls')},
                        retry_policy=RetryPolicy(max_attempts=2, retry_timeouts=True)))
                    with patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=decide):
                        result = runtime.run_once(execution_id='retry-job')
                        if (
                            os.name == 'nt'
                            and attempt + 1 < attempts
                            and result.state == 'running'
                            and not decisions
                        ):
                            continue
                        self.assertEqual(result.state, 'timed_out', decisions)
                        self.assertEqual(runtime.kernel.get('retry-job').state, 'timed_out')
                        runtime.run_once(execution_id='retry-job')
                    self.assertEqual(len(decisions), 1)
                    self.assertEqual((Path(directory) / 'calls').read_text().splitlines(), ['entry'])
                    self.assertEqual(runtime.kernel.get('retry-job').attempt, 1)
                    return
                finally:
                    try:
                        runtime.close()
                    finally:
                        activation.close(deadline_at=time.monotonic() + (8 if os.name == 'nt' else 2))

    def test_monitor_timeout_uses_proven_completion_time_for_command_deadline(self):
        wall = time.time()
        deadline = wall + 2
        with tempfile.TemporaryDirectory() as directory, \
                SQLiteKernel(Path(directory) / 'kernel', now=lambda: wall) as kernel:
            kernel.submit(ExecutionCommandV2('job', 'job', 'registry', 'corr', None, 'work', 1,
                RetryPolicy(max_attempts=2, retry_timeouts=True), 5, {}, deadline_at=deadline))
            lease = kernel.claim_and_start('owner', execution_id='job', lease_seconds=20)
            pending = kernel.prepare_execution_budget(lease)
            budget = kernel.confirm_handler_entry(lease, pending.enter_handler(
                5, origin_id='execution:job', sample=pending.checkpoint))
            sample = replace(budget.checkpoint, elapsed_at=budget.checkpoint.elapsed_at + 2.5, wall_at=wall)
            expired = budget.view(sample=sample)
            self.assertEqual(expired.remaining_work_seconds, 0)
            self.assertLess(kernel.current_time(), deadline)
            result = ExecutionResultV2('timeout-result', 'job', 'timed_out', lease.attempt, lease.fence,
                [], kernel.get('job').started_at, expired.observed_at, 'corr', None, None,
                ExecutionError('execution_deadline_exhausted', 'expired', True, {}))
            with patch('dispatcher_sdk.execution_kernel._sqlite_completion.sample_clock', return_value=sample):
                current = kernel._complete_monitor_timeout(lease, result, budget_envelope=budget,
                    authority_check=lambda: None, strict_deadline=time.monotonic() + .1)
            self.assertEqual(current.state, 'timed_out')
            self.assertEqual(current.result, result)
            self.assertIsNone(kernel.claim_and_start('other', execution_id='job'))

    def test_unresolved_foreign_budget_sample_blocks_timeout_decision(self):
        attempts = 3 if os.name == 'nt' else 2
        for attempt in range(attempts):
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
                            state['token'] = runtime.kernel._begin_budget_sample('job', timeout_seconds=2, _owner=owner)
                        except Exception as exc:
                            state['arm_error'] = repr(exc)
                            raise
                        return decide(*args, **kwargs)
                    finally:
                        monitor_decided.set()
                try:
                    with patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=arm_and_decide):
                        result = runtime.run_once(execution_id='job')
                    if attempt + 1 < attempts and 'token' not in state and 'arm_error' not in state and result.state == 'running':
                        continue
                    self.assertIn('token', state, state.get('arm_error'))
                    self.assertEqual(result.state, 'running')
                    self.assertIsNone(runtime.kernel.get('job').result)
                    self.assertIs(runtime.kernel._budget_sample_owners[state['token']], owner)
                    with contextlib.closing(sqlite3.connect((root / 'kernel').as_uri() + '?mode=ro', uri=True)) as db, db:
                        self.assertEqual(db.execute('SELECT execution_id FROM kernel_budget_samples WHERE token=?',
                                                    (state['token'],)).fetchone(), ('job',))
                    return
                finally:
                    monitor_decided.set()
                    if 'token' in state:
                        runtime.kernel._finish_budget_sample(state['token'], 'job',
                            state['context'].budget_envelope, timeout_seconds=2, _owner=owner)
                    runtime.close()
                    activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))


if __name__ == '__main__':
    unittest.main()
