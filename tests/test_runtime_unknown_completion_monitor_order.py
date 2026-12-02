"""A later monitor observation cannot replace an already published fact."""
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.context import HandlerContext
from tests.test_runtime_settlement import settlement_gated_success


class UnknownCompletionMonitorOrderTests(unittest.TestCase):
    def test_published_unknown_completion_precedes_monitor_failure(self):
        for failure in ('unknown', 'expired'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                ready, release, calls = (root / name for name in ('ready', 'release', 'calls'))
                runtime = Kernel.open_sqlite(root / 'kernel.db', {'work': settlement_gated_success}, isolation_mode='thread')
                parked, resume, published = (threading.Event() for _ in range(3))
                captured, outcomes, errors = [], [], []
                original_monitor = HandlerContext._monitor_budget
                original_capture = runtime_module._capture_completion_time
                original_publish = runtime_module.Future.set_result

                class DelayedMonitorView:
                    # Runtime reads this property after releasing the sampling
                    # gate. Publication must be able to acquire that gate while
                    # the already sampled monitor result is delayed.
                    @property
                    def clock_status(self):
                        parked.set()
                        if not resume.wait(12 if os.name == 'nt' else 4):
                            raise TimeoutError('monitor gate')
                        return 'unknown' if failure == 'unknown' else 'trusted'

                    remaining_work_seconds = 0

                def monitor(context, *args, **kwargs):
                    view = original_monitor(context, *args, **kwargs)
                    if ready.exists() and not parked.is_set():
                        return DelayedMonitorView()
                    return view

                def capture(outcome, context, **kwargs):
                    token = runtime.kernel._begin_budget_sample(context.lease.execution_id, timeout_seconds=2)
                    try:
                        # Force one bounded unavailable capture, rather than
                        # waiting the whole business window for our own held
                        # guard. The execution's ten-second limit is unchanged.
                        kwargs['work_deadline'] = min(kwargs['work_deadline'], time.monotonic() + .1)
                        original_capture(outcome, context, **kwargs)
                        captured.append((dict(outcome), context.lease))
                    finally:
                        runtime.kernel._finish_budget_sample(
                            token, context.lease.execution_id, context.budget_envelope, timeout_seconds=2)

                def publish(future, outcome):
                    original_publish(future, outcome)
                    if isinstance(outcome, dict) and outcome.get('completion_time_known') is False:
                        outcomes.append(outcome)
                        published.set()

                def drive():
                    try:
                        runtime.run_once(execution_id='monitor-order')
                    except BaseException as error:
                        errors.append(error)

                driver = threading.Thread(target=drive, daemon=True)
                try:
                    runtime.submit(runtime.command('work', execution_id='monitor-order', idempotency_key='monitor-order',
                        correlation_id='monitor-order', timeout_seconds=20 if os.name == 'nt' else 10,
                        payload={'ready': str(ready), 'release': str(release), 'call_log': str(calls)}))
                    with patch.object(HandlerContext, '_monitor_budget', monitor), \
                         patch.object(runtime_module, '_capture_completion_time', capture), \
                         patch.object(runtime_module.Future, 'set_result', publish):
                        driver.start()
                        self.assertTrue(parked.wait(12 if os.name == 'nt' else 3))
                        release.touch()
                        self.assertTrue(published.wait(10 if os.name == 'nt' else 3), {'captured': captured, 'errors': errors})
                        self.assertFalse(captured[0][0]['completion_time_known'])
                        # Serialized capture fences the unresolved sample before
                        # taking a return-time sample, so no retry proof exists.
                        # Preserve the actual unknown fact and its cause instead.
                        self.assertTrue(captured[0][0]['completion_time_error'])
                        self.assertEqual(outcomes[0]['completion_time_error'], captured[0][0]['completion_time_error'])
                        resume.set()
                        driver.join(10 if os.name == 'nt' else 4)
                        self.assertFalse(driver.is_alive())
                        self.assertEqual(errors, [])
                        records = runtime._settlement_journal.inspect(
                            'monitor-order', timeout_seconds=2.0 if os.name == 'nt' else .5)
                        self.assertEqual(len(records), 1)
                        self.assertEqual(records[0]['deferred']['kind'], 'completion_time_unknown')
                        self.assertEqual(records[0]['deferred']['outcome']['completion_time_error'], captured[0][0]['completion_time_error'])
                        self.assertEqual(records[0]['deferred']['outcome']['value'],
                            {'message': 'actual handler returned while lifecycle was held'})
                        self.assertEqual(calls.read_text().splitlines(), ['monitor-order'])
                finally:
                    release.touch()
                    resume.set()
                    if driver.ident is not None:
                        driver.join(10 if os.name == 'nt' else 4)
                    if not driver.is_alive():
                        runtime.close()
