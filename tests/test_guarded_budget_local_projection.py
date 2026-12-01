"""Unregistered local timer projections cannot become sampled facts."""

import time
import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from dispatcher_sdk.execution_kernel import _process_runtime as runtime
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, BudgetEnvelope, DeadlineConstraint, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import HandlerExecutionError
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class GuardedBudgetLocalProjectionTests(unittest.TestCase):
    def setUp(self):
        checkpoint = sample_clock()
        self.envelope = BudgetEnvelope(
            (DeadlineConstraint('original', 'execution', checkpoint.wall_at + 30),), checkpoint)

    def test_projection_is_not_passed_to_capture_or_retained_by_tracker(self):
        received = []
        def capture(envelope, *, timeout_seconds):
            received.append(envelope)
            return envelope
        projected_sample = self.envelope.checkpoint.__class__(
            self.envelope.checkpoint.wall_at + 5, self.envelope.checkpoint.elapsed_at + 5,
            self.envelope.checkpoint.domain_id, self.envelope.checkpoint.domain_scope,
            self.envelope.checkpoint.unknown_reason)
        with patch.object(runtime, '_elapsed_budget_sample', return_value=projected_sample):
            tracker = runtime._BudgetTracker(self.envelope, None, capture)
            tracker.bound(time.monotonic() + 10)
        self.assertEqual(received, [self.envelope])
        self.assertEqual(tracker.envelope, self.envelope)

    def test_expired_window_does_not_return_unregistered_projection(self):
        with self.assertRaisesRegex(BudgetClockUnknownError, 'budget_clock_capture_deadline_elapsed'):
            runtime._capture_budget_until(self.envelope, lambda *_args, **_kwargs: self.fail('sampled'),
                                          time.monotonic() - 1)

    def test_real_sqlite_does_not_publish_timer_only_projection(self):
        with TemporaryDirectory() as directory:
            wall = time.time()
            kernel = SQLiteKernel(Path(directory) / 'kernel', now=lambda: wall)
            try:
                command = ExecutionCommandV2('x', 'x', 'run', 'corr', None, 'work', 1,
                                             RetryPolicy(), 30, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner')
                envelope = kernel.prepare_execution_budget(lease)
                anchor = envelope.checkpoint
                timer_sample = anchor.__class__(anchor.wall_at + 5, anchor.elapsed_at + 5,
                                                anchor.domain_id, anchor.domain_scope,
                                                anchor.unknown_reason)
                capture = _KernelBudgetCapture(kernel, 'x')
                with patch.object(runtime, '_elapsed_budget_sample', return_value=timer_sample):
                    result = runtime._capture_budget_until(envelope, capture, time.monotonic() + 1)
                watermark = kernel._connection.execute('SELECT watermark FROM kernel_clock').fetchone()[0]
                self.assertLess(result.checkpoint.wall_at, anchor.wall_at + 5)
                self.assertLess(watermark, anchor.wall_at + 5)
                self.assertEqual(kernel._connection.execute(
                    'SELECT token FROM kernel_budget_samples').fetchall(), [])
            finally:
                kernel.close()

    def test_signal_guard_keeps_local_projection_out_of_published_fact(self):
        anchor = self.envelope.checkpoint
        projected = anchor.__class__(anchor.wall_at + 5, anchor.elapsed_at + 5,
                                     anchor.domain_id, anchor.domain_scope, anchor.unknown_reason)
        inputs = []
        def capture(envelope, *, timeout_seconds):
            inputs.append(envelope)
            return envelope
        with patch.object(runtime, '_elapsed_budget_sample', return_value=projected):
            guard = runtime._DeadlineGuard(time.monotonic() + 10, self.envelope, None,
                                           capture_budget=capture)
            self.assertGreaterEqual(guard.snapshot().checkpoint.wall_at, anchor.wall_at + 5)
            self.assertEqual(guard.published_snapshot(), self.envelope)
            guard.remaining(resample=True)
            self.assertEqual(inputs, [self.envelope])
            self.assertEqual(guard.published_snapshot(), self.envelope)

    def test_signal_guard_capture_error_does_not_merge_alarm_into_next_input(self):
        anchor = self.envelope.checkpoint
        future = anchor.__class__(anchor.wall_at + 5, anchor.elapsed_at + 5,
                                  anchor.domain_id, anchor.domain_scope, anchor.unknown_reason)
        guard = runtime._DeadlineGuard(time.monotonic() + 10, self.envelope, None,
                                       capture_budget=lambda *_args, **_kwargs: None)
        guard._alarm_envelope = self.envelope.recheckpoint(sample=future)
        error = BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
        error.budget_sample_envelope = self.envelope
        with patch.object(runtime, '_capture_budget_until', side_effect=error):
            with self.assertRaises(BudgetClockUnknownError):
                guard.remaining(resample=True)
        received = []
        def captured(envelope, *_args, **_kwargs):
            received.append(envelope)
            return envelope
        with patch.object(runtime, '_capture_budget_until', side_effect=captured):
            guard.remaining(resample=True)
        self.assertEqual(received, [self.envelope])
        self.assertEqual(guard.published_snapshot(), self.envelope)

    def test_real_process_caller_reports_admission_timeout_when_capture_window_expires(self):
        original_sample = runtime._elapsed_budget_sample
        monotonic = time.monotonic()
        projections = 0

        def elapsed(envelope):
            nonlocal monotonic, projections
            projections += 1
            if projections == 2:
                # Exhaust startup during the capture projection regardless of runner scheduling.
                monotonic += .03
            return original_sample(envelope)

        clock = SimpleNamespace(monotonic=lambda: monotonic)
        with patch.object(runtime, 'time', clock), \
                patch.object(runtime, '_elapsed_budget_sample', side_effect=elapsed):
            outcome = runtime.invoke_process_handler(
                db_path='unused', handler=lambda *_: None, command=None, lease=None,
                now=None, start_timeout=.01, budget_envelope=self.envelope,
                capture_budget=lambda *_args, **_kwargs: self.fail('sampled after expiry'),
                service_spec={'guard_budget': True})
        self.assertGreaterEqual(projections, 2)
        self.assertEqual(outcome['kind'], 'timeout')
        self.assertEqual(outcome['phase'], 'admission')
        self.assertEqual(outcome['budget_envelope'], self.envelope.to_dict())

    def test_windows_watchdog_does_not_return_local_timer_projection(self):
        from dispatcher_sdk.execution_kernel import _windows_runtime as windows
        with patch.object(windows.threading.Thread, 'start'):
            watchdog = windows._Watchdog(None, time.monotonic() + 10,
                                         self.envelope, guarded=True)
        watchdog._elapsed_clock = lambda: self.envelope.checkpoint.elapsed_at + 5
        watchdog.retain_capture(self.envelope)
        self.assertGreaterEqual(watchdog.envelope.checkpoint.wall_at,
                                self.envelope.checkpoint.wall_at + 5)
        self.assertEqual(watchdog.snapshot(), self.envelope)
        watchdog.business_deadline(10, envelope=self.envelope, entered=True)
        self.assertEqual(watchdog.snapshot(), self.envelope)

    def test_pending_sample_error_remains_unknown_at_native_cutoff(self):
        error = BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
        error.budget_sample_token = 'original-token'
        error.budget_sample_envelope = self.envelope
        def capture(_envelope, *, timeout_seconds):
            time.sleep(.05)
            raise error
        tracker = runtime._BudgetTracker(self.envelope, None, capture)
        with self.assertRaises(BudgetClockUnknownError) as raised:
            tracker.bound(time.monotonic() + .025)
        self.assertIs(raised.exception, error)
        self.assertEqual(raised.exception.budget_sample_token, 'original-token')
        self.assertEqual(raised.exception.budget_native_cutoff.envelope, self.envelope)

    def test_sample_bearing_deadline_error_remains_unknown(self):
        error = BudgetClockUnknownError('budget_clock_capture_deadline_elapsed')
        error.budget_sample_token = 'pending-token'
        error.budget_sample_envelope = self.envelope
        error.budget_native_cutoff = runtime._NativeBudgetCutoff(1., 2., False, self.envelope)
        tracker = runtime._BudgetTracker(self.envelope, None, lambda *_a, **_k: None)
        with patch.object(runtime, '_capture_budget_until', side_effect=error):
            with self.assertRaises(BudgetClockUnknownError) as raised:
                tracker.bound(time.monotonic() + 1)
        self.assertIs(raised.exception, error)
        self.assertEqual(raised.exception.budget_sample_token, 'pending-token')

    def test_confirm_entry_cutoff_honors_elapsed_clock_when_timer_projection_lags_tick(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            try:
                command = ExecutionCommandV2('x', 'x', 'run', 'corr', None, 'work', 1,
                                             RetryPolicy(), 0.01, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    0.01, origin_id='execution:x')
                anchor = envelope.checkpoint
                expired_sample = anchor.__class__(
                    anchor.wall_at, anchor.elapsed_at + 0.02,
                    anchor.domain_id, anchor.domain_scope, anchor.unknown_reason)
                effects = HandlerEffects(kernel, lease, lambda: True)
                context = HandlerContext(command, lease, effects, budget_envelope=envelope)
                now_mono = time.monotonic()
                # Simulate Windows GetTickCount64 vs QPC tick phase skew: initial
                # native_deadline was projected ~10ms ahead of cutoff.observed_monotonic,
                # while the authoritative elapsed clock already reached remaining == 0.
                error = BudgetClockUnknownError('budget_clock_capture_deadline_elapsed')
                error.budget_native_cutoff = runtime._NativeBudgetCutoff(
                    now_mono + 0.005, now_mono + 0.005, False, envelope)
                with patch.object(context, '_sample', return_value=anchor), \
                        patch.object(BudgetEnvelope, 'deadline_monotonic', return_value=now_mono + 0.015), \
                        patch.object(context, '_capture_budget', side_effect=error), \
                        patch.object(runtime, '_elapsed_budget_sample', return_value=expired_sample):
                    with self.assertRaises(HandlerExecutionError) as raised:
                        runtime._confirm_handler_entry(context)
                self.assertEqual(raised.exception.code, 'execution_deadline_exhausted')

                # When the authoritative elapsed clock still has remaining work time and
                # observed_monotonic < native_deadline, cutoff must stay unknown.
                premature = BudgetClockUnknownError('budget_clock_capture_deadline_elapsed')
                premature.budget_native_cutoff = runtime._NativeBudgetCutoff(
                    now_mono + 0.005, now_mono + 0.005, False, envelope)
                with patch.object(context, '_sample', return_value=anchor), \
                        patch.object(BudgetEnvelope, 'deadline_monotonic', return_value=now_mono + 0.015), \
                        patch.object(context, '_capture_budget', side_effect=premature), \
                        patch.object(runtime, '_elapsed_budget_sample', return_value=anchor):
                    with self.assertRaises(HandlerExecutionError) as raised_unknown:
                        runtime._confirm_handler_entry(context)
                self.assertEqual(raised_unknown.exception.code, 'budget_clock_unknown')
            finally:
                kernel.close()


if __name__ == '__main__':
    unittest.main()
