"""A deadline crossed just before the first capture remains an admission timeout."""

import time
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import _process_runtime as runtime
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, DeadlineConstraint, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture


class GuardedAdmissionCutoffRaceTests(unittest.TestCase):
    def test_windows_expired_admission_retains_unknown_capture_owner(self):
        from dispatcher_sdk.execution_kernel import _windows_runtime as windows

        checkpoint = sample_clock()
        envelope = BudgetEnvelope(
            (DeadlineConstraint('tool', 'tool', checkpoint.wall_at - 1),), checkpoint)
        capture = _KernelBudgetCapture(None, 'execution')
        ready, release = threading.Event(), threading.Event()

        def owner():
            with capture._lock:
                capture._pending = ('owned-token', None)
                ready.set()
                release.wait(2)

        thread = threading.Thread(target=owner)
        thread.start()
        try:
            self.assertTrue(ready.wait(1))
            outcome = windows.invoke_windows_handler(
                db_path='/unused', handler=None, command=None, lease=None,
                now=None, start_timeout=1, budget_envelope=envelope,
                capture_budget=capture)
        finally:
            release.set()
            thread.join(1)
        self.assertEqual(outcome['kind'], 'timeout', outcome)
        self.assertEqual(outcome['budget_checkpoint']['state'], 'unknown', outcome)

    def test_original_start_cutoff_crossed_before_capture(self):
        checkpoint = sample_clock()
        envelope = BudgetEnvelope(
            (DeadlineConstraint('tool', 'tool', checkpoint.wall_at + 30),), checkpoint)
        original_capture_until = runtime._capture_budget_until
        original_bound = runtime._BudgetTracker.bound
        seen_deadlines = []
        original_deadlines = []
        samples = []
        phases = []

        def cross_cutoff(envelope, capture, deadline, **kwargs):
            seen_deadlines.append(deadline)
            time.sleep(max(0, deadline - time.monotonic()) + .01)
            while time.monotonic() <= deadline:
                time.sleep(.002)
            return original_capture_until(envelope, capture, deadline, **kwargs)

        def capture(envelope, *, timeout_seconds):
            samples.append(envelope)
            return envelope

        def record_bound(tracker, deadline, **kwargs):
            original_deadlines.append(deadline)
            return original_bound(tracker, deadline, **kwargs)

        with patch.object(runtime, '_capture_budget_until', side_effect=cross_cutoff), \
             patch.object(runtime._BudgetTracker, 'bound', new=record_bound), \
             patch.object(runtime.multiprocessing, 'get_context') as get_context:
            outcome = runtime.invoke_process_handler(
                db_path='unused', handler=lambda *_: self.fail('handler entered'),
                command=None, lease=None, now=None, start_timeout=.05,
                budget_envelope=envelope, capture_budget=capture,
                on_phase=lambda phase, details: phases.append((phase, details)))

        self.assertEqual(len(seen_deadlines), 1)
        self.assertEqual(seen_deadlines, original_deadlines)
        self.assertEqual(samples, [])
        get_context.assert_not_called()
        self.assertEqual(phases, [('supervisor_not_invoked', {'source': 'runtime_pre_spawn'})])
        self.assertEqual(outcome['kind'], 'timeout', outcome)
        self.assertEqual(outcome['phase'], 'admission', outcome)
        self.assertEqual(outcome['budget_envelope']['constraints'], envelope.to_dict()['constraints'])


if __name__ == '__main__':
    unittest.main()
