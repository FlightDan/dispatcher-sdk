"""An expired budget projection must remain visible to sibling completions."""
from dataclasses import replace
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import supervision
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, BudgetEnvelope, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.completion_clock import capture_completion_time
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class ExpiryProjectionGuardTests(unittest.TestCase):
    def test_missing_execution_limits_do_not_leave_unfinishable_marker(self):
        with tempfile.TemporaryDirectory(prefix="sdk-missing-sample-limits-") as directory:
            kernel = SQLiteKernel(Path(directory) / "kernel.sqlite3")
            command = ExecutionCommandV2(
                "unstarted", "unstarted", "run", "run", None, "work", 1,
                RetryPolicy(), 10, {})
            kernel.submit(command)
            envelope = BudgetEnvelope((), sample_clock(), None)
            with self.assertRaisesRegex(BudgetClockUnknownError,
                                        "budget sampling requires admitted execution limits"):
                kernel._sample_budget("unstarted", envelope, timeout_seconds=1)
            with kernel._control_lock(1):
                markers = kernel._connection.execute(
                    "SELECT token FROM kernel_budget_samples").fetchall()
            self.assertEqual(markers, [])
            self.assertFalse(kernel._budget_sample_owners)
            kernel.close()

    def test_expired_projection_is_guarded_and_published_before_retirement(self):
        with tempfile.TemporaryDirectory(prefix="sdk-expired-projection-") as directory:
            wall = [time.time()]
            base = wall[0]
            path = Path(directory) / "kernel.sqlite3"
            original = SQLiteKernel(path, now=lambda: wall[0])
            sibling = SQLiteKernel(path, now=lambda: wall[0])
            context = None
            release = threading.Event()
            thread = None
            try:
                command = ExecutionCommandV2(
                    "original", "original", "run", "run", None, "work", 1,
                    RetryPolicy(), 10, {})
                original.submit(command)
                lease = original.claim_and_start("one", execution_id="original")
                envelope = original.prepare_execution_budget(lease).enter_handler(
                    10, origin_id="execution:original")
                envelope = original.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(original, lease, lambda: True),
                                         budget_envelope=envelope)
                other = replace(command, execution_id="sibling", idempotency_key="sibling",
                                timeout_seconds=100)
                original.submit(other)
                other_lease = original.claim_and_start("two", execution_id="sibling")
                other_envelope = original.prepare_execution_budget(other_lease).enter_handler(
                    100, origin_id="execution:sibling")
                other_envelope = original.confirm_handler_entry(other_lease, other_envelope)
                wall[0] = base + 20
                other_envelope = sibling._sample_budget("sibling", other_envelope, timeout_seconds=1)
                other_envelope = other_envelope.derive(source="tool", origin_id="short-tool",
                    timeout_seconds=.05, sample=other_envelope.checkpoint)
                wall[0] = base + 1
                time.sleep(.12)

                sampled = threading.Event()
                result = {}
                real_sample = supervision.sample_clock

                def gated_sample(*args, **kwargs):
                    fact = real_sample(*args, **kwargs)
                    sampled.set()
                    if not release.wait(3):
                        raise TimeoutError("test sampling gate was not released")
                    return fact

                def capture():
                    try:
                        result["envelope"] = _KernelBudgetCapture(sibling, "sibling")(
                            other_envelope, timeout_seconds=2)
                    except BaseException as error:
                        result["error"] = error

                with patch.object(supervision, "sample_clock", gated_sample):
                    thread = threading.Thread(target=capture)
                    thread.start()
                    self.assertTrue(sampled.wait(1), "budget sampling did not reach its clock")
                    try:
                        with original._control_lock(1):
                            marker = original._connection.execute(
                                "SELECT execution_id,reason FROM kernel_budget_samples").fetchall()
                        self.assertEqual([(row[0], row[1]) for row in marker],
                                         [("sibling", "sampling")])
                        with self.assertRaisesRegex(BudgetClockUnknownError,
                                                    "budget_clock_sample_unresolved:sampling"):
                            capture_completion_time(context)
                    finally:
                        release.set()
                        thread.join(3)
                self.assertFalse(thread.is_alive())
                if "error" in result:
                    raise result["error"]
                captured = result["envelope"]
                self.assertLessEqual(captured.view(sample=captured.checkpoint).remaining_work_seconds, 0)
                with original._control_lock(1):
                    watermark = original._connection.execute(
                        "SELECT watermark FROM kernel_clock WHERE singleton=1").fetchone()[0]
                    pending = original._connection.execute(
                        "SELECT token FROM kernel_budget_samples").fetchall()
                self.assertGreaterEqual(watermark, captured.checkpoint.wall_at)
                self.assertEqual(pending, [])
            finally:
                release.set()
                if thread is not None:
                    thread.join(3)
                if context is not None:
                    context.close()
                sibling.close()
                original.close()


if __name__ == "__main__":
    unittest.main()
