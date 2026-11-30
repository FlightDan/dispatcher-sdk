"""Persisted observation must not wait for volatile settlement ownership."""
import tempfile
import threading
import time
import unittest
from pathlib import Path

from tests import test_runtime_delivery_v8_integration as fixture


def handler(payload, context):
    return "unused"


handler.__execution_kernel_revision__ = "observe-pending-lock-budget-v1"


class ObservePendingLockBudgetTests(unittest.TestCase):
    def test_busy_local_settlement_lock_reports_unknown_without_waiting(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                Path(directory), handler, timeout_seconds=5)
            held, release = threading.Event(), threading.Event()
            def owner():
                with runtime._pending_settlements._lock:
                    held.set()
                    release.wait(2)
            worker = threading.Thread(target=owner)
            worker.start()
            try:
                self.assertTrue(held.wait(1))
                start = time.monotonic()
                report = runtime.observe("job", timeout=.1)
                elapsed = time.monotonic() - start
                self.assertLess(elapsed, .5)
                self.assertFalse(report["complete"])
                self.assertEqual(report.get("local_settlement_inspection"), "unknown")
                self.assertNotIn("local_settlement_obligations", report)
                self.assertEqual(runtime.kernel.get("job").state, "queued")
            finally:
                release.set()
                worker.join(3)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)
