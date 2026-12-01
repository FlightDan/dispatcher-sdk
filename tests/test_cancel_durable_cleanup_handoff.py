"""Cancellation can use an exact durable reap fact after registration loss."""
import os
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.cancellation import inspect_cancellation_journal


def handler(payload, context):
    return payload


handler.__execution_kernel_revision__ = "cancel-durable-cleanup-fixture-v1"


class CancelDurableCleanupHandoffTests(unittest.TestCase):
    def test_restart_reads_only_exact_durable_supervisor_reap(self):
        cases = (("exact", "process_cleanup", 0, "runtime_supervisor_reaped", "confirmed"),
                 ("other_fence", "process_cleanup", 1, "runtime_supervisor_reaped", "unknown"),
                 ("containment_only", "worker_tree_cleanup_observed", 0,
                  "posix_supervisor_containment", "unknown"))
        for name, phase, fence_offset, source, expected in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                options = dict(isolation_mode="process", cancellation_journal_path=str(root / "cancel.db"),
                               source_id="cleanup-fixture")
                runtime = Kernel.open_sqlite(root / "kernel.db", {"handler": handler}, **options)
                runtime.submit(runtime.command("handler", execution_id="x", idempotency_key="x",
                                               correlation_id="run", timeout_seconds=20, payload={}))
                lease = runtime.kernel.claim_and_start("fixture-owner", execution_id="x")
                # Seed a synthetic durable input; no worker or supervisor was
                # launched by this test. The note remains after reopening.
                runtime._settlement_journal.note(
                    {"execution_id": "x", "attempt": lease.attempt, "fence": lease.fence + fence_offset},
                    phase, {"state": "confirmed", "source": source},
                    timeout_seconds=5 if os.name == "nt" else 1)
                runtime.close()
                runtime = Kernel.open_sqlite(root / "kernel.db", {"handler": handler}, **options)
                try:
                    self.assertFalse(runtime._process_registration_events)
                    snapshot = runtime.kernel.get("x")
                    runtime.cancel("x", expected_revision=snapshot.revision,
                                   timeout_seconds=10 if os.name == "nt" else 2)
                    snapshot = runtime.kernel.get("x")
                    page = inspect_cancellation_journal(root / "cancel.db", source_id="cleanup-fixture",
                                                        kernel_path=root / "kernel.db", snapshot=snapshot)
                    self.assertEqual(page.receipts[0].phases["process_cleanup"]["state"], expected)
                finally:
                    runtime.close()
