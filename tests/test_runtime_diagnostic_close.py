"""Close retains ownership of finished lifecycle producers until retired."""
import contextlib
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.runtime import _UnpersistedDiagnosticsError


def handler(payload, context):
    return payload


handler.__execution_kernel_revision__ = "diagnostic-close-test-v1"


class DiagnosticCloseTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "kernel.sqlite3"
        self.runtime = Kernel.open_sqlite(self.path, {"work": handler}, isolation_mode="thread")
        self.runtime.submit(self.runtime.command("work", execution_id="job", idempotency_key="job",
            correlation_id="job", timeout_seconds=10, payload={}))
        self.identity = ("job", 0, 0)
        for token in ("finished", "uncertain"):
            self.assertEqual(self.runtime.kernel.lifecycle_reserve(*self.identity, token, slots=2), token)
        with self.runtime._diagnostic_pending_lock:
            self.runtime._lifecycle_producers[self.identity] = "finished"
            self.runtime._lifecycle_token_generations["finished"] = self.identity
            self.runtime._lifecycle_active_tokens.add("finished")
        self.assertTrue(self.runtime._diagnostic_note(
            {"execution_id": "job", "attempt": 0, "fence": 0}, "known_fact", {"value": 1},
            timeout_seconds=3))
        with self.runtime._diagnostic_pending_lock:
            self.assertFalse(self.runtime._diagnostic_pending)
            self.runtime._lifecycle_finished.add("finished")

    def states(self):
        with contextlib.closing(sqlite3.connect(f"file:{self.path}?mode=ro", uri=True)) as db, db:
            return dict(db.execute("SELECT token,state FROM kernel_lifecycle_producers"))

    def test_close_reports_unretired_producer_then_explicit_retry_retires_it(self):
        calls = []
        def blocked(token, *, identity, timeout_seconds):
            calls.append((token, identity, timeout_seconds))
            raise TimeoutError("injected producer finish failure")
        try:
            with patch.object(self.runtime.kernel, "lifecycle_finish", side_effect=blocked):
                with self.assertRaises(_UnpersistedDiagnosticsError):
                    self.runtime.close()
            self.assertTrue(calls)
            self.assertTrue(all(token == "finished" and identity == self.identity and 0 < timeout <= 1
                                for token, identity, timeout in calls))
            self.assertEqual(self.states(), {"finished": "open", "uncertain": "open"})
            self.assertIn("finished", self.runtime._lifecycle_finished)
            self.assertFalse(self.runtime._kernel_storage_closed)
            self.runtime.close()
            self.assertEqual(self.states(), {"finished": "closed", "uncertain": "open"})
            self.assertTrue(self.runtime._kernel_storage_closed)
        finally:
            if not self.runtime._kernel_storage_closed:
                self.runtime.close()

    def test_healthy_close_retires_only_owned_finished_producer(self):
        self.runtime.close()
        self.assertEqual(self.states(), {"finished": "closed", "uncertain": "open"})
        self.assertTrue(self.runtime._kernel_storage_closed)
