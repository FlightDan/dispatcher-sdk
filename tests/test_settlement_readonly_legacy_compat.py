"""Legacy readonly inspection must not provision coordination storage."""

from pathlib import Path
import tempfile
import unittest

from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
from dispatcher_sdk.maintenance import StorageRetiredError


class SettlementReadonlyLegacyCompatibilityTests(unittest.TestCase):
    def test_readonly_open_does_not_create_lock_files_for_unprovisioned_journal(self):
        with tempfile.TemporaryDirectory(prefix="sdk-legacy-readonly-") as directory:
            root = Path(directory)
            path = root / "journal.sqlite"
            kernel_path = root / "kernel.sqlite"
            binding = {"source_id": "legacy", "kernel_path": kernel_path}
            SettlementJournal(path, **binding, timeout_seconds=2)

            # Simulate an existing legacy store created before coordination
            # files were introduced. The setup owns this disposable directory
            # and all initialization connections have already closed.
            (root / "journal.sqlite.sdk-lock").unlink()
            (root / "journal.sqlite.sdk-lock-anchor").unlink()
            before = sorted(item.name for item in root.iterdir())
            self.assertEqual(["journal.sqlite"], before)

            reader = SettlementJournal.open_readonly(path, **binding, timeout_seconds=2)
            self.assertEqual([], reader.inspect("absent", timeout_seconds=2))
            self.assertEqual(before, sorted(item.name for item in root.iterdir()),
                             "readonly inspection created storage")

            # A retired legacy store must still fail closed on open_readonly
            # even when .sdk-lock / .sdk-lock-anchor are absent.
            (root / "journal.sqlite.sdk-retired.json").write_text('{"operation_id":"op-1"}', encoding="utf-8")
            with self.assertRaises(StorageRetiredError):
                SettlementJournal.open_readonly(path, **binding, timeout_seconds=2)
            self.assertFalse((root / "journal.sqlite.sdk-lock").exists())
            self.assertFalse((root / "journal.sqlite.sdk-lock-anchor").exists())


if __name__ == "__main__":
    unittest.main()
