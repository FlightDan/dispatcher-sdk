"""Recover a native receipt after a hard exit at the committed Kernel boundary."""

from contextlib import closing
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.errors import HandlerExecutionError, StorageIsolationError
from dispatcher_sdk.execution_kernel.settlement import SettlementBusyError
from tests._acceptance_evidence import retained_directory
from tests.test_runtime_settlement import settlement_success


def retryable_failure(payload, context):
    with Path(payload["call_log"]).open("a") as stream:
        stream.write(context.command.execution_id + "\n")
    raise HandlerExecutionError("original_failure", "original retryable failure", retryable=True)


retryable_failure.__execution_kernel_revision__ = "hard-exit-retryable-failure-v1"


def open_runtime(root):
    return Kernel.open_sqlite(root / "kernel.sqlite3",
                              {"work": settlement_success, "retryable": retryable_failure},
                              isolation_mode="process")


def drive(root, handler):
    runtime = open_runtime(root)
    runtime.submit(runtime.command(handler, execution_id="original", idempotency_key="original",
        correlation_id="original", timeout_seconds=12,
        payload={"call_log": str(root / "entries"), "value": 17}))
    journal = runtime._settlement_journal
    record = journal.record
    complete = runtime.kernel._complete_sdk_result
    service_spec = runtime._service_spec
    # Isolate the independent writer fault from a concurrent native supervisor
    # checkpoint admission failure. The process worker still captures its return.
    runtime._service_spec = lambda lease: {**service_spec(lease), "guard_budget": False}
    rejected = None
    writer = None
    writer_lock = threading.Lock()

    def block_original_receipt(lease, result, **kwargs):
        nonlocal writer, rejected
        with writer_lock:
            if writer is None:
                writer = sqlite3.connect(journal.path)
                writer.execute("BEGIN IMMEDIATE")
        try:
            return record(lease, result, **kwargs)
        except SettlementBusyError as error:
            if rejected is None:
                rejected = {"lease": lease.to_dict(), "result": result.to_dict(),
                            "evidence": kwargs["evidence"], "journal_error": str(error)}
            raise

    def pause_after_commit(lease, result, **kwargs):
        completed = complete(lease, result, **kwargs)
        assert completed.result is not None and rejected is not None, (completed, rejected)
        kernel_result = completed.result.to_dict()
        payload = {**rejected, "kernel_revision": completed.revision, "kernel_result": kernel_result,
                   "driver_pid": os.getpid(), "committed_at": time.monotonic()}
        temporary = root / "commit.tmp"
        temporary.write_text(json.dumps(payload), encoding="utf-8")
        temporary.rename(root / "commit.json")
        signal.pause()
        raise AssertionError("test driver must hard exit at the original commit")

    journal.record = block_original_receipt
    runtime.kernel._complete_sdk_result = pause_after_commit
    runtime.run_once(execution_id="original")
    raise AssertionError("native terminal CAS did not reach the crash boundary")


@unittest.skipUnless(sys.platform.startswith("linux"), "requires a Linux process worker")
class NativeSettlementHardExitTests(unittest.TestCase):
    def test_reopen_repairs_exact_receipt_without_reinvocation(self):
        self._exercise("work", "succeeded")

    def test_reopen_repairs_original_failure_under_retry_exhausted_terminal(self):
        self._exercise("retryable", "dead")

    def _exercise(self, handler, terminal_state):
        root = retained_directory("sdk-native-settlement-hard-exit-")
        print(f"hard_exit_evidence={root}", flush=True)
        with (root / "driver.log").open("wb") as log:
            driver = subprocess.Popen([sys.executable, "-m", "tests.test_native_settlement_hard_exit",
                                       str(root), handler], stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 18
                while not (root / "commit.json").exists():
                    self.assertIsNone(driver.poll(), (root / "driver.log").read_text())
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(.025)
                original = json.loads((root / "commit.json").read_text())
                self.assertEqual(original["driver_pid"], driver.pid)
                kernel_result = original["kernel_result"]
                if terminal_state == "dead":
                    self.assertEqual(kernel_result["error"]["code"], "retry_exhausted")
                    self.assertEqual(kernel_result["error"]["details"]["last_result"], original["result"])
                else:
                    self.assertEqual(kernel_result, original["result"])
                with (
                    self.readonly(root / "kernel.sqlite3") as kernel,
                    self.readonly(root / "kernel.sqlite3.settlements.sqlite3") as journal,
                ):
                    state, revision, result = kernel.execute(
                        "SELECT state,revision,result_json FROM kernel_executions WHERE execution_id='original'"
                    ).fetchone()
                    self.assertEqual((state, revision, json.loads(result)),
                                     (terminal_state, original["kernel_revision"], kernel_result))
                    self.assertEqual(journal.execute("SELECT state FROM settlement_records").fetchall(), [])
                driver.kill()
                self.assertEqual(driver.wait(timeout=3), -signal.SIGKILL)
            finally:
                if driver.poll() is None:
                    driver.kill()
                    driver.wait(timeout=3)

        with open_runtime(root) as runtime:
            with self.readonly(root / "kernel.sqlite3") as db:
                handoff = db.execute("SELECT sequence,event_id,payload_json "
                    "FROM kernel_lifecycle_outbox WHERE phase='sdk_committed_settlement' AND delivered=0").fetchone()
            if handoff is None:
                reports = runtime.recover_completions(timeout_seconds=2)
                self.fail(f"missing committed settlement handoff; recovery={reports!r}; "
                          f"receipts={runtime._settlement_journal.inspect('original')!r}")
            sequence, event_id, payload = handoff
            payload = json.loads(payload)
            self.assertEqual(payload["result"], original["result"])
            identity = {"execution_id": "original", "attempt": 1, "fence": 1}
            # A written lifecycle note alone cannot acknowledge settlement.
            runtime._settlement_journal.lifecycle_note(identity, "sdk_committed_settlement", payload,
                store_id=runtime.kernel.kernel_store_identity(), outbox_sequence=sequence)
            with self.assertRaises(StorageIsolationError):
                runtime.kernel.lifecycle_ack(sequence, event_id, timeout_seconds=1)
            with self.assertRaises(StorageIsolationError):
                runtime.kernel.lifecycle_ack_batch([(sequence, event_id)], timeout_seconds=1)
            ack = runtime.kernel.lifecycle_ack

            def lose_receipt_ack(sequence, event, **kwargs):
                if event == event_id:
                    raise OSError("fixture lost the committed receipt ACK")
                return ack(sequence, event, **kwargs)

            with patch.object(runtime.kernel, "lifecycle_ack", side_effect=lose_receipt_ack):
                runtime.recover_completions(timeout_seconds=2)
                first, = runtime._settlement_journal.inspect("original")
                self.assertEqual(first["state"], "recorded")
                self.assertFalse(runtime.kernel.lifecycle_event_delivered(event_id, identity=("original", 1, 1)))

        with open_runtime(root) as reopened:
            reopened.recover_completions(timeout_seconds=2)
            reopened.recover_completions(timeout_seconds=2)
            self.assertTrue(reopened.kernel.lifecycle_event_delivered(event_id, identity=("original", 1, 1)))
            receipt, = reopened._settlement_journal.inspect("original")
            self.assertEqual(receipt, first)
            self.assertEqual(receipt["lease"], original["lease"])
            self.assertEqual(receipt["result"], original["result"])
            self.assertEqual(receipt["evidence"], {**original["evidence"], "execution_state": terminal_state,
                "execution_revision": original["kernel_revision"], "result_id": original["result"]["result_id"]})
            self.assertEqual((receipt["identity"]["attempt"], receipt["identity"]["fence"]), (1, 1))
            self.assertEqual(reopened.kernel.get("original").result.to_dict(), kernel_result)
            self.assertEqual(len((root / "entries").read_text().splitlines()), 1)
            (root / "recovered.json").write_text(json.dumps(receipt, indent=2), encoding="utf-8")

    def readonly(self, path):
        return closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True))


if __name__ == "__main__":
    # The driver and reopened Runtime must share an importable registry.
    from tests.test_native_settlement_hard_exit import drive as run_driver

    run_driver(Path(sys.argv[1]), sys.argv[2])
