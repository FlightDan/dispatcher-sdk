"""A completion committed after the monitor handoff retains its exact receipt."""

import inspect
import json
import threading
import time
import traceback
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import Kernel
from tests._acceptance_evidence import retained_directory


def _success(payload, context):
    return {"proof": "real handler returned"}


_success.__execution_kernel_revision__ = "late-commit-receipt-handler-v1"


class LateCommitReceiptTests(unittest.TestCase):
    def test_late_kernel_commit_has_exact_receipt_after_reopen(self):
        root = retained_directory("sdk-late-commit-receipt-")
        path = root / "kernel.sqlite"
        entered, release, monitor_returned, committed = (threading.Event() for _ in range(4))
        evidence = {"directory": str(root), "events": [], "errors": []}
        outcomes, results = [], []
        runtime = reopened = driver = None
        execution_id = "late-commit-receipt"

        def record(event, **data):
            evidence["events"].append({"event": event, "monotonic": time.monotonic(), **data})

        def save():
            (root / "evidence.json").write_text(json.dumps(evidence, indent=2, default=str))

        try:
            runtime = Kernel.open_sqlite(path, {"work": _success}, isolation_mode="thread",
                                         managed_delivery=True)
            kernel = runtime.kernel
            connection = kernel._connection

            def commit_gate(statement):
                if statement != "COMMIT":
                    return
                try:
                    frame = inspect.currentframe().f_back
                    completion_frame = None
                    in_owned_completion = False
                    while frame is not None:
                        if frame.f_code.co_name == "_complete_result":
                            completion_frame = frame
                        if frame.f_code.co_name == "_complete_owned_handler_result":
                            in_owned_completion = True
                        frame = frame.f_back
                    if completion_frame is None or not in_owned_completion:
                        return
                    # SQLite invokes this trace immediately before executing
                    # the real COMMIT, after the transaction's checks and
                    # RELEASE SAVEPOINT, on the original Kernel connection.
                    if (kernel._connection is not connection or not connection.in_transaction
                            or not kernel._precommit_authority_checks):
                        raise AssertionError("unexpected Kernel commit boundary")
                    lease = completion_frame.f_locals["lease"]
                    candidate = completion_frame.f_locals["result"]
                    evidence["lease"] = lease.to_dict()
                    evidence["candidate"] = candidate.to_dict()
                    record("commit_gate_entered", thread=threading.current_thread().name)
                    entered.set()
                    if not release.wait(12):
                        raise TimeoutError("completion commit gate was not released")
                    record("commit_gate_released", monitor_returned=monitor_returned.is_set())
                except BaseException:
                    # SQLite ignores trace callback exceptions, so preserve
                    # them explicitly for the test's final assertion.
                    evidence["errors"].append(traceback.format_exc())

            connection.set_trace_callback(commit_gate)
            original_complete = kernel._complete_owned_handler_result

            def complete(*args, **kwargs):
                result = original_complete(*args, **kwargs)
                record("commit_returned", transaction_open=connection.in_transaction)
                if not connection.in_transaction:
                    committed.set()
                return result

            kernel._complete_owned_handler_result = complete
            original_invoke = runtime._invoke_thread

            def invoke(*args, **kwargs):
                outcome = original_invoke(*args, **kwargs)
                outcomes.append(dict(outcome))
                record("monitor_returned", outcome=outcome)
                monitor_returned.set()
                return outcome

            runtime._invoke_thread = invoke
            runtime.submit(runtime.command("work", execution_id=execution_id,
                idempotency_key=execution_id, correlation_id=execution_id,
                timeout_seconds=3, payload={}))

            def drive():
                try:
                    results.append(runtime.run_once(execution_id=execution_id))
                except BaseException:
                    evidence["errors"].append(traceback.format_exc())

            driver = threading.Thread(target=drive, name="late-commit-driver")
            driver.start()
            self.assertTrue(entered.wait(8), "worker never reached Kernel COMMIT")
            self.assertTrue(monitor_returned.wait(8), "monitor did not return while COMMIT was held")
            self.assertEqual(outcomes[0].get("reason"), "completion_handoff_pending")
            self.assertFalse(committed.is_set())
            release.set()
            driver.join(10)
            self.assertFalse(driver.is_alive(), "driver did not exit after release")
            self.assertEqual(evidence["errors"], [])
            self.assertTrue(committed.is_set(), "real SQLite COMMIT did not succeed")
            self.assertEqual(len(results), 1)

            # Wait for the exact worker owner to leave before closing its store.
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                with runtime._thread_lock:
                    active = bool(runtime._thread_authorities)
                if not active:
                    break
                threading.Event().wait(.01)
            self.assertFalse(active, "completion worker remains active")
            evidence["worker_exited"] = True
            completed = runtime.kernel.get(execution_id)
            self.assertEqual(completed.state, "succeeded")
            self.assertEqual(completed.result.to_dict(), evidence["candidate"])
            evidence["before_close"] = runtime.observe(execution_id, timeout=2)
            evidence["recovery_before_close"] = runtime.recover_completions(timeout_seconds=1)
            connection.set_trace_callback(None)
            runtime.close()
            runtime = None
            evidence["first_runtime_closed"] = True

            reopened = Kernel.open_sqlite(path, {"work": _success}, isolation_mode="thread",
                                          managed_delivery=True)
            evidence["recovery_after_reopen"] = reopened.recover_completions(timeout_seconds=1)
            current = reopened.kernel.get(execution_id)
            self.assertEqual(current.state, "succeeded")
            self.assertEqual(current.result.to_dict(), evidence["candidate"])
            evidence["after_reopen"] = reopened.observe(execution_id, timeout=2)
            self.assertNotIn("settlement_obligations_error", evidence["after_reopen"])
            receipts = evidence["after_reopen"].get("settlement_obligations")
            self.assertIsNotNone(receipts, "settlement inspection unavailable")
            exact = [item for item in receipts if item.get("identity") == {
                "execution_id": execution_id, "attempt": current.attempt, "fence": current.fence}]
            self.assertEqual(len(exact), 1, "late committed result has no exact settlement receipt")
            self.assertEqual(exact[0]["lease"], evidence["lease"])
            self.assertEqual(exact[0]["result"], evidence["candidate"])
            self.assertEqual(exact[0]["state"], "recorded")
        finally:
            # Release the actual blocked owner even if any assertion fails.
            release.set()
            if driver is not None:
                driver.join(10)
                evidence["driver_exited"] = not driver.is_alive()
            for name, owner in (("first", runtime), ("reopened", reopened)):
                if owner is not None:
                    try:
                        owner.close()
                        evidence[name + "_runtime_closed"] = True
                    except BaseException:
                        evidence["errors"].append(traceback.format_exc())
            save()
            if driver is not None and driver.is_alive():
                raise RuntimeError("driver still owns the test resources; evidence: " + str(root))
            if evidence["errors"]:
                raise RuntimeError("owner or close failure; evidence: " + str(root) + "\n" + "\n".join(evidence["errors"]))


if __name__ == "__main__":
    unittest.main()
