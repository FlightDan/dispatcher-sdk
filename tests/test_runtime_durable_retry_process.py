"""Real POSIX supervisor retry; registry revision validation is mocked.

The two revision functions are replaced throughout Runtime's lifetime, so this
exercise deliberately does not execute registry fingerprinting or validate it.
"""
import contextlib
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import HandlerExecutionError, Kernel, RetryPolicy
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal


def retry_process_handler(payload, context):
    identity = {"execution_id": context.lease.execution_id,
                "attempt": context.lease.attempt, "fence": context.lease.fence,
                "pid": os.getpid()}
    if context.lease.attempt == 1:
        raise HandlerExecutionError("temporary", "retry", retryable=True, details=identity)
    return identity


def report_unclaimed_retry(runtime, path):
    """Capture best-effort, read-only facts after an unexpected empty claim."""
    evidence = {"observed_wall_time": time.time(), "execution_id": "retry-process"}
    try:
        evidence["claim_exclusions"] = runtime._diagnostic_claim_exclusions("retry-process")
        with runtime._diagnostic_pending_lock:
            evidence["diagnostic_pending"] = list(runtime._diagnostic_pending.values())
            evidence["diagnostic_failed_executions"] = sorted(runtime._diagnostic_failed_executions)
            evidence["diagnostic_unknown_handoffs"] = sorted(runtime._diagnostic_unknown_handoffs)
            evidence["diagnostic_pending_overflow"] = runtime._diagnostic_pending_overflow
        settlements = runtime._pending_settlements
        with settlements._lock:
            evidence["settlement_admission"] = {
                "in_use": settlements._in_use, "capacity": settlements._capacity,
                "identities": list(settlements._entries),
            }
    except Exception as exc:
        evidence["runtime_inspection_error"] = repr(exc)
    try:
        with contextlib.closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.1)) as connection, connection:
            connection.row_factory = sqlite3.Row
            queries = {
                "execution": ("SELECT execution_id,state,attempt,fence,revision,registry_revision,"
                              "next_attempt_at,redelivery_count,updated_at FROM kernel_executions "
                              "WHERE execution_id=?",),
                "supervisor_obligations": ("SELECT * FROM kernel_supervisor_obligations "
                                           "WHERE execution_id=? ORDER BY attempt,fence",),
                "lifecycle_producers": ("SELECT * FROM kernel_lifecycle_producers "
                                        "WHERE execution_id=? ORDER BY attempt,fence",),
                "lifecycle_outbox": ("SELECT p.execution_id,p.attempt,p.fence,o.* "
                                     "FROM kernel_lifecycle_outbox o JOIN kernel_lifecycle_producers p "
                                     "ON p.token=o.token WHERE p.execution_id=? ORDER BY o.sequence",),
                "lifecycle_capacity": ("SELECT (SELECT COALESCE(SUM(slots),0) "
                                       "FROM kernel_lifecycle_producers WHERE state='open') AS open_slots, "
                                       "(SELECT COUNT(*) FROM kernel_lifecycle_outbox o "
                                       "JOIN kernel_lifecycle_producers p ON p.token=o.token "
                                       "WHERE p.state='closed' AND o.delivered=0) AS pending_closed "
                                       "WHERE ? IS NOT NULL",),
            }
            for name, (query,) in queries.items():
                evidence[name] = [dict(row) for row in connection.execute(query, ("retry-process",))]
    except Exception as exc:
        evidence["database_inspection_error"] = repr(exc)
    print(f"Unexpected empty retry claim; post-return evidence: {evidence!r}", file=sys.stderr, flush=True)


@unittest.skipUnless(os.name == "posix", "requires the POSIX process supervisor")
class RuntimeDurableRetryProcessTests(unittest.TestCase):
    def test_retry_records_exact_cleanup_and_resolves_both_generations(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(runtime_module, "registry_revision", return_value="fixture-registry"), \
             patch.object(runtime_module, "handler_revision", return_value="fixture-handler"):
            path = Path(root) / "kernel.sqlite3"
            runtime = Kernel.open_sqlite(path, {"retry": retry_process_handler}, isolation_mode="process")
            try:
                policy = RetryPolicy(max_attempts=2, initial_backoff_seconds=0,
                                     backoff_multiplier=1, max_backoff_seconds=0)
                runtime.submit(runtime.command("retry", execution_id="retry-process",
                    idempotency_key="retry-process", correlation_id="retry-process",
                    timeout_seconds=30, payload={}, retry_policy=policy))
                first = runtime.run_once(execution_id="retry-process")
                self.assertEqual(first.state, "queued")
                second = runtime.run_once(execution_id="retry-process")
                retry_deadline = float("inf")
                def remaining_retry_budget():
                    nonlocal retry_deadline
                    observed = time.monotonic()
                    limits = runtime.kernel.get_execution_limits("retry-process")
                    if limits is None or limits["clock_status"] != "trusted":
                        report_unclaimed_retry(runtime, path)
                        self.fail(f"Persisted retry clock is not trusted: {limits!r}")
                    view = BudgetEnvelope.from_dict(limits["envelope"]).view(sample=sample_clock())
                    if view.clock_status != "trusted" or view.remaining_work_seconds is None:
                        report_unclaimed_retry(runtime, path)
                        self.fail(f"Retry work budget is not trusted: {view!r}")
                    retry_deadline = min(retry_deadline, observed + view.remaining_work_seconds)
                    remaining = retry_deadline - time.monotonic()
                    if remaining <= 0:
                        report_unclaimed_retry(runtime, path)
                        self.fail(f"Retry remained unclaimed within its original work budget: {view!r}")
                    return remaining
                while second is None:
                    remaining = remaining_retry_budget()
                    time.sleep(min(0.01, remaining))
                    # Re-read the persisted clock and never extend the first
                    # monotonic deadline before issuing another claim.
                    remaining_retry_budget()
                    second = runtime.run_once(execution_id="retry-process")
                self.assertEqual(second.state, "succeeded")
                actual = second.result.value
                self.assertEqual(actual["execution_id"], "retry-process")
                self.assertEqual(actual["attempt"], 2)
                self.assertNotEqual(actual["pid"], os.getpid())
                obligations = runtime.kernel.inspect_supervisor_obligations("retry-process")["obligations"]
                self.assertEqual([item["attempt"] for item in obligations], [1, 2])
                self.assertTrue(all(item["state"] == "resolved" for item in obligations))
                self.assertEqual(obligations[1]["fence"], actual["fence"])
                self.assertNotEqual(obligations[0]["fence"], obligations[1]["fence"])
                for item, status in zip(obligations, ("failed", "succeeded")):
                    self.assertEqual(item["resolution"]["source"], "sdk_confirmed_supervisor_cleanup")
                    self.assertEqual(item["resolution"]["status"], status)
                notes = runtime._settlement_journal.scan_supervisor_cleanup(timeout_seconds=1)["registrations"]
                for obligation in obligations:
                    entry = next(item for item in notes if item["identity"] == {
                        "execution_id": "retry-process", "attempt": obligation["attempt"],
                        "fence": obligation["fence"]})
                    self.assertEqual(entry["cleanup"], "confirmed")
                    self.assertEqual(entry["worker_tree_cleanup"], "confirmed")
                    self.assertEqual(entry["handler_entry"], "observed")
                    self.assertEqual(entry["outcome"], "durable")
                events = runtime.kernel.events("retry-process")
                retry = next(event for event in events if event["event_type"] == "retry_scheduled")
                self.assertEqual(retry["data"]["result"]["result_id"], obligations[0]["resolution"]["result_id"])
                first_identity = retry["data"]["result"]["error"]["details"]
                self.assertEqual(first_identity["execution_id"], "retry-process")
                self.assertEqual(first_identity["attempt"], 1)
                self.assertEqual(first_identity["fence"], obligations[0]["fence"])
                self.assertNotEqual(first_identity["pid"], os.getpid())
                self.assertNotEqual(first_identity["pid"], actual["pid"])
                journal_path = runtime._settlement_journal.path
                source_id = runtime._settlement_journal.source_id
            finally:
                runtime.close()
            with SQLiteKernel(path) as reopened:
                self.assertEqual(reopened.get("retry-process").state, "succeeded")
                self.assertEqual(reopened.inspect_supervisor_obligations("retry-process")["obligations"], obligations)
            journal = SettlementJournal.open_readonly(journal_path, source_id=source_id, kernel_path=path,
                                                      timeout_seconds=1)
            persisted = journal.scan_supervisor_cleanup(timeout_seconds=1)["registrations"]
            self.assertEqual(persisted, notes)
