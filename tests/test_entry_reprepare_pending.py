"""Re-preparation must not acknowledge a checkpointed handler entry."""

from pathlib import Path
import tempfile
import time
import unittest

from dispatcher_sdk.execution_kernel import (
    CASConflictError, ExecutionCommandV2, RetryPolicy, SQLiteKernel, StaleFenceError,
)
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError


class EntryRepreparePendingTests(unittest.TestCase):
    def test_checkpointed_entry_stays_pending_until_explicit_confirmation(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / "kernel.sqlite3")
            try:
                command = ExecutionCommandV2("job", "job", "run", "run", None,
                                             "work", 1, RetryPolicy(), 30, {})
                kernel.submit(command)
                lease = kernel.claim_and_start("worker", execution_id="job")
                prepared = kernel._prepare_handler_entry(lease)
                entered = prepared.enter_handler(30, origin_id="execution:job")
                checkpointed = kernel._checkpoint_handler_entry(lease, entered)

                replay = kernel.prepare_execution_budget(lease)
                self.assertEqual(kernel.get_execution_limits("job")["entry_state"], "pending")
                self.assertEqual(replay.constraints, checkpointed.constraints)
                self.assertEqual(replay.started_at, checkpointed.started_at)

                kernel.confirm_handler_entry(lease, replay)
                self.assertEqual(kernel.get_execution_limits("job")["entry_state"], "confirmed")
                kernel.prepare_execution_budget(lease)
                self.assertEqual(kernel.get_execution_limits("job")["entry_state"], "confirmed")
            finally:
                kernel.close()

    def test_expired_and_new_attempt_cannot_confirm_checkpointed_entry(self):
        with tempfile.TemporaryDirectory() as directory:
            wall = [time.time()]
            kernel = SQLiteKernel(Path(directory) / "kernel.sqlite3", now=lambda: wall[0])
            try:
                command = ExecutionCommandV2(
                    "job", "job", "run", "run", None, "work", 1,
                    RetryPolicy(max_attempts=2, initial_backoff_seconds=0,
                                max_backoff_seconds=0, retry_timeouts=True), 30, {})
                kernel.submit(command)
                original = kernel.claim_and_start("worker", execution_id="job",
                                                  lease_seconds=1, start_safety_seconds=0)
                prepared = kernel._prepare_handler_entry(original)
                entered = prepared.enter_handler(30, origin_id="execution:job")
                checkpointed = kernel._checkpoint_handler_entry(original, entered)
                kernel.prepare_execution_budget(original)
                before = kernel.get_execution_limits("job")
                self.assertEqual(before["entry_state"], "pending")

                # claim_and_start extends the lease to cover the handler timeout.
                wall[0] = original.expires_at + 1
                for action in (lambda: kernel.prepare_execution_budget(original),
                               lambda: kernel.confirm_handler_entry(original, checkpointed)):
                    with self.assertRaises(StaleFenceError):
                        action()
                kernel.reap()
                newer = kernel.claim_and_start("replacement", execution_id="job",
                                                lease_seconds=10, start_safety_seconds=0)
                self.assertIsNotNone(newer)
                self.assertGreater(newer.attempt, original.attempt)
                self.assertGreater(newer.fence, original.fence)
                with self.assertRaisesRegex(BudgetClockUnknownError, "entry_confirmation_pending"):
                    kernel.prepare_execution_budget(newer)
                with self.assertRaises(CASConflictError):
                    kernel.confirm_handler_entry(newer, checkpointed)
                with self.assertRaisesRegex(BudgetClockUnknownError, "entry_confirmation_pending"):
                    kernel.record_execution_budget(newer, checkpointed)
                with self.assertRaises(StaleFenceError):
                    kernel.confirm_handler_entry(original, checkpointed)
                after = kernel.get_execution_limits("job")
                for field in ("entry_state", "entry_attempt", "entry_fence", "envelope"):
                    self.assertEqual(after[field], before[field])
            finally:
                kernel.close()
