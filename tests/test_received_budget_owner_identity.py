"""A recovered sample must match the live owner before it is acknowledged."""

from dataclasses import replace
from pathlib import Path
import tempfile
import unittest

from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import CASConflictError
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class ReceivedBudgetOwnerIdentityTests(unittest.TestCase):
    def test_conflicting_received_fact_does_not_acknowledge_live_owner(self):
        with tempfile.TemporaryDirectory(prefix="sdk-budget-owner-identity-") as root:
            kernel = SQLiteKernel(Path(root) / "kernel.sqlite3")
            command = ExecutionCommandV2("job", "job", "run", "run", None, "work", 1,
                                         RetryPolicy(), 30, {})
            kernel.submit(command)
            lease = kernel.claim_and_start("owner", execution_id="job")
            envelope = kernel.prepare_execution_budget(lease).enter_handler(
                30, origin_id="execution:job")
            envelope = kernel.confirm_handler_entry(lease, envelope)
            owner = _KernelBudgetCapture(kernel, "job")
            token = kernel._begin_budget_sample("job", timeout_seconds=1, _owner=owner)
            owner._captured(token, envelope)
            other = replace(envelope, checkpoint=replace(
                envelope.checkpoint, wall_at=envelope.checkpoint.wall_at + 1))
            try:
                with self.assertRaises(CASConflictError):
                    kernel._finish_received_budget_sample(token, "job", other, timeout_seconds=1)
                self.assertEqual(owner._pending, (token, envelope))
                self.assertIs(kernel._budget_sample_owners[token], owner)
                with kernel._control_lock(1):
                    marker = kernel._connection.execute(
                        "SELECT token FROM kernel_budget_samples WHERE token=?", (token,)).fetchone()
                self.assertIsNotNone(marker)
                # A deserialized copy of the exact fact can complete, too.
                exact = type(envelope).from_dict(envelope.to_dict())
                kernel._finish_received_budget_sample(token, "job", exact, timeout_seconds=1)
                self.assertIsNone(owner._pending)
            finally:
                if owner._pending is not None:
                    owner.finish_pending(envelope, timeout_seconds=1)
                kernel.close()


if __name__ == "__main__":
    unittest.main()
