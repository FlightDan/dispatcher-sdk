"""Legacy public budget reads publish before another execution can complete."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import json
from dataclasses import replace

from dispatcher_sdk.execution_kernel.budget import sample_clock
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel.errors import StaleFenceError


class LegacyContextBudgetRegistrationTests(unittest.TestCase):
    def test_expired_read_is_published_but_wrong_fence_never_samples(self):
        with tempfile.TemporaryDirectory() as root:
            with SQLiteKernel(Path(root) / 'kernel.db') as kernel:
                command = ExecutionCommandV2('job', 'job', 'run', 'run', None, 'work', 1,
                                             RetryPolicy(), 60, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='job')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(60, origin_id='execution:job')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                stale = replace(lease, fence=lease.fence + 1)
                wrong = HandlerContext(command, stale, HandlerEffects(kernel, stale, lambda: True),
                                       budget_envelope=envelope)
                with patch.object(wrong, '_sample', side_effect=AssertionError('wrong fence sampled')):
                    with self.assertRaises(StaleFenceError):
                        _ = wrong.budget
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                with patch.object(context, '_sample', return_value=sample_clock(
                        wall_time=envelope.checkpoint.wall_at + 65)):
                    view = context.budget
                self.assertEqual(view.remaining_work_seconds, 0)
                self.assertEqual(kernel._connection.execute(
                    'SELECT token FROM kernel_budget_samples').fetchall(), [])
                self.assertGreaterEqual(kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock').fetchone()[0], envelope.checkpoint.wall_at + 65)
                context.close()
                wrong.close()

    def test_registration_precedes_sample_and_interrupted_ack_reuses_exact_fact(self):
        with tempfile.TemporaryDirectory() as root:
            with SQLiteKernel(Path(root) / 'kernel.db') as kernel:
                command = ExecutionCommandV2('job', 'job', 'run', 'run', None, 'work', 1,
                                             RetryPolicy(), 60, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='job')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(60, origin_id='execution:job')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                observations = []
                def sample():
                    markers = kernel._connection.execute(
                        "SELECT token FROM kernel_budget_samples WHERE execution_id='job'").fetchall()
                    self.assertEqual(len(markers), 1, 'sample happened before durable registration')
                    fact = sample_clock(wall_time=envelope.checkpoint.wall_at + 1)
                    observations.append(fact)
                    return fact
                with patch.object(context, '_sample', side_effect=sample):
                    with patch.object(kernel, '_finish_budget_sample', side_effect=KeyboardInterrupt('ACK interrupted')):
                        with self.assertRaises(KeyboardInterrupt):
                            _ = context.budget
                    pending = context._budget_capture._pending
                    self.assertIsNotNone(pending)
                    self.assertIsNotNone(pending[1])
                    view = context.budget
                self.assertEqual(len(observations), 2, 'fresh read must follow recovery of the original fact')
                self.assertIsNone(context._budget_capture._pending)
                self.assertGreaterEqual(view.observed_at, observations[0].wall_at)
                receipt = kernel._connection.execute(
                    'SELECT input_json FROM kernel_budget_sample_receipts WHERE token=?', (pending[0],)).fetchone()
                self.assertIsNotNone(receipt)
                self.assertEqual(json.loads(receipt[0]), pending[1].to_dict())
                self.assertEqual(kernel._connection.execute(
                    'SELECT token FROM kernel_budget_samples').fetchall(), [])
                context.close()


if __name__ == '__main__':
    unittest.main()
