"""An uncommitted Kernel clock writer must fence the original return sample."""
from pathlib import Path
import tempfile
import sqlite3
import threading
import time
import unittest

from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel.completion_clock import _capture_completion_observation
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class CompletionInflightWriterOrderTests(unittest.TestCase):
    def test_writer_sampled_before_return_but_committed_after_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite3'
            base = time.time()
            wall = [base]
            kernel = SQLiteKernel(path, now=lambda: wall[0])
            writer = SQLiteKernel(path, now=lambda: base + 30)
            context = None
            sampled, release = threading.Event(), threading.Event()
            writer_evidence, writer_errors = [], []
            thread = None
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                constraints = context.budget_envelope.constraints
                self.assertEqual(1, len(constraints))
                self.assertLess(base + 1, constraints[0].work_deadline_at)
                self.assertLess(constraints[0].work_deadline_at, base + 30)
                prior_floor = kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0]
                self.assertLess(prior_floor, base + 1)

                def write_clock():
                    try:
                        # Real Kernel transaction takes BEGIN IMMEDIATE, samples and
                        # writes the global watermark before exposing its body.
                        with writer._transaction(timeout_seconds=1) as (connection, timestamp):
                            writer_evidence.append(('sampled', timestamp, connection.in_transaction))
                            sampled.set()
                            if not release.wait(3):
                                raise TimeoutError('test did not release writer')
                        writer_evidence.append(('committed', writer.current_time()))
                    except BaseException as error:
                        writer_errors.append(error)
                        sampled.set()

                thread = threading.Thread(target=write_clock, daemon=True)
                thread.start()
                self.assertTrue(sampled.wait(1), 'writer did not reach the held transaction')
                self.assertEqual([], writer_errors)
                self.assertEqual([('sampled', base + 30, True)], writer_evidence)
                self.assertTrue(thread.is_alive())
                wall[0] = base + 1
                before = time.monotonic()
                observation = None
                unknown = None
                try:
                    observation = _capture_completion_observation(context, timeout_seconds=.1)
                except (BudgetClockUnknownError, TimeoutError, sqlite3.OperationalError) as error:
                    unknown = error
                elapsed = time.monotonic() - before
                self.assertTrue(thread.is_alive(), 'writer must remain uncommitted through capture')
                self.assertEqual([], writer_errors)
                self.assertEqual(prior_floor, kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0])
                self.assertEqual(constraints, context.budget_envelope.constraints)
                self.assertLess(elapsed, 1, 'capture must obey its bounded control window')
                release.set()
                thread.join(2)
                self.assertFalse(thread.is_alive())
                self.assertEqual([], writer_errors)
                self.assertEqual(('committed', base + 30), writer_evidence[-1])
                if observation is not None:
                    self.assertEqual(base + 1, observation.sample.wall_at)
                    self.assertLess(observation.completed_at, base + 30)
                    self.assertEqual(constraints, observation.envelope.constraints)
                if unknown is not None:
                    proof = unknown._completion_clock_proof
                    self.assertEqual(base + 1, proof['sample']['wall_at'])
                    self.assertEqual(.1, proof['timeout_seconds'])
                self.assertIsNotNone(unknown,
                    f'pre-return writer sample committed later; observation={observation!r}, '
                    f'prior_floor={prior_floor!r}, sample_wall={wall[0]!r}, '
                    f'writer={writer_evidence!r}, capture_seconds={elapsed!r}')
            finally:
                release.set()
                if thread is not None:
                    thread.join(3)
                if context is not None:
                    context.close()
                writer.close()
                kernel.close()


if __name__ == '__main__':
    unittest.main()
