from concurrent.futures import ThreadPoolExecutor
import multiprocessing
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import _process_runtime as process
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


@unittest.skipUnless(hasattr(os, 'fork'), 'requires POSIX fork')
class SupervisorKernelCleanupTests(unittest.TestCase):
    def test_owner_loss_interrupts_an_incomplete_worker_frame(self):
        worker, peer = multiprocessing.Pipe()
        sentinel, owner = multiprocessing.Pipe(duplex=False)
        received_prefix = threading.Event()

        with worker, peer, sentinel, owner, process._OwnerBoundWorkerChannel(worker, sentinel.fileno()) as reader:
            os.write(peer.fileno(), bytes(1))
            read_bytes = reader._read_while_owned

            def observe_read(fd, size):
                result = read_bytes(fd, size)
                received_prefix.set()
                return result

            with patch.object(reader, "_read_while_owned", observe_read), ThreadPoolExecutor(1) as executor:
                result = executor.submit(process._receive_packet, reader)
                try:
                    self.assertTrue(received_prefix.wait(2))
                finally:
                    owner.close()
                with self.assertRaises(process._RuntimeOwnerExited):
                    result.result(timeout=2)

    def test_expired_supervisor_drains_only_complete_worker_frames(self):
        worker, peer = multiprocessing.Pipe()
        with worker, peer, process._OwnerBoundWorkerChannel(worker, None) as reader:
            reader.ready_only = True
            process._send_packet(peer, {"kind": "worker_returned"})
            os.write(peer.fileno(), bytes(1))
            self.assertEqual(process._receive_packet(reader), {"kind": "worker_returned"})
            with self.assertRaises(process._IncompleteWorkerFrame):
                process._receive_packet(reader)

    def test_unresolved_real_sample_is_reported_and_remains_unknown(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / 'kernel.sqlite3')
            kernel = SQLiteKernel(path)
            command = ExecutionCommandV2('job', 'job', 'run', 'corr', None, 'work', 1,
                                         RetryPolicy(), 5, {})
            kernel.submit(command)
            lease = kernel.claim_and_start('owner', execution_id='job', lease_seconds=30)
            envelope = kernel.prepare_execution_budget(lease)
            kernel.close()
            ctx = multiprocessing.get_context('fork')
            original_close = SQLiteKernel.close
            phases = []

            def refuse_close(instance):
                # Commit a real unresolved sample on the supervisor's own
                # connection, immediately before the actual close attempt.
                owner = process._KernelBudgetCapture(instance, 'job')
                instance._begin_budget_sample('job', _owner=owner)
                return original_close(instance)

            def refuse_worker(db_path, handler, command, lease, now, channel, *args):
                process._send_packet(channel, {'kind': 'not_ready'})
                return 0

            with patch.object(process.multiprocessing, 'get_context', return_value=ctx), \
                 patch.object(process, '_worker_entry', refuse_worker), \
                 patch.object(SQLiteKernel, 'close', refuse_close):
                outcome = process.invoke_process_handler(db_path=path, handler=None,
                    command=command, lease=lease, now=None, start_timeout=5,
                    budget_envelope=envelope, service_spec={'guard_budget': True},
                    capture_budget=lambda envelope, **kwargs: envelope,
                    on_phase=lambda phase, details: phases.append((phase, details)))

            self.assertIn('budget_capture_error', outcome, (outcome, phases))
            errors = outcome['budget_capture_error']
            self.assertEqual(errors['supervisor_cleanup']['cause'], 'BudgetClockUnknownError')
            self.assertEqual(errors['supervisor_cleanup']['error'], 'budget_clock_cleanup_pending')
            self.assertIn('supervisor_cleanup_failed', [phase for phase, _ in phases])
            with SQLiteKernel(path) as reopened:
                self.assertEqual(reopened.get_execution_limits('job')['clock_status'], 'unknown')
                self.assertEqual(reopened._connection.execute(
                    'SELECT reason FROM kernel_budget_samples').fetchone()['reason'], 'sampling')
