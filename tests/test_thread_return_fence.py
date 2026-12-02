"""Live thread returns retain the original deadline and cancellation fence."""
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.budget import sample_clock


class ThreadReturnFenceTests(unittest.TestCase):
    def exercise(self, *, cancel):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite3'
            entered = threading.Event()
            return_handler = threading.Event()
            capture_entered = threading.Event()
            capture_finished = threading.Event()
            release_callback = threading.Event()
            captures, runs = [], []

            def handler(payload, context):
                entered.set()
                if not return_handler.wait(10 if os.name == 'nt' else 4):
                    raise TimeoutError('handler release was not signaled')
                return {'result': 'original'}

            handler.__execution_kernel_revision__ = 'thread-return-fence-v1'
            runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread')
            original_capture = runtime_module._capture_completion_time
            writer = None
            runner = None

            def observe_capture(outcome, context, **kwargs):
                captures.append({'arguments': dict(kwargs), 'started': time.monotonic(),
                                 'identity': (context.lease.execution_id, context.lease.attempt,
                                              context.lease.fence)})
                capture_entered.set()
                original_capture(outcome, context, **kwargs)
                captures[-1]['outcome'] = dict(outcome)
                envelope = context.budget_envelope
                elapsed = sample_clock(wall_time=envelope.checkpoint.wall_at)
                captures[-1]['remaining_work'] = envelope.view(sample=elapsed).remaining_work_seconds
                captures[-1]['finished'] = time.monotonic()
                capture_finished.set()
                if cancel and not release_callback.wait(12 if os.name == 'nt' else 5):
                    raise TimeoutError('cancellation did not release return callback')

            def run():
                try:
                    runs.append(('returned', runtime.run_once(execution_id='original')))
                except BaseException as error:
                    runs.append(('error', error))

            try:
                command = runtime.command('work', execution_id='original',
                    idempotency_key='original', correlation_id='original',
                    timeout_seconds=6.0 if os.name == 'nt' else 2.5, payload={})
                runtime.submit(command)
                runner = threading.Thread(target=run, daemon=True)
                with patch.object(runtime_module, '_capture_completion_time', observe_capture):
                    runner.start()
                    self.assertTrue(entered.wait(5.5 if os.name == 'nt' else 3), 'handler did not enter')
                    initial = runtime.kernel.get('original')
                    self.assertEqual('running', initial.state)
                    generation = (initial.execution_id, initial.attempt, initial.fence)
                    writer = sqlite3.connect(path, timeout=1)
                    writer.execute('BEGIN IMMEDIATE')
                    return_handler.set()
                    self.assertTrue(capture_entered.wait(5 if os.name == 'nt' else 1), 'return capture did not begin')
                    self.assertTrue(captures[0]['arguments'].get('serialized'))
                    deadline = captures[0]['arguments']['work_deadline']
                    self.assertIsNotNone(deadline)
                    self.assertEqual(generation, captures[0]['identity'])
                    self.assertTrue(capture_finished.wait(10 if os.name == 'nt' else 4), 'capture exceeded original work window')
                    self.assertFalse(captures[0]['outcome']['completion_time_known'], captures)
                    # Return capture also enforces the original envelope when
                    # elapsed-clock evidence tightens the local entry projection.
                    if captures[0]['finished'] < deadline:
                        self.assertEqual(captures[0]['remaining_work'], 0, captures)
                    self.assertTrue(writer.in_transaction)
                    writer.rollback()
                    if cancel:
                        cancelled = runtime.cancel('original', expected_revision=initial.revision,
                                                   reason='cancel during return', timeout_seconds=10 if os.name == 'nt' else 3)
                        self.assertEqual('cancelled', cancelled.state)
                        self.assertEqual(generation, (cancelled.execution_id, cancelled.attempt, cancelled.fence))
                        release_callback.set()
                    runner.join(10 if os.name == 'nt' else 5)
                    self.assertFalse(runner.is_alive(), 'runtime did not return')
                self.assertEqual('returned', runs[0][0], runs)
                snapshot = runtime.kernel.get('original')
                self.assertNotEqual('succeeded', snapshot.state, snapshot.to_dict())
                if cancel:
                    self.assertEqual('cancelled', snapshot.state)
                    self.assertEqual(generation, (snapshot.execution_id, snapshot.attempt, snapshot.fence))
                    self.assertEqual('cancelled', snapshot.result.status)
            finally:
                return_handler.set()
                release_callback.set()
                if writer is not None:
                    if writer.in_transaction:
                        writer.rollback()
                    writer.close()
                if runner is not None and runner.ident is not None:
                    runner.join(10 if os.name == 'nt' else 5)
                runtime.close()

    def test_return_writer_outlives_original_work_window(self):
        self.exercise(cancel=False)

    def test_cancellation_fences_returned_generation(self):
        self.exercise(cancel=True)


if __name__ == '__main__':
    unittest.main()
