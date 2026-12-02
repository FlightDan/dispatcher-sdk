"""A Runtime return cannot precede a sibling's already sampled clock write."""
import os
from pathlib import Path
from contextlib import closing
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class RuntimeCompletionInflightWriterOrderTests(unittest.TestCase):
    def test_handler_return_with_uncommitted_sibling_clock_writer(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite3'
            base = time.time()
            wall = [base]
            return_offset = 10 if os.name == 'nt' else 1
            writer_offset = 60 if os.name == 'nt' else 30
            entered, return_handler = threading.Event(), threading.Event()
            sampled, release_writer, capture_done = (threading.Event() for _ in range(3))
            writer_facts, writer_errors, runner_facts, captured = [], [], [], []

            def handler(payload, context):
                entered.set()
                if not return_handler.wait(10 if os.name == 'nt' else 3):
                    raise TimeoutError('test did not release handler')
                return {'actual': 'handler result'}

            handler.__execution_kernel_revision__ = 'inflight-writer-v1'
            runtime = Kernel.open_sqlite(path, {'work': handler}, now=lambda: wall[0],
                                         isolation_mode='thread')
            writer = SQLiteKernel(path, now=lambda: base + writer_offset)
            original_capture = runtime_module._capture_completion_time
            runner = writer_thread = None

            def committed_floor():
                # Runtime owns its Kernel connection; observe committed state
                # through a separate connection while the runner is active.
                with closing(sqlite3.connect(path.as_uri() + '?mode=ro',
                                             uri=True, timeout=2.0 if os.name == 'nt' else .1)) as reader:
                    return reader.execute(
                        'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0]

            def write_clock():
                try:
                    with writer._transaction(timeout_seconds=3 if os.name == 'nt' else 1) as (connection, timestamp):
                        writer_facts.append(('sampled', timestamp, connection.in_transaction))
                        sampled.set()
                        if not release_writer.wait(10 if os.name == 'nt' else 3):
                            raise TimeoutError('test did not release writer')
                    writer_facts.append(('committed', writer.current_time()))
                except BaseException as error:
                    writer_errors.append(error)
                    sampled.set()

            def capture(outcome, context):
                try:
                    original_capture(outcome, context)
                    captured.append(dict(outcome))
                finally:
                    capture_done.set()

            def run():
                try:
                    runner_facts.append(('returned', runtime.run_once(execution_id='original')))
                except BaseException as error:
                    runner_facts.append(('error', error))

            try:
                command = runtime.command('work', execution_id='original',
                    idempotency_key='original', correlation_id='original',
                    timeout_seconds=30 if os.name == 'nt' else 10, payload={})
                runtime.submit(command)
                runner = threading.Thread(target=run, daemon=True)
                writer_thread = threading.Thread(target=write_clock, daemon=True)
                with patch.object(runtime_module, '_capture_completion_time', capture):
                    runner.start()
                    self.assertTrue(entered.wait(10 if os.name == 'nt' else 3), 'real handler did not enter')
                    prior_floor = committed_floor()
                    self.assertLess(prior_floor, base + return_offset)
                    writer_thread.start()
                    self.assertTrue(sampled.wait(5 if os.name == 'nt' else 1), 'writer did not acquire its transaction')
                    self.assertEqual([('sampled', base + writer_offset, True)], writer_facts)
                    self.assertEqual([], writer_errors)
                    wall[0] = base + return_offset
                    before = time.monotonic()
                    return_handler.set()
                    self.assertTrue(capture_done.wait(3 if os.name == 'nt' else 1), 'completion capture exceeded control window')
                    self.assertLess(time.monotonic() - before, 3 if os.name == 'nt' else 1)
                    self.assertTrue(writer_thread.is_alive())
                    self.assertEqual(prior_floor, committed_floor())
                    self.assertEqual(1, len(captured))
                    self.assertEqual('ok', captured[0]['kind'])
                    self.assertEqual({'actual': 'handler result'}, captured[0]['value'])
                    self.assertIs(captured[0]['completion_time_known'], False, captured[0])
                    proof = captured[0]['completion_clock_proof']
                    self.assertEqual(base + return_offset, proof['sample']['wall_at'])
                    self.assertEqual(.1, proof['timeout_seconds'])
                    deadline = proof['budget_envelope']['constraints'][0]['deadline_at']
                    self.assertLess(base + return_offset, deadline)
                    self.assertLess(deadline, base + writer_offset)
                    release_writer.set()
                    writer_thread.join(5 if os.name == 'nt' else 2)
                    self.assertFalse(writer_thread.is_alive())
                    self.assertEqual([], writer_errors)
                    self.assertEqual(('committed', base + writer_offset), writer_facts[-1])
                    runner.join(5 if os.name == 'nt' else 3)
                    self.assertFalse(runner.is_alive())
                self.assertEqual(1, len(runner_facts))
                self.assertEqual('returned', runner_facts[0][0], runner_facts)
                snapshot = runtime.kernel.get('original')
                self.assertEqual('running', snapshot.state)
                self.assertIsNone(snapshot.result)
                flush_deadline = time.monotonic() + (5 if os.name == 'nt' else 2)
                while runtime._pending_settlements.entries(1) and time.monotonic() < flush_deadline:
                    runtime._persist_pending_settlements(flush_deadline)
                records = runtime._settlement_journal.inspect('original', timeout_seconds=2.0 if os.name == 'nt' else .5)
                self.assertEqual(1, len(records))
                self.assertEqual('pending', records[0]['state'])
                retained = records[0]['deferred']['outcome']
                self.assertIs(retained['completion_time_known'], False)
                self.assertEqual({'actual': 'handler result'}, retained['value'])
            finally:
                return_handler.set()
                release_writer.set()
                if writer_thread is not None and writer_thread.ident is not None:
                    writer_thread.join(5 if os.name == 'nt' else 3)
                if runner is not None and runner.ident is not None:
                    runner.join(5 if os.name == 'nt' else 3)
                writer.close()
                runtime.close()


if __name__ == '__main__':
    unittest.main()
