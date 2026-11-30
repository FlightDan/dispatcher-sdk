"""A late thread handoff retains its original result until journal persistence."""
from concurrent.futures import Future
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class RuntimeLateHandoffReceiptOrderTests(unittest.TestCase):
    def test_pending_handoff_preserves_original_outcome_until_journal_write(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite3'
            base = time.time()
            wall = [base]
            entered, handler_go, sampled, writer_go = (threading.Event() for _ in range(4))
            capture_done, publication, publish_go = (threading.Event() for _ in range(3))
            journal_entered, journal_go, journal_done = (threading.Event() for _ in range(3))
            facts, errors, captured, handler_leases, recorded, monitor_outcomes = ([] for _ in range(6))
            worker_threads = []
            result_value = {'actual': 'handler result'}

            def handler(payload, context):
                handler_leases.append(context.lease)
                worker_threads.append(threading.current_thread())
                entered.set()
                if not handler_go.wait(3):
                    raise TimeoutError('handler barrier')
                return result_value

            handler.__execution_kernel_revision__ = 'inflight-writer-v1'
            runtime = Kernel.open_sqlite(path, {'work': handler}, now=lambda: wall[0],
                                         isolation_mode='thread')
            writer = SQLiteKernel(path, now=lambda: base + 30)
            original_capture = runtime_module._capture_completion_time
            original_set_result = Future.set_result
            original_record = runtime._settlement_journal.record
            original_invoke = runtime._invoke_thread

            def invoke(*args, **kwargs):
                result = original_invoke(*args, **kwargs)
                monitor_outcomes.append(dict(result))
                return result

            def capture(outcome, context):
                try:
                    original_capture(outcome, context)
                    captured.append(dict(outcome))
                finally:
                    capture_done.set()

            def set_result(future, result):
                if isinstance(result, dict) and result.get('value') == result_value:
                    publication.set()
                    if not publish_go.wait(3):
                        raise TimeoutError('publication barrier')
                return original_set_result(future, result)

            def record(lease, payload, *args, **kwargs):
                if isinstance(payload, dict) and payload.get('kind') == 'late_thread_fact':
                    recorded.append((lease, payload))
                    journal_entered.set()
                    if not journal_go.wait(3):
                        raise TimeoutError('journal barrier')
                    result = original_record(lease, payload, *args, **kwargs)
                    journal_done.set()
                    return result
                return original_record(lease, payload, *args, **kwargs)

            def write_clock():
                try:
                    with writer._transaction(timeout_seconds=1) as (connection, timestamp):
                        facts.append(('sampled', timestamp, connection.in_transaction))
                        sampled.set()
                        if not writer_go.wait(3):
                            raise TimeoutError('writer barrier')
                    facts.append(('committed', writer.current_time()))
                except BaseException as error:
                    errors.append(('writer', error))
                    sampled.set()

            def run():
                try:
                    facts.append(('returned', runtime.run_once(execution_id='original')))
                except BaseException as error:
                    errors.append(('runner', error))

            runner = threading.Thread(target=run, daemon=True)
            writer_thread = threading.Thread(target=write_clock, daemon=True)
            cleanup_errors = []

            def close_resources():
                for resource in (writer, runtime):
                    try:
                        resource.close()
                    except BaseException as error:
                        cleanup_errors.append(error)

            try:
                runtime.submit(runtime.command('work', execution_id='original',
                    idempotency_key='original', correlation_id='original',
                    timeout_seconds=10, payload={}))
                with patch.object(runtime_module, '_capture_completion_time', capture), \
                     patch.object(Future, 'set_result', set_result), \
                     patch.object(runtime._settlement_journal, 'record', record), \
                     patch.object(runtime, '_invoke_thread', invoke):
                    runner.start()
                    self.assertTrue(entered.wait(2), 'handler entry')
                    writer_thread.start()
                    self.assertTrue(sampled.wait(1), 'writer acquisition')
                    self.assertEqual([('sampled', base + 30, True)], facts)
                    self.assertEqual([], errors)
                    wall[0] = base + 1
                    handler_go.set()
                    self.assertTrue(capture_done.wait(1), 'capture')
                    self.assertTrue(publication.wait(1), 'publication')
                    self.assertEqual(1, len(captured))
                    self.assertEqual('ok', captured[0]['kind'])
                    self.assertEqual(result_value, captured[0]['value'])
                    self.assertIs(captured[0]['completion_time_known'], False)
                    proof = captured[0]['completion_clock_proof']
                    self.assertEqual(base + 1, proof['sample']['wall_at'])
                    self.assertEqual(.1, proof['timeout_seconds'])
                    deadline = proof['budget_envelope']['constraints'][0]['deadline_at']
                    self.assertLess(base + 1, deadline)
                    self.assertLess(deadline, base + 30)
                    self.assertTrue(writer_thread.is_alive())
                    writer_go.set()
                    writer_thread.join(2)
                    self.assertFalse(writer_thread.is_alive(), 'writer commit')
                    self.assertEqual([], errors)
                    self.assertIn(('committed', base + 30), facts)

                    runner.join(1)
                    self.assertFalse(runner.is_alive(), 'runner return without stop')
                    self.assertEqual([], errors)
                    returns = [value for kind, value, *rest in facts if kind == 'returned']
                    self.assertEqual(1, len(returns))
                    self.assertEqual('running', returns[0].state)
                    self.assertIsNone(returns[0].result)
                    self.assertEqual(1, len(monitor_outcomes))
                    self.assertEqual('authority_revoked', monitor_outcomes[0]['kind'])
                    self.assertEqual('completion_handoff_pending', monitor_outcomes[0]['reason'])
                    with runtime._late_thread_lock:
                        owners = list(runtime._late_thread_owners.values())
                    self.assertEqual(1, len(owners))
                    owner = owners[0]
                    admission = owner['admission']
                    self.assertTrue(owner['transferred'])
                    self.assertFalse(admission._released)
                    self.assertFalse(owner['completion'].done())
                    self.assertEqual([], runtime._settlement_journal.inspect('original', timeout_seconds=.5))

                    publish_go.set()
                    self.assertTrue(journal_entered.wait(2), 'journal entry')
                    entries = runtime._pending_settlements.entries()
                    self.assertEqual(1, len(entries))
                    entry = entries[0]
                    lease = handler_leases[0]
                    self.assertEqual(('original', 1, 1), (lease.execution_id, lease.attempt, lease.fence))
                    self.assertGreater(lease.expires_at, base + 1)
                    self.assertEqual(lease, entry.lease)
                    self.assertEqual(lease, recorded[0][0])
                    self.assertEqual(lease.expires_at, entry.lease.expires_at)
                    self.assertIs(admission._entry, entry)
                    self.assertFalse(admission._released)
                    payload = entry.payload
                    self.assertEqual('late_thread_fact', payload['kind'])
                    outcome = payload['outcome']
                    self.assertEqual(result_value, outcome['value'])
                    self.assertIs(outcome['completion_time_known'], False)
                    self.assertEqual(base + 1, outcome['completion_clock_proof']['sample']['wall_at'])

                    journal_go.set()
                    self.assertTrue(journal_done.wait(2), 'journal commit')
                    records = runtime._settlement_journal.inspect('original', timeout_seconds=.5)
                    self.assertEqual(1, len(records))
                    self.assertEqual('late_thread_fact', records[0]['deferred']['kind'])
                    persisted = records[0]['deferred']['outcome']
                    self.assertEqual(result_value, persisted['value'])
                    self.assertIs(persisted['completion_time_known'], False)
                    self.assertEqual(base + 1, persisted['completion_clock_proof']['sample']['wall_at'])
            finally:
                for event in (handler_go, writer_go, publish_go, journal_go):
                    event.set()
                for thread in (writer_thread, runner):
                    if thread.ident is not None:
                        thread.join(3)
                cleanup = threading.Thread(target=close_resources, daemon=True)
                cleanup.start()
                cleanup.join(3)
                self.assertFalse(writer_thread.is_alive(), 'writer thread did not exit')
                self.assertFalse(runner.is_alive(), 'runner thread did not exit')
                self.assertFalse(cleanup.is_alive(), 'resource cleanup did not finish')
                self.assertEqual([], cleanup_errors)
                for thread in worker_threads:
                    self.assertFalse(thread.is_alive(), 'handler worker did not exit')
