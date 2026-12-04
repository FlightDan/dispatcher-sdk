"""Bounded batch delivery retains exact SQLite lifecycle receipts."""
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel, SQLiteKernel
from dispatcher_sdk.execution_kernel.settlement import SettlementConflictError, SettlementJournal
from dispatcher_sdk.execution_kernel import settlement as settlement_module
try:
    from tests.test_execution_kernel_v2_sqlite import make_command
    from tests import test_child_budget_admissions as managed_fixture
except ModuleNotFoundError:
    from test_execution_kernel_v2_sqlite import make_command
    import test_child_budget_admissions as managed_fixture


class LifecycleBatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'kernel'
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)
        self.kernel.submit(make_command('job'))
        self.journal = SettlementJournal(Path(self.tmp.name) / 'journal', source_id='test', kernel_path=self.path)
        self.store = self.kernel.kernel_store_identity()
        self.kernel.lifecycle_reserve('job', 0, 0, 'producer', slots=12)

    def append(self, count, size=0):
        for i in range(count):
            self.kernel.lifecycle_append('producer', f'e{i}', 'phase', {'i': i, 'data': 'x' * size})

    def events(self, **kwargs):
        return [{**e, 'store_id': e.get('receiver_store_id') or self.store}
                for e in self.kernel.lifecycle_peek_batch(**kwargs)]

    def test_real_commits_replay_and_finish(self):
        self.append(4)
        events = self.events()
        commits = []
        self.kernel._connection.set_trace_callback(lambda sql: commits.append(('kernel', sql)) if sql == 'COMMIT' else None)
        connect = sqlite3.connect
        owner_thread = threading.get_ident()
        journal_uri = Path(self.journal.path).as_uri()
        def traced(*args, **kwargs):
            connection = connect(*args, **kwargs)
            if threading.get_ident() == owner_thread and str(args[0]).partition('?')[0] == journal_uri:
                connection.set_trace_callback(lambda sql: commits.append(('other', sql)) if sql == 'COMMIT' else None)
            return connection
        journal_sqlite = SimpleNamespace(**{**vars(sqlite3), 'connect': traced})
        with patch.object(settlement_module, 'sqlite3', journal_sqlite):
            receipts = self.journal.lifecycle_note_batch(events, timeout_seconds=2)
            self.assertTrue(self.kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=2))
        self.assertEqual([kind for kind, _ in commits].count('other'), 1)
        self.assertEqual([kind for kind, _ in commits].count('kernel'), 1)
        self.assertEqual(self.journal.lifecycle_note_batch(events, timeout_seconds=2), receipts)
        self.assertTrue(self.kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=2))
        self.assertTrue(self.kernel.lifecycle_finish('producer'))
        self.assertEqual(len(self.journal.inspect_notes('job')['notes']), 4)

    def test_receiver_failure_and_ack_denial_roll_back_interior(self):
        self.append(3)
        events = self.events()
        bad = [dict(e) for e in events]
        bad[1]['payload'] = {'forged': True}
        with self.assertRaises(SettlementConflictError):
            self.journal.lifecycle_note_batch(bad, timeout_seconds=2)
        self.assertEqual(self.journal.inspect_notes('job')['notes'], [])
        self.journal.lifecycle_note_batch(events, timeout_seconds=2)
        original = self.kernel._authorize_lifecycle
        def authorize(db, execution, attempt, fence, operation, *args, **kwargs):
            if operation == 'ack' and args[1]['event_id'] == 'e1':
                raise PermissionError('denied interior ACK')
            return original(db, execution, attempt, fence, operation, *args, **kwargs)
        with patch.object(self.kernel, '_authorize_lifecycle', side_effect=authorize):
            with self.assertRaises(PermissionError):
                self.kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=2)
        self.assertTrue(all(not self.kernel.lifecycle_event_delivered(f'e{i}') for i in range(3)))
        self.assertTrue(self.kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=2))

    def test_count_and_bytes_and_expired_deadline(self):
        self.append(10, size=40)
        self.assertEqual(len(self.events()), 8)
        self.assertEqual(len(self.events(max_bytes=100)), 1)
        self.assertEqual(len(self.events(max_bytes=1)), 1)  # oversized head advances
        events = self.events()
        with patch('dispatcher_sdk.execution_kernel.settlement.time.monotonic', side_effect=[1, 2]):
            with self.assertRaises(Exception):
                self.journal.lifecycle_note_batch(events, timeout_seconds=.1)
        self.assertEqual(self.journal.inspect_notes('job')['notes'], [])

    def test_runtime_close_delivery_uses_batch(self):
        # A second real Runtime shares the store and owns the drain, not the producer.
        runtime = Kernel.open_sqlite(self.path, {'work': lambda payload, context: payload}, isolation_mode='thread')
        try:
            self.append(4)
            with patch.object(runtime._settlement_journal, 'lifecycle_note_batch', wraps=runtime._settlement_journal.lifecycle_note_batch) as batch:
                runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True, batch_delivery=True)
                self.assertEqual(batch.call_count, 1)
            self.assertTrue(all(self.kernel.lifecycle_event_delivered(f'e{i}') for i in range(4)))
            self.assertTrue(self.kernel.lifecycle_finish('producer'))
        finally:
            runtime.close()

    def test_managed_each_ack_precommit_is_checked_and_denial_rolls_back(self):
        fixture = managed_fixture.ChildBudgetAdmissionsTests(methodName='runTest')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel, lease = fixture.worker, fixture.lease
        journal = SettlementJournal(Path(self.tmp.name) / 'managed-journal', source_id='managed', kernel_path=kernel.db_path)
        calls = {}
        def verifier(credential, operation, identity, event):
            committed = False
            allowed = credential == 'worker'
            if operation == 'ack':
                event_id = event['event_id']
                calls[event_id] = calls.get(event_id, 0) + 1
                committed = journal.lifecycle_receipt_committed(
                    {key: identity[key] for key in ('execution_id', 'attempt', 'fence')},
                    event['phase'], event['payload'], store_id=event['store_id'],
                    outbox_sequence=event['sequence'])
                if event_id == 'managed-1' and calls[event_id] == 2:
                    allowed = False
            return {'allowed': allowed, 'expires_at': time.time() + 60, 'receiver_committed': committed}
        kernel._lifecycle_verifier = verifier
        kernel.lifecycle_reserve(lease.execution_id, lease.attempt, lease.fence, 'managed-p', slots=2)
        for i in range(2):
            kernel.lifecycle_append('managed-p', f'managed-{i}', 'phase', {'i': i})
        events = kernel.lifecycle_peek_batch(execution_id=lease.execution_id)
        journal.lifecycle_note_batch([{**e, 'store_id': e['receiver_store_id']} for e in events], timeout_seconds=2)
        with self.assertRaises(Exception):
            kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=2)
        self.assertEqual(calls, {'managed-0': 2, 'managed-1': 2})
        self.assertTrue(all(not kernel.lifecycle_event_delivered(f'managed-{i}') for i in range(2)))

    def test_managed_ack_wait_past_deadline_stops_before_next_verifier(self):
        fixture = managed_fixture.ChildBudgetAdmissionsTests(methodName='runTest')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel, lease = fixture.worker, fixture.lease
        entered, release = threading.Event(), threading.Event()
        calls = []
        def verifier(credential, operation, identity, event):
            if operation == 'ack':
                calls.append(event['event_id'])
                if event['event_id'] == 'm0':
                    entered.set()
                    release.wait(3)
            return {'allowed': True, 'expires_at': time.time() + 60, 'receiver_committed': True}
        kernel._lifecycle_verifier = verifier
        kernel.lifecycle_reserve(lease.execution_id, lease.attempt, lease.fence, 'm', slots=2)
        for i in range(2):
            kernel.lifecycle_append('m', f'm{i}', 'phase', {'i': i})
        events = kernel.lifecycle_peek_batch(execution_id=lease.execution_id)
        errors = []
        def run():
            try:
                kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=.15)
            except Exception as exc:
                errors.append(exc)
        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(entered.wait(2))
        time.sleep(.2)
        release.set()
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], TimeoutError)
        self.assertEqual(calls, ['m0'])
        self.assertTrue(all(not kernel.lifecycle_event_delivered(f'm{i}') for i in range(2)))
        calls.clear()
        self.assertTrue(kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=2))
        self.assertTrue(all(kernel.lifecycle_event_delivered(f'm{i}') for i in range(2)))

    def test_direct_receiver_bounds_before_writers_and_single_oversized(self):
        self.append(1, size=270000)
        head = self.events()[0]
        with patch.object(self.journal, '_kernel_lifecycle_guard', wraps=self.journal._kernel_lifecycle_guard) as guard:
            with self.assertRaises(ValueError):
                self.journal.lifecycle_note_batch([head, {**head, 'sequence': head['sequence'] + 1}], timeout_seconds=2)
            guard.assert_not_called()
        receipt = self.journal.lifecycle_note_batch([head], timeout_seconds=2)
        self.assertEqual(len(receipt), 1)
        with self.assertRaises(ValueError):
            self.journal.lifecycle_note_batch([{**head, 'payload': {'data': 'x' * 1048576}}], timeout_seconds=2)

    def test_managed_precommit_crossing_deadline_rolls_back_every_ack(self):
        fixture = managed_fixture.ChildBudgetAdmissionsTests(methodName='runTest')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel, lease = fixture.worker, fixture.lease
        entered, release = threading.Event(), threading.Event()
        calls = []
        def verifier(credential, operation, identity, event):
            if operation == 'ack':
                calls.append(event['event_id'])
                if event['event_id'] == 'm0' and calls.count('m0') == 2:
                    entered.set()
                    release.wait(3)
            return {'allowed': True, 'expires_at': time.time() + 60, 'receiver_committed': True}
        kernel._lifecycle_verifier = verifier
        kernel.lifecycle_reserve(lease.execution_id, lease.attempt, lease.fence, 'precommit', slots=2)
        for i in range(2):
            kernel.lifecycle_append('precommit', f'm{i}', 'phase', {'i': i})
        events = kernel.lifecycle_peek_batch(execution_id=lease.execution_id)
        errors = []
        def run():
            try:
                kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=.15)
            except Exception as exc:
                errors.append(exc)
        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(entered.wait(2))
        time.sleep(.2)
        release.set()
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], TimeoutError)
        self.assertEqual(calls, ['m0', 'm1', 'm0'])
        self.assertTrue(all(not kernel.lifecycle_event_delivered(f'm{i}') for i in range(2)))
        self.assertTrue(kernel.lifecycle_ack_batch([(e['sequence'], e['event_id']) for e in events], timeout_seconds=2))

    def test_runtime_replays_ambiguous_receiver_commit_and_drains_oversized_head(self):
        runtime = Kernel.open_sqlite(self.path, {'work': lambda payload, context: payload}, isolation_mode='thread')
        try:
            self.append(2)
            journal = runtime._settlement_journal
            original = journal.lifecycle_note_batch
            def ambiguous(events, **kwargs):
                original(events, **kwargs)
                raise OSError('reply lost after commit')
            with patch.object(journal, 'lifecycle_note_batch', side_effect=ambiguous):
                runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True, batch_delivery=True)
            self.assertTrue(all(not self.kernel.lifecycle_event_delivered(f'e{i}') for i in range(2)))
            self.assertEqual(len(journal.inspect_notes('job')['notes']), 2)
            runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True, batch_delivery=True)
            self.assertTrue(all(self.kernel.lifecycle_event_delivered(f'e{i}') for i in range(2)))
            self.assertEqual(len(journal.inspect_notes('job')['notes']), 2)
            self.kernel.lifecycle_append('producer', 'large', 'phase', {'data': 'x' * 270000})
            self.kernel.lifecycle_append('producer', 'next', 'phase', {'small': True})
            runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True, batch_delivery=True)
            self.assertTrue(self.kernel.lifecycle_event_delivered('large'))
            self.assertTrue(self.kernel.lifecycle_event_delivered('next'))
            self.assertTrue(self.kernel.lifecycle_finish('producer'))
        finally:
            runtime.close()

    def test_receiver_rejects_cycles_depth_and_node_limit_before_writers(self):
        self.append(1)
        event = self.events()[0]
        cycle = []
        cycle.append(cycle)
        deep = []
        for _ in range(66):
            deep = [deep]
        for payload in ({'x': cycle}, {'x': deep}):
            with self.subTest(kind=type(payload['x']).__name__), \
                 patch.object(self.journal, '_kernel_lifecycle_guard', wraps=self.journal._kernel_lifecycle_guard) as guard:
                with self.assertRaises(ValueError):
                    self.journal.lifecycle_note_batch([{**event, 'payload': payload}], timeout_seconds=2)
                guard.assert_not_called()
        event2 = {**event, 'sequence': event['sequence'] + 1, 'payload': {}}
        with patch.object(self.journal, '_kernel_lifecycle_guard', wraps=self.journal._kernel_lifecycle_guard) as guard:
            with self.assertRaises(ValueError):
                self.journal.lifecycle_note_batch([{**event, 'payload': {'x': [0] * 262145}}, event2], timeout_seconds=5)
            guard.assert_not_called()

    def test_lost_ack_reply_retains_local_fact_until_exact_reconciliation(self):
        runtime = Kernel.open_sqlite(self.path, {'work': lambda payload, context: payload}, isolation_mode='thread')
        try:
            self.kernel.lifecycle_append('producer', 'owned-event', 'phase', {'v': 1})
            identity = {'execution_id': 'job', 'attempt': 0, 'fence': 0}
            with runtime._diagnostic_pending_lock:
                runtime._diagnostic_pending['owned-event'] = (identity, 'phase', {'v': 1})
                runtime._lifecycle_note_tokens['owned-event'] = 'producer'
                runtime._lifecycle_token_generations['producer'] = ('job', 0, 0)
                runtime._lifecycle_enqueued.add('owned-event')
            original = runtime.kernel.lifecycle_ack_batch
            def lost_reply(events, **kwargs):
                original(events, **kwargs)
                raise OSError('ACK reply lost after commit')
            with patch.object(runtime.kernel, 'lifecycle_ack_batch', side_effect=lost_reply), \
                 patch.object(runtime.kernel, 'lifecycle_event_delivered', side_effect=OSError('status unavailable')):
                runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True, batch_delivery=True)
            self.assertTrue(self.kernel.lifecycle_event_delivered('owned-event'))
            self.assertIn('owned-event', runtime._diagnostic_pending)
            self.assertEqual(len(runtime._settlement_journal.inspect_notes('job')['notes']), 1)
            runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True, batch_delivery=True)
            self.assertNotIn('owned-event', runtime._diagnostic_pending)
            self.assertEqual(len(runtime._settlement_journal.inspect_notes('job')['notes']), 1)
            self.assertTrue(self.kernel.lifecycle_finish('producer'))
        finally:
            runtime.close()

    def test_runtime_single_and_oversized_deadline_and_clock_only_cleanup(self):
        runtime = Kernel.open_sqlite(self.path, {'work': lambda payload, context: payload}, isolation_mode='thread')
        try:
            for index, size in enumerate((1, 270000)):
                with self.subTest(size=size):
                    event_id = f'deadline-{index}'
                    self.kernel.lifecycle_append('producer', event_id, 'phase', {'data': 'x' * size})
                    entered, release = threading.Event(), threading.Event()
                    calls, sql = [], []
                    floor = runtime.kernel.current_time() + 100
                    expiry = [floor + 100]
                    def verifier(credential, operation, identity, event):
                        if operation == 'ack':
                            calls.append(event['event_id'])
                            entered.set()
                            release.wait(3)
                        return {'allowed': True, 'expires_at': expiry[0], 'receiver_committed': True}
                    runtime.kernel._lifecycle_verifier = verifier
                    runtime.kernel._connection.set_trace_callback(sql.append)
                    with patch.object(runtime.kernel, '_wall_time', return_value=floor):
                        thread = threading.Thread(target=lambda: runtime._retry_diagnostic_notes(
                            time.monotonic() + .3, wait_for_writer=True, batch_delivery=True))
                        thread.start()
                        self.assertTrue(entered.wait(2))
                        time.sleep(.35)
                        release.set()
                        thread.join(3)
                        self.assertFalse(thread.is_alive())
                    self.assertEqual(calls, [event_id])
                    self.assertFalse(self.kernel.lifecycle_event_delivered(event_id))
                    self.assertEqual(len(runtime._settlement_journal.inspect_notes('job')['notes']), index + 1)
                    # The admitted transaction may commit its clock watermark
                    # after rolling back the ACK; no ACK survives that cleanup.
                    rollback = next(i for i, statement in enumerate(sql) if statement.startswith('ROLLBACK TO kernel_operation'))
                    self.assertTrue(any('UPDATE kernel_clock SET watermark=MAX' in s for s in sql[rollback:]))
                    self.assertTrue(any(s == 'COMMIT' for s in sql[rollback:]))
                    self.assertFalse(any('UPDATE kernel_lifecycle_outbox SET delivered=1' in s for s in sql[rollback:]))
                    expiry[0] = floor - 1
                    with patch.object(runtime.kernel, '_wall_time', return_value=floor - 50):
                        with self.assertRaises(Exception):
                            runtime.kernel.lifecycle_peek(execution_id='job')
                    runtime.kernel._lifecycle_verifier = None
                    runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True, batch_delivery=True)
                    self.assertTrue(self.kernel.lifecycle_event_delivered(event_id))
                    runtime.kernel._connection.set_trace_callback(None)
            self.assertTrue(self.kernel.lifecycle_finish('producer'))
        finally:
            runtime.kernel._lifecycle_verifier = None
            runtime.close()


if __name__ == '__main__':
    unittest.main()
