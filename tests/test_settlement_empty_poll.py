"""Empty recovery polls validate storage without competing for its writer."""
from contextlib import closing, contextmanager
import sqlite3
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.settlement import SettlementBindingError, SettlementBusyError
from tests import test_settlement_recovery_cursor as cursor


class EmptyPollTests(unittest.TestCase):
    setUp = cursor.SettlementRecoveryCursorTests.setUp
    open = cursor.SettlementRecoveryCursorTests.open
    seed = cursor.SettlementRecoveryCursorTests.seed

    def test_empty_poll_does_not_wait_for_actual_writer(self):
        journal = self.open()
        with closing(sqlite3.connect(self.path)) as writer:
            writer.execute('BEGIN IMMEDIATE')
            self.assertIsNone(journal.next_pending_round_robin(timeout_seconds=.1))
            writer.rollback()
        # Nonempty polling still requires the durable cursor's writer admission.
        self.seed(journal, 1)
        with closing(sqlite3.connect(self.path)) as writer:
            writer.execute('BEGIN IMMEDIATE')
            with self.assertRaises(SettlementBusyError):
                journal.next_pending_round_robin(timeout_seconds=.02)
            writer.rollback()
        self.assertEqual('execution-0', journal.next_pending_round_robin(timeout_seconds=5)['identity']['execution_id'])

    def test_settled_between_precheck_and_writer_is_not_returned(self):
        journal = self.open()
        self.seed(journal, 1)
        selected = journal.next_pending_round_robin(timeout_seconds=5)
        connection = journal._connection
        # Use a peer so settling itself does not recurse into the wrapper.
        peer = self.open()
        @contextmanager
        def peer_settles(*args, **kwargs):
            if kwargs.get('write'):
                peer.settle(selected, 'recorded', selected['evidence'], timeout_seconds=5)
            with connection(*args, **kwargs) as db:
                yield db
        with patch.object(journal, '_connection', peer_settles):
            self.assertIsNone(journal.next_pending_round_robin(timeout_seconds=5))
        self.assertEqual('recorded', journal.inspect('execution-0', timeout_seconds=5)[0]['state'])

    def test_original_deadline_includes_precheck(self):
        journal = self.open()
        self.seed(journal, 1)
        connection = journal._connection
        @contextmanager
        def delayed_read(*args, **kwargs):
            with connection(*args, **kwargs) as db:
                yield db
            if not kwargs.get('write'):
                time.sleep(.06)
        with patch.object(journal, '_connection', delayed_read):
            with self.assertRaises(SettlementBusyError):
                journal.next_pending_round_robin(timeout_seconds=.05)

    def test_readonly_inspector_still_rejects_empty_poll(self):
        journal = self.open()
        with patch.object(journal, '_readonly', True):
            with self.assertRaisesRegex(SettlementBindingError, 'read-only'):
                journal.next_pending_round_robin(timeout_seconds=5)

    def test_empty_poll_keeps_write_profile_checks_without_write_transaction(self):
        journal = self.open()
        statements = []
        connect = sqlite3.connect
        def traced(*args, **kwargs):
            db = connect(*args, **kwargs)
            db.set_trace_callback(statements.append)
            return db
        with patch('dispatcher_sdk.execution_kernel.settlement.sqlite3.connect', traced):
            self.assertIsNone(journal.next_pending_round_robin(timeout_seconds=5))
        normalized = [sql.upper() for sql in statements]
        self.assertIn('PRAGMA JOURNAL_MODE', normalized)
        self.assertIn('PRAGMA SYNCHRONOUS=FULL', normalized)
        self.assertIn('PRAGMA SYNCHRONOUS', normalized)
        self.assertIn('BEGIN', normalized)
        self.assertNotIn('BEGIN IMMEDIATE', normalized)

    def test_insert_between_phases_remains_in_round_robin(self):
        journal = self.open()
        self.seed(journal, 1)
        peer = self.open()
        connection = journal._connection
        @contextmanager
        def peer_inserts(*args, **kwargs):
            if kwargs.get('write'):
                self.seed(peer, 2)
            with connection(*args, **kwargs) as db:
                yield db
        with patch.object(journal, '_connection', peer_inserts):
            first = journal.next_pending_round_robin(timeout_seconds=1)
        second = journal.next_pending_round_robin(timeout_seconds=1)
        self.assertEqual({'execution-0', 'execution-1'},
                         {first['identity']['execution_id'], second['identity']['execution_id']})
