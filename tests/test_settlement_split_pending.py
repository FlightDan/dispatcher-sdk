import contextlib
from dataclasses import replace
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint, DeadlineConstraint
from dispatcher_sdk.execution_kernel.contracts import ExecutionError
from dispatcher_sdk.execution_kernel.settlement import SettlementBindingError, SettlementConflictError, SettlementJournal
from tests.test_settlement_journal import lease, result


class SplitPendingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.kernel, self.source, self.destination = root / 'kernel', root / 'v4', root / 'v5'
        self.kernel.touch()
        self.old = SettlementJournal(self.source, source_id='store', kernel_path=self.kernel)
        self.fact = result('事实')
        self.decision = replace(self.fact, result_id='timeout', status='timed_out', value=None,
                                error=ExecutionError('handler_timeout', 'expired', False, {}))
        self.budget = BudgetEnvelope((DeadlineConstraint('execution:x', 'execution', 200),),
                                     ClockCheckpoint(120, 20, 'clock'))

    def upgrade(self):
        return SettlementJournal.upgrade_v4_copy(self.source, self.destination, source_id='store',
            kernel_path=self.kernel, operation_id='copy', credential=None, verify_host=lambda *_: True)

    def test_mixed_rows_exact_contents_and_legacy_evidence(self):
        legacy = self.old.record(lease(), self.fact, evidence={'decision': self.decision.to_dict()})
        journal = self.upgrade()
        split_lease = lease(attempt=2, fence=2)
        fact = replace(self.fact, attempt=2, fence=2)
        decision = replace(self.decision, attempt=2, fence=2)
        split = journal.record_split(split_lease, fact, decision, self.budget)
        first = journal.next_split_pending()
        self.assertEqual((first['kind'], first['receipt']), ('legacy', legacy))
        self.assertNotIn('split', first['receipt'])
        second = journal.next_split_pending(after_rowid=first['cursor'])
        self.assertEqual((second['kind'], second['receipt']), ('split_v1', split))
        self.assertEqual(second['receipt']['split']['decision'], decision.to_dict())
        self.assertEqual(second['receipt']['split']['budget'], self.budget.to_dict())
        self.assertIsNone(journal.next_split_pending(after_rowid=second['cursor']))
        self.assertEqual(journal.next_split_pending()['receipt'], legacy)
        with self.assertRaises(SettlementBindingError):
            self.old.next_split_pending()
        with self.assertRaises(SettlementBindingError):
            journal.pending()

    def test_oversized_row_is_bounded_and_scan_continues(self):
        self.old.record(lease(), self.fact)
        journal = self.upgrade()
        journal.record_split(lease(2, 2), replace(self.fact, attempt=2, fence=2),
                             replace(self.decision, attempt=2, fence=2), self.budget)
        first = journal.next_split_pending(max_bytes=1)
        self.assertTrue(first['oversized'])
        self.assertEqual(first['identity'], {'execution_id': 'execution', 'attempt': 1, 'fence': 1})
        self.assertNotIn('receipt', first)
        second = journal.next_split_pending(after_rowid=first['cursor'], max_bytes=1)
        self.assertEqual((second['kind'], second['identity']['attempt']), ('split_v1', 2))
        self.assertGreater(second['required_bytes'], first['required_bytes'])
        required = second['required_bytes']
        self.assertTrue(journal.next_split_pending(after_rowid=first['cursor'], max_bytes=required - 1)['oversized'])
        self.assertFalse(journal.next_split_pending(after_rowid=first['cursor'], max_bytes=required)['oversized'])
        for args in ({'after_rowid': -1}, {'after_rowid': True}, {'max_bytes': 0}, {'max_bytes': 262145}):
            with self.assertRaises(ValueError):
                journal.next_split_pending(**args)

    def test_incomplete_or_misclassified_split_is_rejected(self):
        self.old.record(lease(), self.fact)
        journal = self.upgrade()
        journal.record_split(lease(2, 2), replace(self.fact, attempt=2, fence=2),
                             replace(self.decision, attempt=2, fence=2), self.budget)
        first = journal.next_split_pending()
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('DELETE FROM settlement_split_receipts WHERE attempt=2')
        with self.assertRaises(SettlementConflictError):
            journal.next_split_pending(after_rowid=first['cursor'])

    def test_size_and_content_share_snapshot_with_concurrent_writer(self):
        journal = self.upgrade()
        original = journal.record_split(lease(), self.fact, self.decision, self.budget)
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('PRAGMA journal_mode=WAL')
        actual_connection = journal._connection
        class Intercept:
            def __init__(self, connection):
                self.connection = connection
                self.updated = False

            def execute(self, sql, *args):
                if sql.startswith('SELECT r.*,s.decision_json') and not self.updated:
                    self.updated = True
                    with contextlib.closing(sqlite3.connect(self_path)) as writer, writer:
                        writer.execute('UPDATE settlement_records SET evidence_json=?', ('{"later":"' + 'x' * 10000 + '"}',))
                return self.connection.execute(sql, *args)

        self_path = self.destination
        @contextmanager
        def intercept(*args, **kwargs):
            with actual_connection(*args, **kwargs) as connection:
                yield Intercept(connection)

        with patch.object(journal, '_connection', intercept):
            scanned = journal.next_split_pending(max_bytes=4096)
        self.assertFalse(scanned['oversized'])
        self.assertEqual(scanned['receipt'], original)
        self.assertTrue(journal.next_split_pending(max_bytes=4096)['oversized'])

    def test_dynamic_metadata_is_rejected_before_materialization(self):
        journal = self.upgrade()
        journal.record_split(lease(), self.fact, self.decision, self.budget)
        for column in ('attempt', 'fence', 'revision', 'created_at', 'updated_at'):
            with self.subTest(column=column):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    db.execute('PRAGMA ignore_check_constraints=ON')
                    previous = db.execute(f'SELECT {column} FROM settlement_records').fetchone()[0]
                    db.execute(f'UPDATE settlement_records SET {column}=?', ('x' * 1_000_000,))
                try:
                    for bound in (1, 4096):
                        with self.assertRaises(SettlementConflictError):
                            journal.next_split_pending(max_bytes=bound)
                finally:
                    with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                        db.execute(f'UPDATE settlement_records SET {column}=?', (previous,))

    def test_legacy_identity_and_deferred_shape_are_validated(self):
        self.old.record(lease(), self.fact, evidence={'decision': self.decision.to_dict()})
        journal = self.upgrade()
        for column, value in (('lease_json', replace(lease(), fence=2).to_dict()),
                              ('payload_json', replace(self.fact, attempt=2).to_dict())):
            with self.subTest(column=column):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    old = db.execute(f'SELECT {column} FROM settlement_records').fetchone()[0]
                    db.execute(f'UPDATE settlement_records SET {column}=?', (json.dumps(value),))
                try:
                    with self.assertRaises(SettlementConflictError):
                        journal.next_split_pending()
                finally:
                    with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                        db.execute(f'UPDATE settlement_records SET {column}=?', (old,))
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute("UPDATE settlement_records SET payload_kind='deferred',payload_json=?",
                       (json.dumps({'kind': 'custom', 'outcome': {'anything': True}}),))
        receipt = journal.next_split_pending()['receipt']
        self.assertEqual(receipt['deferred'], {'kind': 'custom', 'outcome': {'anything': True}})
        self.assertNotIn('split', receipt)
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('UPDATE settlement_records SET payload_json=?', (json.dumps({'kind': 'custom'}),))
        with self.assertRaises(SettlementConflictError):
            journal.next_split_pending()

    def test_nonfinite_legacy_evidence_and_deferred_outcome_are_rejected(self):
        self.old.record(lease(), self.fact)
        journal = self.upgrade()
        for token in ('NaN', 'Infinity', '-Infinity'):
            for column in ('evidence_json', 'payload_json'):
                with self.subTest(token=token, column=column):
                    with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                        old = db.execute('SELECT payload_kind,payload_json,evidence_json FROM settlement_records').fetchone()
                        if column == 'evidence_json':
                            db.execute('UPDATE settlement_records SET evidence_json=?', ('{"nested":[' + token + ']}',))
                        else:
                            db.execute("UPDATE settlement_records SET payload_kind='deferred',payload_json=?",
                                       ('{"kind":"custom","outcome":{"nested":[' + token + ']}}',))
                    try:
                        with self.assertRaises(ValueError):
                            journal.next_split_pending()
                    finally:
                        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                            db.execute('UPDATE settlement_records SET payload_kind=?,payload_json=?,evidence_json=?', old)


if __name__ == '__main__':
    unittest.main()
