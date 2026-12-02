import contextlib
from dataclasses import replace
from pathlib import Path
import os
import json
import subprocess
import sys
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch
from contextlib import contextmanager

from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint, DeadlineConstraint
from dispatcher_sdk.execution_kernel.contracts import ExecutionError
from dispatcher_sdk.execution_kernel.settlement import SettlementBindingError, SettlementBusyError, SettlementConflictError, SettlementJournal, _json, _MAX_RECOVERY_RECORD_BYTES
from dispatcher_sdk.execution_kernel.settlement_migration import copy_rebind_settlement
from tests.test_settlement_journal import lease, result


class SplitFoundationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.kernel = self.root / 'kernel'
        self.kernel.touch()
        self.source = self.root / 'source'
        self.destination = self.root / 'destination'
        self.legacy = SettlementJournal(self.source, source_id='store', kernel_path=self.kernel)
        self.budget = BudgetEnvelope((DeadlineConstraint('execution:x', 'execution', 200),),
                                     ClockCheckpoint(120, 20, 'clock'))
        self.fact = result('actual')
        self.decision = replace(self.fact, result_id='timeout', status='timed_out', value=None,
                                error=ExecutionError('handler_timeout', 'expired', False, {}))

    def upgrade(self):
        return SettlementJournal.upgrade_v4_copy(self.source, self.destination, source_id='store',
            kernel_path=self.kernel, operation_id='copy', credential=None, verify_host=lambda *_: True)

    def test_copy_preserves_legacy_and_rejects_collisions(self):
        legacy = self.legacy.record(lease(), self.fact, evidence={'authority_result': self.decision.to_dict()}, timeout_seconds=1)
        journal = self.upgrade()
        self.assertEqual(self.legacy.inspect('execution', timeout_seconds=1)[0], legacy)
        self.assertIsNone(journal.inspect_split(lease(), timeout_seconds=1))
        with self.assertRaises(SettlementConflictError):
            journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        with self.assertRaises(SettlementBindingError):
            journal.pending(timeout_seconds=1)
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.open_existing(self.destination, source_id='store', kernel_path=self.kernel)
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.open_readonly(self.destination, source_id='store', kernel_path=self.kernel)
        with self.assertRaises(FileExistsError):
            self.upgrade()

    def test_split_exact_replay_reopen_and_conflicts(self):
        journal = self.upgrade()
        receipt = journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        self.assertEqual(receipt, journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1))
        reopened = SettlementJournal.open_split(self.destination, source_id='store', kernel_path=self.kernel)
        self.assertEqual(receipt, reopened.inspect_split(lease(), timeout_seconds=1))
        with self.assertRaises(ValueError):
            reopened.inspect_split(lease(), max_bytes=1, timeout_seconds=1)
        for fact, decision, budget in ((replace(self.fact, value={'changed': True}), self.decision, self.budget),
                                      (self.fact, replace(self.decision, result_id='different'), self.budget),
                                      (self.fact, self.decision, replace(self.budget, started_at=4))):
            with self.assertRaises(SettlementConflictError):
                reopened.record_split(lease(), fact, decision, budget, timeout_seconds=1)
        with self.assertRaises(SettlementConflictError):
            reopened.record_split(lease(), self.fact, replace(self.decision, fence=2), self.budget, timeout_seconds=1)
        with self.assertRaises(ValueError):
            reopened.record_split(lease(), self.fact, replace(self.fact, result_id='other'), self.budget, timeout_seconds=1)

    def test_simultaneous_exact_replays_have_one_receipt(self):
        journal = self.upgrade()
        with ThreadPoolExecutor(max_workers=4) as pool:
            receipts = list(pool.map(lambda _: journal.record_split(
                lease(), self.fact, self.decision, self.budget, timeout_seconds=2), range(4)))
        self.assertTrue(all(receipt == receipts[0] for receipt in receipts))
        self.assertEqual(journal.inspect_split(lease(), timeout_seconds=1), receipts[0])

    def test_failure_fact_is_also_preserved(self):
        journal = self.upgrade()
        fact = replace(self.fact, status='failed', value=None,
                       error=ExecutionError('handler_failed', 'actual error', False, {}))
        journal.record_split(lease(), fact, self.decision, self.budget, timeout_seconds=1)
        self.assertEqual(journal.inspect_split(lease(), timeout_seconds=1)['result'], fact.to_dict())

    def test_committed_split_survives_process_exit(self):
        self.upgrade()
        script = '''
import json, os, sys
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
from dispatcher_sdk.execution_kernel.contracts import ExecutionLease, ExecutionResultV2
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
journal = SettlementJournal.open_split(sys.argv[1], source_id='store', kernel_path=sys.argv[2])
journal.record_split(ExecutionLease.from_dict(json.loads(sys.argv[3])),
    ExecutionResultV2.from_dict(json.loads(sys.argv[4])),
    ExecutionResultV2.from_dict(json.loads(sys.argv[5])), BudgetEnvelope.from_dict(json.loads(sys.argv[6])),
    timeout_seconds=1)
os._exit(0)
'''
        subprocess.run([sys.executable, '-c', script, str(self.destination), str(self.kernel),
                        json.dumps(lease().to_dict()), json.dumps(self.fact.to_dict()),
                        json.dumps(self.decision.to_dict()), json.dumps(self.budget.to_dict())],
                       check=True, timeout=5)
        journal = SettlementJournal.open_split(self.destination, source_id='store', kernel_path=self.kernel)
        receipt = journal.inspect_split(lease(), timeout_seconds=1)
        self.assertEqual(receipt['result'], self.fact.to_dict())
        self.assertEqual(receipt['split']['decision'], self.decision.to_dict())
        self.assertEqual(receipt['split']['budget'], self.budget.to_dict())

    def test_exact_utf8_byte_limit_remains_readable(self):
        journal = self.upgrade()
        fact = replace(self.fact, value='')
        baseline = len(lease().execution_id.encode('utf-8')) + 2 + sum(len(_json(value).encode('utf-8')) for value in (
            lease().to_dict(), fact.to_dict(), self.decision.to_dict(), self.budget.to_dict()))
        remaining = _MAX_RECOVERY_RECORD_BYTES - baseline
        fact = replace(fact, value='界' * (remaining // 3) + 'x' * (remaining % 3))
        receipt = journal.record_split(lease(), fact, self.decision, self.budget, timeout_seconds=1)
        self.assertEqual(journal.inspect_split(lease(), timeout_seconds=1), receipt)
        self.assertEqual(journal.next_split_pending(timeout_seconds=1)['receipt'], receipt)
        other = replace(fact, value=fact.value + 'x')
        with self.assertRaises(ValueError):
            journal.record_split(lease(), other, self.decision, self.budget, timeout_seconds=1)

    def test_split_reads_reject_malformed_metadata_before_fetching_full_row(self):
        journal = self.upgrade()
        journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        original_connection = journal._connection

        class Guard:
            def __init__(self, connection):
                self.connection = connection

            def execute(self, sql, *args):
                if sql.startswith(('SELECT * FROM settlement_records',
                                   'SELECT r.*,s.decision_json')):
                    raise AssertionError('unbounded row was materialized')
                return self.connection.execute(sql, *args)

        @contextmanager
        def guarded(*args, **kwargs):
            with original_connection(*args, **kwargs) as connection:
                yield Guard(connection)

        for column in ('revision', 'created_at', 'updated_at', 'state', 'split_kind'):
            with self.subTest(column=column):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    db.execute('PRAGMA ignore_check_constraints=ON')
                    previous = db.execute(f'SELECT {column} FROM settlement_records').fetchone()[0]
                    db.execute(f'UPDATE settlement_records SET {column}=?', ('x' * 1_000_000,))
                try:
                    with patch.object(journal, '_connection', guarded):
                        with self.assertRaises(SettlementConflictError):
                            journal.inspect_split(lease(), timeout_seconds=1)
                        with self.assertRaises(SettlementConflictError):
                            journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
                finally:
                    with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                        db.execute(f'UPDATE settlement_records SET {column}=?', (previous,))

    def test_split_reads_reject_nonfinite_evidence(self):
        journal = self.upgrade()
        journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        for value in ('NaN', 'Infinity', '-Infinity'):
            with self.subTest(value=value):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    db.execute('UPDATE settlement_records SET evidence_json=?', ('{"nested":[' + value + ']}',))
                with self.assertRaises(ValueError):
                    journal.inspect_split(lease(), timeout_seconds=1)
                with self.assertRaises(ValueError):
                    journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)

    def test_oversized_split_content_is_rejected_before_full_row_fetch(self):
        journal = self.upgrade()
        journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        original_connection = journal._connection

        class Guard:
            def __init__(self, connection):
                self.connection = connection

            def execute(self, sql, *args):
                if sql.startswith('SELECT r.*,s.decision_json'):
                    raise AssertionError('oversized row was materialized')
                return self.connection.execute(sql, *args)

        @contextmanager
        def guarded(*args, **kwargs):
            with original_connection(*args, **kwargs) as connection:
                yield Guard(connection)

        for table, column in (('settlement_records', 'lease_json'),
                              ('settlement_records', 'payload_json'),
                              ('settlement_records', 'evidence_json'),
                              ('settlement_split_receipts', 'decision_json'),
                              ('settlement_split_receipts', 'budget_json')):
            with self.subTest(column=column):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    previous = db.execute(f'SELECT {column} FROM {table}').fetchone()[0]
                    db.execute(f'UPDATE {table} SET {column}=?', ('x' * 300_000,))
                try:
                    with patch.object(journal, '_connection', guarded):
                        with self.assertRaises(ValueError):
                            journal.inspect_split(lease(), timeout_seconds=1)
                        with self.assertRaises(ValueError):
                            journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
                finally:
                    with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                        db.execute(f'UPDATE {table} SET {column}=?', (previous,))

    def test_split_inspection_size_and_content_share_wal_snapshot(self):
        journal = self.upgrade()
        original = journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('PRAGMA journal_mode=WAL')
        original_connection = journal._connection
        destination = self.destination

        class Intercept:
            def __init__(self, connection):
                self.connection = connection
                self.updated = False

            def execute(self, sql, *args):
                if sql.startswith('SELECT r.*,s.decision_json') and not self.updated:
                    self.updated = True
                    with contextlib.closing(sqlite3.connect(destination)) as writer, writer:
                        writer.execute('UPDATE settlement_records SET evidence_json=?',
                                       ('{"later":"' + 'x' * 300_000 + '"}',))
                return self.connection.execute(sql, *args)

        @contextmanager
        def intercepted(*args, **kwargs):
            with original_connection(*args, **kwargs) as connection:
                yield Intercept(connection)

        with patch.object(journal, '_connection', intercepted):
            self.assertEqual(journal.inspect_split(lease(), timeout_seconds=1), original)
        with self.assertRaises(ValueError):
            journal.inspect_split(lease(), timeout_seconds=1)

    def test_duplicate_keys_are_rejected_by_all_split_readers(self):
        journal = self.upgrade()
        journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        for table, column in (('settlement_records', 'lease_json'),
                              ('settlement_records', 'payload_json'),
                              ('settlement_records', 'evidence_json'),
                              ('settlement_split_receipts', 'decision_json'),
                              ('settlement_split_receipts', 'budget_json')):
            with self.subTest(column=column):
                with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                    previous = db.execute(f'SELECT {column} FROM {table}').fetchone()[0]
                    db.execute(f'UPDATE {table} SET {column}=?',
                               ('{"duplicate":1,"duplicate":2,' + previous[1:],))
                try:
                    with self.assertRaises(ValueError):
                        journal.inspect_split(lease(), timeout_seconds=1)
                    with self.assertRaises(ValueError):
                        journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
                    with self.assertRaises(ValueError):
                        journal.next_split_pending(timeout_seconds=1)
                finally:
                    with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
                        db.execute(f'UPDATE {table} SET {column}=?', (previous,))

    def test_oversized_stored_identity_is_rejected_before_full_fetch(self):
        journal = self.upgrade()
        journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        huge_id = 'x' * 300_000
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('UPDATE settlement_records SET execution_id=?', (huge_id,))
            db.execute('UPDATE settlement_split_receipts SET execution_id=?', (huge_id,))
        original_connection = journal._connection

        class Guard:
            def __init__(self, connection):
                self.connection = connection

            def execute(self, sql, *args):
                if sql.startswith('SELECT r.*,s.decision_json'):
                    raise AssertionError('oversized identity was materialized')
                return self.connection.execute(sql, *args)

        @contextmanager
        def guarded(*args, **kwargs):
            with original_connection(*args, **kwargs) as connection:
                yield Guard(connection)

        with patch.object(journal, '_connection', guarded):
            with self.assertRaises(ValueError):
                journal.inspect_split({'execution_id': huge_id, 'attempt': 1, 'fence': 1}, timeout_seconds=1)
        scan = journal.next_split_pending(timeout_seconds=1)
        self.assertTrue(scan['oversized'])
        self.assertIsNone(scan['identity'])

    def test_real_missing_parent_and_child_fail_closed(self):
        journal = self.upgrade()
        journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            child = db.execute('SELECT * FROM settlement_split_receipts').fetchone()
            db.execute('DELETE FROM settlement_split_receipts')
        with self.assertRaises(SettlementConflictError):
            journal.inspect_split(lease(), timeout_seconds=1)
        with self.assertRaises(SettlementConflictError):
            journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)
        with contextlib.closing(sqlite3.connect(self.destination)) as db, db:
            db.execute('DELETE FROM settlement_records')
            db.execute('INSERT INTO settlement_split_receipts VALUES(?,?,?,?,?)', child)
        with self.assertRaises(SettlementConflictError):
            journal.inspect_split(lease(), timeout_seconds=1)
        with self.assertRaises(SettlementConflictError):
            journal.record_split(lease(), self.fact, self.decision, self.budget, timeout_seconds=1)

    def test_destination_symlink_and_publication_collision_are_preserved(self):
        missing = self.root / 'missing'
        self.destination.symlink_to(missing)
        with self.assertRaises(FileExistsError):
            self.upgrade()
        self.assertTrue(self.destination.is_symlink())
        self.assertFalse(missing.exists())
        self.destination.unlink()
        original_link = os.link
        def collision(source, destination):
            Path(destination).write_text('other owner')
            return original_link(source, destination)
        with patch('dispatcher_sdk.execution_kernel.settlement.os.link', side_effect=collision):
            with self.assertRaises(FileExistsError):
                self.upgrade()
        self.assertEqual(self.destination.read_text(), 'other owner')
        self.assertEqual(self.legacy.pending(timeout_seconds=1), [])

    def test_destination_sidecars_are_preserved(self):
        for suffix in ('-wal', '-shm', '-journal'):
            sidecar = Path(str(self.destination) + suffix)
            sidecar.write_text('other owner')
            with self.assertRaises(FileExistsError):
                self.upgrade()
            self.assertEqual(sidecar.read_text(), 'other owner')
            self.assertFalse(self.destination.exists())
            sidecar.unlink()

    def test_interrupted_publication_leaves_destination_for_reconciliation(self):
        original_link = os.link
        def interrupted(source, destination):
            original_link(source, destination)
            raise InterruptedError('publication acknowledgement lost')
        with patch('dispatcher_sdk.execution_kernel.settlement.os.link', side_effect=interrupted):
            with self.assertRaises(InterruptedError):
                self.upgrade()
        self.assertTrue(self.destination.exists())
        journal = SettlementJournal.open_split(self.destination, source_id='store', kernel_path=self.kernel)
        self.assertIsNone(journal.inspect_split(lease(), timeout_seconds=1))
        with self.assertRaises(FileExistsError):
            self.upgrade()

    @unittest.skipUnless(os.name == 'posix', 'directory fsync is POSIX-specific')
    def test_directory_fsync_failure_preserves_published_destination(self):
        original_fsync = os.fsync
        calls = []
        def fail_directory(fd):
            calls.append(fd)
            if len(calls) == 2:
                raise OSError('controlled directory fsync failure')
            return original_fsync(fd)
        with patch('dispatcher_sdk.execution_kernel.settlement.os.fsync', side_effect=fail_directory):
            with self.assertRaises(OSError):
                self.upgrade()
        self.assertTrue(self.destination.exists())
        journal = SettlementJournal.open_split(self.destination, source_id='store', kernel_path=self.kernel)
        self.assertIsNone(journal.inspect_split(lease(), timeout_seconds=1))

    def test_cleanup_failure_preserves_primary_and_reports_published_copy(self):
        original_unlink = Path.unlink
        def fail_staged_unlink(path, *args, **kwargs):
            if path.name == 'journal.sqlite3':
                raise OSError('controlled cleanup failure')
            return original_unlink(path, *args, **kwargs)
        original_link = os.link
        primary = InterruptedError('lost publication acknowledgement')
        def interrupted(source, destination):
            original_link(source, destination)
            raise primary
        with patch.object(Path, 'unlink', fail_staged_unlink), \
             patch('dispatcher_sdk.execution_kernel.settlement.os.link', side_effect=interrupted):
            with self.assertRaises(InterruptedError) as raised:
                self.upgrade()
        self.assertIs(raised.exception, primary)
        self.assertIsInstance(primary.settlement_cleanup_error, OSError)
        self.assertTrue(Path(primary.settlement_staging_path).exists())
        self.assertTrue(self.destination.exists())
        self.destination.unlink()
        with patch.object(Path, 'unlink', fail_staged_unlink):
            with self.assertRaises(SettlementBusyError) as raised:
                self.upgrade()
        self.assertIn('destination requires reconciliation', str(raised.exception))
        self.assertIsInstance(raised.exception.__cause__, OSError)
        self.assertTrue(self.destination.exists())

    def test_cleanup_interrupt_preserves_interrupt_priority(self):
        original_unlink = Path.unlink
        original_link = os.link
        cases = ((OSError('primary'), KeyboardInterrupt('cleanup'), 'cleanup'),
                 (SystemExit('primary'), KeyboardInterrupt('cleanup'), 'primary'),
                 (None, KeyboardInterrupt('cleanup'), 'cleanup'))
        for primary, cleanup, selected in cases:
            if self.destination.exists():
                self.destination.unlink()
            def fail_unlink(path, *args, **kwargs):
                if path.name == 'journal.sqlite3':
                    raise cleanup
                return original_unlink(path, *args, **kwargs)
            def link(source, destination):
                original_link(source, destination)
                if primary is not None:
                    raise primary
            with patch.object(Path, 'unlink', fail_unlink), \
                 patch('dispatcher_sdk.execution_kernel.settlement.os.link', side_effect=link):
                with self.assertRaises(BaseException) as raised:
                    self.upgrade()
            self.assertIs(raised.exception, cleanup if selected == 'cleanup' else primary)
            if selected == 'cleanup':
                self.assertIs(cleanup.settlement_primary_error, primary)
            else:
                self.assertIs(primary.settlement_cleanup_error, cleanup)

    def test_host_must_authorize_continuous_exclusion(self):
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.upgrade_v4_copy(self.source, self.destination, source_id='store',
                kernel_path=self.kernel, operation_id='copy', credential=None, verify_host=lambda *_: False)
        self.assertFalse(self.destination.exists())

    def test_destination_cannot_be_an_absent_bound_kernel(self):
        self.kernel.unlink()
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.upgrade_v4_copy(self.source, self.kernel, source_id='store',
                kernel_path=self.kernel, operation_id='copy', credential=None, verify_host=lambda *_: True)
        self.assertFalse(self.kernel.exists())

    def test_live_source_wal_and_revoked_host_authorization(self):
        anchor = sqlite3.connect(self.source)
        try:
            self.assertEqual(anchor.execute('PRAGMA journal_mode=WAL').fetchone()[0], 'wal')
            anchor.execute('BEGIN')
            anchor.execute('SELECT * FROM settlement_meta').fetchall()
            original = self.legacy.record(lease(), self.fact, timeout_seconds=1)
            self.assertGreater(Path(str(self.source) + '-wal').stat().st_size, 0)
            calls = []
            def verifier(*_):
                calls.append(True)
                return len(calls) == 1
            with self.assertRaises(SettlementBindingError):
                SettlementJournal.upgrade_v4_copy(self.source, self.destination, source_id='store',
                    kernel_path=self.kernel, operation_id='revoked', credential=None, verify_host=verifier)
            self.assertEqual(len(calls), 2)
            self.assertFalse(self.destination.exists())
            self.upgrade()
            with contextlib.closing(sqlite3.connect(self.destination.as_uri() + '?mode=ro', uri=True)) as reader, reader:
                row = reader.execute('SELECT payload_json,split_kind FROM settlement_records').fetchone()
                self.assertEqual(json.loads(row[0]), original['result'])
                self.assertEqual(row[1], 'legacy')
                self.assertEqual(reader.execute('PRAGMA journal_mode').fetchone()[0], 'delete')
        finally:
            anchor.close()

    def test_held_staging_snapshot_blocks_publication(self):
        anchor = sqlite3.connect(self.source)
        held = []
        original = SettlementJournal._connection
        try:
            self.assertEqual(anchor.execute('PRAGMA journal_mode=WAL').fetchone()[0], 'wal')
            self.legacy.record(lease(), self.fact, timeout_seconds=1)
            @contextmanager
            def hold_snapshot(journal, *args, **kwargs):
                with original(journal, *args, **kwargs) as db:
                    if kwargs.get('initialize') and '.settlement-v5-' in journal.path:
                        reader = sqlite3.connect(journal.path)
                        held.append(reader)
                        reader.execute('BEGIN')
                        reader.execute('SELECT * FROM settlement_meta').fetchall()
                    yield db
            with patch.object(SettlementJournal, '_connection', hold_snapshot):
                with self.assertRaises(SettlementBusyError) as raised:
                    self.upgrade()
            self.assertFalse(self.destination.exists())
            self.assertEqual(len(held), 1)
            self.assertTrue(Path(raised.exception.settlement_staging_path).exists())
            self.assertIsInstance(raised.exception.settlement_cleanup_error, SettlementBusyError)
        finally:
            for reader in held:
                reader.close()
            anchor.close()

    def test_inspection_reports_incomplete_split_rows(self):
        journal = self.upgrade()
        class Query:
            def __init__(self, row):
                self.row = row
            def fetchone(self):
                return self.row
        class Connection:
            def __init__(self, orphan):
                self.orphan = orphan
            def execute(self, sql, _key):
                if 'AS total_bytes' in sql:
                    return Query(None)
                if 'FROM settlement_split_receipts' in sql:
                    return Query((1,) if self.orphan else None)
                return Query({'is_legacy': 0})
        for orphan in (True, False):
            @contextmanager
            def simulated(*_args, **_kwargs):
                yield Connection(orphan)
            with patch.object(journal, '_connection', simulated), patch.object(journal, '_validate', return_value=5):
                with self.assertRaises(SettlementConflictError):
                    journal.inspect_split(lease())

    def test_old_handles_and_rebind_fail_closed_after_path_switch(self):
        self.upgrade()
        old = self.legacy
        os.replace(self.destination, self.source)
        with self.assertRaises(SettlementBindingError):
            old.record(lease(), self.fact, timeout_seconds=1)
        with self.assertRaises(SettlementBindingError):
            old.pending(timeout_seconds=1)
        other_kernel = self.root / 'other-kernel'
        other_kernel.touch()
        copied = self.root / 'rebound'
        with self.assertRaises(SettlementBindingError):
            copy_rebind_settlement(self.source, copied, source_kernel_path=self.kernel,
                destination_kernel_path=other_kernel, source_id='store', operation_id='op',
                credential=None, verify_host=lambda *_: True)
        self.assertFalse(copied.exists())

if __name__ == '__main__':
    unittest.main()
