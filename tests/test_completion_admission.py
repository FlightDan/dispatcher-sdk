"""Focused provenance and entry gates for opt-in completion admission."""
import contextlib
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_schema import KERNEL_SCHEMA_V14, KERNEL_STORAGE_SCHEMA_VERSION, KERNEL_V20_INDEXES, validate_kernel_schema_v14
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StaleFenceError, StorageIsolationError
from dispatcher_sdk.storage import maintenance_lease
from dispatcher_sdk.storage_migration import upgrade_storage


class CompletionAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.path = self.root / 'kernel.db'
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)
        self.kernel.submit(ExecutionCommandV2('job', 'key', 'intent', 'intent', None,
                                               'work', 1, RetryPolicy(max_attempts=2), 30, {}))

    def fields(self):
        return dict(intent_id='intent', kernel_store_id=self.kernel._completion_clock_store_id,
                    runtime_source_id='runtime', journal_path=str(self.root / 'journal.db'),
                    journal_incarnation_id='incarnation', timeout_seconds=.5)

    def test_marked_claim_blocks_both_entry_paths_until_exact_registration(self):
        lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        # An independently prepared legacy envelope cannot bypass confirmation either.
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
        envelope = BudgetEnvelope((), sample_clock()).enter_handler(30, origin_id='execution:job')
        for action in (lambda: self.kernel.prepare_execution_budget(lease),
                       lambda: self.kernel.confirm_handler_entry(lease, envelope)):
            with self.assertRaisesRegex(StorageIsolationError, 'exact committed registration'):
                action()
        self.kernel._register_completion_intent(lease, **self.fields())
        envelope = self.kernel.prepare_execution_budget(lease).enter_handler(30, origin_id='execution:job')
        self.kernel.confirm_handler_entry(lease, envelope)

    def test_commit_ack_interruption_can_be_reconciled_and_cancel_cannot_enter(self):
        lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        with patch.object(self.kernel, '_ack_completion_clock', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.kernel._register_completion_intent(lease, **self.fields())
        self.kernel.close()
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)
        self.assertIsNotNone(self.kernel._get_completion_intent('intent', timeout_seconds=.5))
        self.kernel.prepare_execution_budget(lease)
        self.kernel.cancel('job', lease=lease, reason='cancel')
        with self.assertRaises(StaleFenceError):
            self.kernel.prepare_execution_budget(lease)

    def test_legacy_claim_has_no_marker_and_retains_entry(self):
        lease = self.kernel.claim_and_start('owner', execution_id='job')
        self.kernel.prepare_execution_budget(lease)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_admissions').fetchall())

    def test_renewal_before_and_after_registration_keeps_full_lease_provenance(self):
        first = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        second = self.kernel.renew(first, lease_seconds=60)
        self.kernel._register_completion_intent(second, **self.fields())
        third = self.kernel.renew(second, lease_seconds=90)
        self.kernel.prepare_execution_budget(third)
        row = self.kernel._get_completion_intent('intent', timeout_seconds=.5)
        self.assertEqual(row['lease_json'], __import__('json').dumps(second.to_dict(), sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False))
        with self.assertRaises(StaleFenceError):
            self.kernel.prepare_execution_budget(second)

    def test_entry_and_renewal_race_serializes_under_live_lease(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.kernel._register_completion_intent(lease, **self.fields())
        barrier = Barrier(2)
        def entry():
            barrier.wait()
            try:
                self.kernel.prepare_execution_budget(lease, timeout_seconds=1)
                return 'entered'
            except StaleFenceError:
                return 'stale'
        def renew():
            barrier.wait()
            return self.kernel.renew(lease, lease_seconds=90)
        with ThreadPoolExecutor(max_workers=2) as executor:
            future_entry = executor.submit(entry)
            future_renew = executor.submit(renew)
            result, renewed = future_entry.result(), future_renew.result()
        self.assertIn(result, ('entered', 'stale'))
        self.kernel.prepare_execution_budget(renewed, timeout_seconds=1)

    def test_missing_or_changed_marker_fails_closed_from_claim_event(self):
        lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('UPDATE kernel_completion_admissions SET attempt=attempt+10')
        with self.assertRaisesRegex(StorageIsolationError, 'marker is unavailable'):
            self.kernel.prepare_execution_budget(lease)

    def test_authorized_connection_cannot_replace_marker_intent_or_event(self):
        lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.kernel._register_completion_intent(lease, **self.fields())
        db = self.kernel._connection
        for table, key, value in (('kernel_completion_admissions', 'execution_id', 'job'),
                                  ('kernel_completion_intents', 'intent_id', 'intent'),
                                  ('kernel_events', 'execution_id', 'job')):
            with self.subTest(table=table):
                with self.assertRaises(sqlite3.DatabaseError):
                    db.execute(f'INSERT OR REPLACE INTO {table} SELECT * FROM {table} WHERE {key}=? LIMIT 1', (value,))
        self.kernel.prepare_execution_budget(lease)

    def test_deep_corrupt_intent_does_not_starve_scan(self):
        lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.kernel._register_completion_intent(lease, **self.fields())
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('UPDATE kernel_completion_intents SET lease_json=?', ('[' * 1500 + '0' + ']' * 1500,))
        self.assertEqual('malformed_or_oversized', self.kernel._list_completion_intents(timeout_seconds=.5)[0]['error'])

    def test_retry_requires_new_registration_and_rejects_stale_attempt(self):
        from tests.test_execution_kernel_v2_p1 import make_result
        first = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.kernel._register_completion_intent(first, **self.fields())
        envelope = self.kernel.prepare_execution_budget(first).enter_handler(30, origin_id='execution:job')
        self.kernel.confirm_handler_entry(first, envelope)
        self.kernel.complete(first, make_result(self.kernel, first, status='failed', retryable=True))
        second = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.assertNotEqual((first.attempt, first.fence), (second.attempt, second.fence))
        with self.assertRaises(StorageIsolationError):
            self.kernel.prepare_execution_budget(second)
        with self.assertRaises(StaleFenceError):
            self.kernel._register_completion_intent(first, **self.fields())
        self.kernel._register_completion_intent(second, **{**self.fields(), 'intent_id': 'retry-intent'})
        self.kernel.prepare_execution_budget(second)

    def test_failed_claim_transaction_leaves_no_marker(self):
        with patch.object(self.kernel, '_event', side_effect=RuntimeError('event failed')):
            with self.assertRaisesRegex(RuntimeError, 'event failed'):
                self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.assertEqual('queued', self.kernel.get('job').state)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_admissions').fetchall())

    def test_corrupt_marker_and_registration_fail_closed(self):
        lease = self.kernel.claim_and_start('owner', execution_id='job', completion_admission_version=1)
        self.kernel._register_completion_intent(lease, **self.fields())
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('PRAGMA ignore_check_constraints=ON')
            db.execute("UPDATE kernel_completion_admissions SET protocol_version=?", (b'x' * (2 * 1024 * 1024),))
        with self.assertRaises(StorageIsolationError):
            self.kernel.prepare_execution_budget(lease)
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.execute('UPDATE kernel_completion_admissions SET protocol_version=1')
            db.execute("UPDATE kernel_completion_intents SET journal_path=?", ('x' * (2 * 1024 * 1024),))
        with self.assertRaises(StorageIsolationError):
            self.kernel.prepare_execution_budget(lease)

    def test_real_v14_copy_keeps_intent_and_does_not_infer_marker(self):
        self.kernel.close()
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            for idx_name in sorted(KERNEL_V20_INDEXES):
                db.execute(f'DROP INDEX IF EXISTS {idx_name}')
            db.execute('DROP TRIGGER kernel_events_no_replace')
            db.execute('DROP TRIGGER kernel_completion_intents_no_replace')
            db.execute('DROP TABLE kernel_budget_sample_receipts')
            db.execute('DROP TABLE kernel_copied_legacy_witness')
            db.execute('DROP TABLE kernel_completion_return_witness')
            db.execute('DROP TABLE kernel_completion_delivery_authority')
            db.execute('DROP TABLE kernel_completion_admissions')
            db.execute('DROP TABLE kernel_schema_meta')
            from dispatcher_sdk.execution_kernel._sqlite_schema import _schema_statement_for
            db.execute(_schema_statement_for('kernel_schema_meta', KERNEL_SCHEMA_V14))
            db.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',14)")
            validate_kernel_schema_v14(db)
            value = ('old', 'job', 1, 1, 'old-lease', 'store', 'runtime', '/journal', 'incarnation')
            db.execute('INSERT INTO kernel_completion_intents VALUES(?,?,?,?,?,?,?,?,?)', value)
        target = self.root / 'copy.db'
        with maintenance_lease(self.path, 'tests', 'v14-copy') as lease:
            result = upgrade_storage(self.path, target, lease=lease)
        self.assertEqual((result['source_version'], result['target_version']), (14, KERNEL_STORAGE_SCHEMA_VERSION))
        with contextlib.closing(sqlite3.connect(target)) as db, db:
            self.assertEqual(db.execute('SELECT * FROM kernel_completion_intents').fetchall(), [value])
            self.assertEqual(db.execute('SELECT * FROM kernel_completion_admissions').fetchall(), [])
            self.assertEqual(db.execute('SELECT * FROM kernel_completion_delivery_authority').fetchall(), [])

    def test_migrated_v14_running_legacy_claim_can_complete(self):
        from tests.test_execution_kernel_v2_p1 import make_result

        lease = self.kernel.claim_and_start('owner', execution_id='job', lease_seconds=120)
        self.kernel.close()
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            for idx_name in sorted(KERNEL_V20_INDEXES):
                db.execute(f'DROP INDEX IF EXISTS {idx_name}')
            db.execute('DROP TRIGGER kernel_events_no_replace')
            db.execute('DROP TRIGGER kernel_completion_intents_no_replace')
            db.execute('DROP TABLE kernel_budget_sample_receipts')
            db.execute('DROP TABLE kernel_copied_legacy_witness')
            db.execute('DROP TABLE kernel_completion_return_witness')
            db.execute('DROP TABLE kernel_completion_delivery_authority')
            db.execute('DROP TABLE kernel_completion_admissions')
            db.execute('DROP TABLE kernel_schema_meta')
            from dispatcher_sdk.execution_kernel._sqlite_schema import _schema_statement_for
            db.execute(_schema_statement_for('kernel_schema_meta', KERNEL_SCHEMA_V14))
            db.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',14)")
            validate_kernel_schema_v14(db)
        target = self.root / 'running-copy.db'
        with maintenance_lease(self.path, 'tests', 'v14-running-copy') as maintenance:
            upgrade_storage(self.path, target, lease=maintenance)
        migrated = SQLiteKernel(target)
        self.addCleanup(migrated.close)
        result = make_result(migrated, lease)
        self.assertEqual('succeeded', migrated.complete(lease, result).state)


if __name__ == '__main__':
    unittest.main()
