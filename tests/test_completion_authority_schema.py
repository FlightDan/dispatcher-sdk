"""The private completion authority schema upgrades without inventing evidence."""
import contextlib
import sqlite3
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_schema import (
    KERNEL_SCHEMA_V2, KERNEL_SCHEMA_V12, KERNEL_STORAGE_SCHEMA_VERSION, install_authorizer,
    upgrade_kernel_schema_v12_to_v13, upgrade_kernel_schema_v13_to_v14, upgrade_kernel_schema_v14_to_v15, upgrade_kernel_schema_v15_to_v16, upgrade_kernel_schema_v16_to_v17, upgrade_kernel_schema_v17_to_v18, upgrade_kernel_schema_v18_to_v19, upgrade_kernel_schema_v19_to_v20,
    validate_kernel_schema_v12, validate_kernel_schema_v13, validate_kernel_schema_v2,
)
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.storage import maintenance_lease
from dispatcher_sdk.storage_migration import upgrade_storage


class CompletionAuthoritySchemaTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'kernel.db'
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.executescript(KERNEL_SCHEMA_V12)
            validate_kernel_schema_v12(db)

    def test_explicit_upgrade_preserves_historical_tables_and_creates_no_receipts(self):
        with contextlib.closing(sqlite3.connect(self.path, isolation_level=None)) as db, db:
            validate_kernel_schema_v12(db)
            before = db.execute('SELECT * FROM kernel_store_identity').fetchall()
            upgrade_kernel_schema_v12_to_v13(db)
            self.assertEqual(before, db.execute('SELECT * FROM kernel_store_identity').fetchall())
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_authority').fetchall())
            validate_kernel_schema_v13(db)
            upgrade_kernel_schema_v13_to_v14(db)
            upgrade_kernel_schema_v14_to_v15(db)
            upgrade_kernel_schema_v15_to_v16(db)
            upgrade_kernel_schema_v16_to_v17(db)
            upgrade_kernel_schema_v17_to_v18(db)
            upgrade_kernel_schema_v18_to_v19(db)
            upgrade_kernel_schema_v19_to_v20(db)
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_delivery_authority').fetchall())
            self.assertEqual([], db.execute('SELECT * FROM kernel_budget_sample_receipts').fetchall())
        kernel = SQLiteKernel(self.path)
        kernel.close()

    def test_real_v2_store_validates_and_copies_through_current_schema(self):
        source = Path(self.temp.name) / 'v2.db'
        destination = Path(self.temp.name) / 'upgraded.db'
        with contextlib.closing(sqlite3.connect(source)) as db, db:
            db.executescript(KERNEL_SCHEMA_V2)
            validate_kernel_schema_v2(db)
        with maintenance_lease(source, 'tests', 'v2-copy-upgrade') as lease:
            report = upgrade_storage(source, destination, lease=lease)
        self.assertEqual((report['source_version'], report['target_version']), (2, KERNEL_STORAGE_SCHEMA_VERSION))
        with contextlib.closing(sqlite3.connect(source)) as db, db:
            self.assertEqual(db.execute('SELECT schema_version FROM kernel_schema_meta').fetchone()[0], 2)
        with SQLiteKernel(destination) as kernel:
            self.assertEqual(kernel._connection.execute(
                'SELECT execution_id FROM kernel_completion_authority').fetchall(), [])
            self.assertEqual(kernel._connection.execute(
                'SELECT * FROM kernel_completion_delivery_authority').fetchall(), [])

    def test_v13_copy_preserves_rows_and_does_not_infer_intents(self):
        destination = Path(self.temp.name) / 'v14.db'
        with contextlib.closing(sqlite3.connect(self.path, isolation_level=None)) as db, db:
            upgrade_kernel_schema_v12_to_v13(db)
            db.execute("""INSERT INTO kernel_executions
                (execution_id,idempotency_key,registry_revision,command_json,state,
                 attempt,redelivery_count,next_attempt_at,fence,revision,created_at,updated_at)
                VALUES ('job','key','registry','{}','queued',0,0,1,0,1,1,1)""")
            authority = ('job', 1, 2, '{"lease":"original"}', '{"fact":"original"}',
                         '{"decision":"original"}', '{"budget":"original"}',
                         '{"clock":"original"}', 'authorized', 42.5)
            db.execute('INSERT INTO kernel_completion_authority VALUES (?,?,?,?,?,?,?,?,?,?)', authority)
            before = db.execute('SELECT * FROM kernel_store_identity').fetchall()
            self.assertEqual([authority], db.execute('SELECT * FROM kernel_completion_authority').fetchall())
        with maintenance_lease(self.path, 'tests', 'v13-copy-upgrade') as lease:
            report = upgrade_storage(self.path, destination, lease=lease)
        self.assertEqual((13, KERNEL_STORAGE_SCHEMA_VERSION), (report['source_version'], report['target_version']))
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            validate_kernel_schema_v13(db)
            self.assertEqual(before, db.execute('SELECT * FROM kernel_store_identity').fetchall())
            self.assertEqual([authority], db.execute('SELECT * FROM kernel_completion_authority').fetchall())
        with contextlib.closing(sqlite3.connect(destination)) as db, db:
            self.assertEqual(before, db.execute('SELECT * FROM kernel_store_identity').fetchall())
            self.assertEqual([authority], db.execute('SELECT * FROM kernel_completion_authority').fetchall())
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_intents').fetchall())
            self.assertEqual([], db.execute('SELECT * FROM kernel_completion_delivery_authority').fetchall())

    def test_intents_are_unique_and_immutable_under_authorizer(self):
        with contextlib.closing(sqlite3.connect(self.path, isolation_level=None)) as db, db:
            upgrade_kernel_schema_v12_to_v13(db)
            upgrade_kernel_schema_v13_to_v14(db)
            install_authorizer(db)
            values = ('intent', 'job', 1, 1, 'lease', 'store', 'runtime', 'path', 'incarnation')
            db.execute('INSERT INTO kernel_completion_intents VALUES (?,?,?,?,?,?,?,?,?)', values)
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute('INSERT INTO kernel_completion_intents VALUES (?,?,?,?,?,?,?,?,?)', ('other', *values[1:]))
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute("UPDATE kernel_completion_intents SET journal_path='changed'")
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute('DELETE FROM kernel_completion_intents')
            self.assertEqual([values], db.execute('SELECT * FROM kernel_completion_intents').fetchall())

    def test_v13_upgrade_rejects_weakened_schema_without_changes(self):
        with contextlib.closing(sqlite3.connect(self.path, isolation_level=None)) as db, db:
            upgrade_kernel_schema_v12_to_v13(db)
            db.execute('DROP TABLE kernel_completion_authority')
            with self.assertRaises(StorageIsolationError):
                upgrade_kernel_schema_v13_to_v14(db)
            self.assertEqual(13, db.execute('SELECT schema_version FROM kernel_schema_meta').fetchone()[0])
            self.assertIsNone(db.execute("SELECT name FROM sqlite_master WHERE name='kernel_completion_intents'").fetchone())

    def test_upgrade_rejects_weakened_historical_schema_and_leaves_it_unchanged(self):
        with contextlib.closing(sqlite3.connect(self.path, isolation_level=None)) as db, db:
            db.execute('DROP TABLE kernel_lifecycle_retired')
            with self.assertRaises(StorageIsolationError):
                upgrade_kernel_schema_v12_to_v13(db)
            self.assertEqual(12, db.execute('SELECT schema_version FROM kernel_schema_meta').fetchone()[0])
            self.assertIsNone(db.execute("SELECT name FROM sqlite_master WHERE name='kernel_completion_authority'").fetchone())

    def test_authorizer_preserves_evidence_and_forbids_deletion(self):
        with contextlib.closing(sqlite3.connect(self.path, isolation_level=None)) as db, db:
            upgrade_kernel_schema_v12_to_v13(db)
            db.execute('PRAGMA foreign_keys=OFF')
            db.execute("INSERT INTO kernel_completion_authority VALUES ('job',1,1,'lease','fact',NULL,'budget','clock','unknown',1)")
            install_authorizer(db)
            db.execute("UPDATE kernel_completion_authority SET state='authorized',decision_json='decision'")
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute("UPDATE kernel_completion_authority SET fact_json='changed'")
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute('DELETE FROM kernel_completion_authority')
            self.assertEqual(('fact', 'authorized', 'decision'), db.execute('SELECT fact_json,state,decision_json FROM kernel_completion_authority').fetchone())

    def test_state_decision_constraint_rejects_inconsistent_receipt(self):
        with contextlib.closing(sqlite3.connect(self.path, isolation_level=None)) as db, db:
            upgrade_kernel_schema_v12_to_v13(db)
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("INSERT INTO kernel_completion_authority VALUES ('job',1,1,'lease','fact',NULL,'budget','clock','authorized',1)")


if __name__ == '__main__':
    unittest.main()
