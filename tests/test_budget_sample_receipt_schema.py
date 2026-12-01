"""Schema-only checks for budget ACK receipt storage and explicit copies."""
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest

from dispatcher_sdk.execution_kernel._sqlite_schema import KERNEL_SCHEMA_V2, KERNEL_SCHEMA_V18, KERNEL_SCHEMA_V19, KERNEL_STORAGE_SCHEMA_VERSION
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.storage_migration import upgrade_storage
from dispatcher_sdk.storage import inspect_storage


class BudgetSampleReceiptSchemaTests(unittest.TestCase):
    def test_current_schema_is_accepted_by_public_inspection(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'current.db'
            with SQLiteKernel(path):
                pass
            report = inspect_storage(path, check='schema')
            self.assertEqual(report['kernel_schema'], KERNEL_STORAGE_SCHEMA_VERSION, report)
            self.assertEqual(report['issues'], [], report)
            self.assertTrue(report['complete'], report)
            self.assertEqual(report['checks']['schema'], 'checked', report)

    def _seed(self, path, schema):
        with closing(sqlite3.connect(path)) as db:
            db.executescript(schema)
            db.execute("INSERT INTO kernel_executions(execution_id,idempotency_key,registry_revision,"
                       "command_json,state,attempt,redelivery_count,next_attempt_at,fence,"
                       "revision,created_at,updated_at) VALUES"
                       "('execution','key','registry','{}','queued',0,0,1,0,1,1,1)")
            db.commit()

    def test_explicit_copy_upgrade_preserves_legacy_without_receipts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for version, schema in ((2, KERNEL_SCHEMA_V2), (18, KERNEL_SCHEMA_V18), (19, KERNEL_SCHEMA_V19)):
                with self.subTest(version=version):
                    source, target = root / f'v{version}.db', root / f'new{version}.db'
                    self._seed(source, schema)
                    with maintenance_lease(source, 'tests', 'budget-receipt-upgrade') as lease:
                        report = upgrade_storage(source, target, lease=lease)
                    self.assertEqual((report['source_version'], report['target_version']), (version, KERNEL_STORAGE_SCHEMA_VERSION))
                    with closing(sqlite3.connect(source)) as old, closing(sqlite3.connect(target)) as new:
                        self.assertEqual(old.execute('SELECT schema_version FROM kernel_schema_meta').fetchone(), (version,))
                        self.assertEqual(new.execute('SELECT execution_id FROM kernel_executions').fetchall(), [('execution',)])
                        self.assertEqual(new.execute('SELECT COUNT(*) FROM kernel_budget_sample_receipts').fetchone(), (0,))
                    with SQLiteKernel(target):
                        pass

    def test_constraints_and_normal_authorizer_preserve_receipts(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'current.db'
            with SQLiteKernel(path) as kernel:
                db = kernel._connection
                db.execute("INSERT INTO kernel_executions(execution_id,idempotency_key,registry_revision,"
                           "command_json,state,attempt,redelivery_count,next_attempt_at,fence,"
                           "revision,created_at,updated_at) VALUES"
                           "('execution','key','registry','{}','queued',0,0,1,0,1,1,1)")
                insert = 'INSERT INTO kernel_budget_sample_receipts VALUES(?,?,?,?,?)'
                values = ('token', 'execution', 'store', '{}', '{}')
                db.execute(insert, values)
                for query in ('UPDATE kernel_budget_sample_receipts SET input_json=\'{"x":1}\' WHERE token=\'token\'',
                              "DELETE FROM kernel_budget_sample_receipts WHERE token='token'"):
                    with self.assertRaises(sqlite3.DatabaseError):
                        db.execute(query)
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute('INSERT OR REPLACE INTO kernel_budget_sample_receipts VALUES(?,?,?,?,?)', values)
                for bad in (('', 'execution', 'store', '{}', '{}'),
                            ('new', 'missing', 'store', '{}', '{}'),
                            ('new', 'execution', '', '{}', '{}'),
                            ('new', 'execution', 'store', 'é' * 131073, '{}'),
                            ('new', 'execution', 'store', '{}', b'not text')):
                    with self.assertRaises(sqlite3.IntegrityError):
                        db.execute(insert, bad)
                self.assertEqual(tuple(db.execute('SELECT * FROM kernel_budget_sample_receipts').fetchone()), values)


if __name__ == '__main__':
    unittest.main()
