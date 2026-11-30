"""Storage inspection checks the complete immutable Kernel schema."""
import contextlib

import sqlite3
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel import _sqlite_schema as schema
from dispatcher_sdk.storage import inspect_storage


class StorageTriggerPreflightTests(unittest.TestCase):
    def test_light_and_full_checks_agree_on_trigger_integrity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite'
            kernel = SQLiteKernel(path)
            kernel.close()
            for check in ('schema', 'bindings', 'full'):
                with self.subTest(check=check, damaged=False):
                    report = inspect_storage(path, check=check)
                    self.assertEqual(report['checks']['schema'], 'checked', report['issues'])
                    self.assertEqual(report['issues'], [])
                    if check == 'full':
                        self.assertIs(report['compatible'], True)
                    else:
                        self.assertIsNone(report['compatible'])
            triggers = {
                **schema.ADMISSION_TRIGGERS,
                'kernel_completion_delivery_authority_no_replace': schema.DELIVERY_AUTHORITY_TRIGGER,
                'kernel_completion_return_witness_no_replace': schema.RETURN_WITNESS_TRIGGER,
                'kernel_copied_legacy_witness_no_replace': schema.COPIED_LEGACY_TRIGGER,
            }
            for name, original in triggers.items():
                # The isolated store is deliberately damaged, first by
                # removal and then by an ineffective same-name trigger.
                with contextlib.closing(sqlite3.connect(path)) as connection, connection:
                    table, = connection.execute('SELECT tbl_name FROM sqlite_master WHERE name=?',
                                                (name,)).fetchone()
                    connection.execute(f'DROP TRIGGER "{name}"')
                for check in ('schema', 'bindings', 'full'):
                    with self.subTest(check=check, trigger=name, damage='missing'):
                        report = inspect_storage(path, check=check)
                        self.assertIs(report['compatible'], False)
                        self.assertEqual(report['checks']['schema'], 'failed')
                        self.assertTrue(report['issues'])
                with contextlib.closing(sqlite3.connect(path)) as connection, connection:
                    connection.execute(f'CREATE TRIGGER "{name}" BEFORE INSERT ON "{table}" '
                                       'BEGIN SELECT 1; END')
                for check in ('schema', 'bindings', 'full'):
                    with self.subTest(check=check, trigger=name, damage='altered'):
                        report = inspect_storage(path, check=check)
                        self.assertIs(report['compatible'], False)
                        self.assertEqual(report['checks']['schema'], 'failed')
                        self.assertTrue(report['issues'])
                with contextlib.closing(sqlite3.connect(path)) as connection, connection:
                    connection.execute(f'DROP TRIGGER "{name}"')
                    connection.execute(original)


if __name__ == '__main__':
    unittest.main()
