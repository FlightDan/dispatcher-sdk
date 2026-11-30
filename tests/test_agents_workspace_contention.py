"""Workspace admission classifies SQLite contention across Python versions."""
import sqlite3
import unittest

from dispatcher_sdk.agents.workspace_ownership import WorkspaceOwnership


class WorkspaceContentionTests(unittest.TestCase):
    def test_codeless_busy_and_locked_are_retryable(self):
        for message in ('database is locked', 'database table is locked'):
            with self.subTest(message=message):
                self.assertTrue(WorkspaceOwnership._sqlite_busy(sqlite3.OperationalError(message)))

    def test_permanent_code_and_unrelated_message_are_not_retryable(self):
        permanent = sqlite3.OperationalError('database is locked')
        # SQLite's SQLITE_CORRUPT result code is 11; Python 3.10 does not
        # expose SQLite result-code constants on its sqlite3 module.
        permanent.sqlite_errorcode = 11
        self.assertFalse(WorkspaceOwnership._sqlite_busy(permanent))
        self.assertFalse(WorkspaceOwnership._sqlite_busy(sqlite3.OperationalError('permission denied')))
        self.assertFalse(WorkspaceOwnership._sqlite_busy(ValueError('database is locked')))
