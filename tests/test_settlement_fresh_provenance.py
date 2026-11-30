"""Fresh v8 journal creation, persistence, and non-destructive reopen."""
import contextlib
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel.settlement import (
    SettlementBindingError, SettlementIntentActivation, SettlementJournal,
)


class FreshProvenanceJournalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.db = self.root / 'kernel.sqlite3'
        self.path = self.root / 'journal.sqlite3'
        self.kernel = SQLiteKernel(self.db)
        self.addCleanup(self.kernel.close)
        self.args = dict(source_id='source', kernel_path=self.db,
                         kernel_store_id=self.kernel._completion_clock_store_id, timeout_seconds=3)

    def create(self):
        return SettlementJournal.create_or_open_provenance(self.path, **self.args)

    def test_create_reopen_and_activate_exact_binding(self):
        first = self.create()
        second = self.create()
        self.assertEqual(first, second)
        self.assertTrue(first['journal_incarnation_id'])
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT version FROM settlement_meta').fetchone(), (8,))
            self.assertEqual(db.execute('SELECT COUNT(*) FROM settlement_legacy_provenance').fetchone(), (0,))
        owner = SettlementIntentActivation.open_provenance_delivery(
            first['path'], source_id=first['source_id'], kernel_path=first['kernel_path'],
            kernel_store_id=first['kernel_store_id'], journal_incarnation_id=first['journal_incarnation_id'],
            deadline_at=time.monotonic() + 3)
        self.assertEqual(owner.state, 'open')
        owner.close(deadline_at=time.monotonic() + 3)

    def test_existing_binding_conflicts_and_legacy_are_not_rewritten(self):
        original = self.create()
        for change in ({'source_id': 'different'}, {'kernel_store_id': 'different'}):
            with self.subTest(change=change), self.assertRaises(SettlementBindingError):
                SettlementJournal.create_or_open_provenance(self.path, **(self.args | change))
        self.assertEqual(self.create(), original)
        legacy = self.root / 'legacy.sqlite3'
        SettlementJournal(legacy, source_id='source', kernel_path=self.db)
        with self.assertRaises(SettlementBindingError):
            SettlementJournal.create_or_open_provenance(legacy, **self.args)
        with contextlib.closing(sqlite3.connect(legacy)) as db, db:
            self.assertEqual(db.execute('SELECT version FROM settlement_meta').fetchone(), (4,))

    def test_reopen_recovers_hot_rollback_journal(self):
        original = self.create()
        code = r'''
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1], isolation_level=None)
db.execute('PRAGMA synchronous=FULL')
db.execute('PRAGMA cache_size=1')
db.execute('BEGIN IMMEDIATE')
db.execute("UPDATE settlement_intent_binding SET runtime_source_id='uncommitted'")
db.execute('CREATE TABLE crash_spill(data BLOB)')
for _ in range(32):
    db.execute('INSERT INTO crash_spill VALUES (zeroblob(16384))')
os._exit(0)
'''
        child = subprocess.run([sys.executable, '-c', code, str(self.path)],
                               timeout=10, capture_output=True, text=True)
        self.assertEqual(child.returncode, 0, child.stderr)
        # Cache spilling writes SQLite's rollback header before the abrupt exit.
        # Prove the journal needs recovery without altering the crash state.
        with contextlib.closing(sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True)) as db:
            with self.assertRaisesRegex(sqlite3.OperationalError, 'readonly database'):
                db.execute('SELECT name FROM sqlite_master').fetchall()
        self.assertEqual(self.create(), original)
        self.assertFalse(Path(str(self.path) + '-journal').exists())

    def test_new_journal_requires_empty_kernel_history(self):
        self.kernel._connection.execute(
            "INSERT INTO kernel_executions(execution_id,idempotency_key,registry_revision,command_json,"
            "state,attempt,redelivery_count,next_attempt_at,fence,revision,created_at,updated_at) "
            "VALUES('execution','key','registry','{}','queued',0,0,1,0,1,1,1)")
        with self.assertRaises(SettlementBindingError):
            self.create()
        self.assertFalse(self.path.exists())

    @unittest.skipUnless(os.name == 'posix', 'directory fsync applies on POSIX')
    def test_reopen_propagates_directory_sync_failure(self):
        first = self.create()
        fsync = os.fsync
        def fail_directory(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('directory sync failed')
            return fsync(fd)
        with patch('dispatcher_sdk.execution_kernel.settlement.os.fsync', side_effect=fail_directory):
            with self.assertRaisesRegex(OSError, 'directory sync failed'):
                self.create()
        self.assertEqual(self.create(), first)

    def test_interrupted_publication_recovers_after_process_exit(self):
        code = r'''
import os, sys
from unittest.mock import patch
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
real_link = os.link
def interrupt(src, dst, *args, **kwargs):
    if os.fspath(dst) != sys.argv[1]:
        return real_link(src, dst, *args, **kwargs)
    if sys.argv[4] == 'after':
        real_link(src, dst, *args, **kwargs)
    raise KeyboardInterrupt('interrupted publication')
try:
    with patch('dispatcher_sdk.execution_kernel.settlement.os.link', side_effect=interrupt):
        SettlementJournal.create_or_open_provenance(sys.argv[1], source_id='source',
            kernel_path=sys.argv[2], kernel_store_id=sys.argv[3], timeout_seconds=3)
except KeyboardInterrupt:
    os._exit(0)
os._exit(2)
'''
        env = dict(os.environ)
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (str(Path(__file__).resolve().parents[1] / 'src'), env.get('PYTHONPATH'))))
        for point in ('before', 'after'):
            with self.subTest(point=point):
                journal = self.root / f'{point}.sqlite3'
                result = subprocess.run([sys.executable, '-c', code, str(journal), str(self.db),
                                         self.args['kernel_store_id'], point], env=env, timeout=10,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(journal.exists(), point == 'after')
                synced_directories = []
                fsync = os.fsync
                def observe_fsync(fd):
                    info = os.fstat(fd)
                    if stat.S_ISDIR(info.st_mode):
                        synced_directories.append((info.st_dev, info.st_ino))
                    return fsync(fd)
                with patch('dispatcher_sdk.execution_kernel.settlement.os.fsync', side_effect=observe_fsync):
                    recovered = SettlementJournal.create_or_open_provenance(journal, **self.args)
                if os.name == 'posix':
                    directory = self.root.stat()
                    self.assertIn((directory.st_dev, directory.st_ino), synced_directories)
                self.assertEqual(SettlementJournal.create_or_open_provenance(journal, **self.args), recovered)


if __name__ == '__main__':
    unittest.main()
