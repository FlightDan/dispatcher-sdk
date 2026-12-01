"""Legacy copy failures retain SQLite owners and their exact destination."""
import contextlib
import os
import sqlite3
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import settlement as module
from dispatcher_sdk.execution_kernel.settlement import SettlementBindingError, SettlementJournal
from dispatcher_sdk.maintenance import MaintenanceBusyError, maintenance_lease, storage_participant


def is_staging(path):
    return path is not None and Path(path).name == 'journal.sqlite3' and Path(path).parent.name.startswith('.settlement-legacy-')


class LegacyCopyOwnershipTests(unittest.TestCase):
    def setUp(self):
        self.owner_start = len(module._UNKNOWN_INTENT_STORAGE_OWNERS)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(self.release_retained_public_locks)
        self.root = Path(self.temp.name).resolve()
        self.kernel = self.root / 'kernel.db'

    def release_retained_public_locks(self):
        retained = module._UNKNOWN_INTENT_STORAGE_OWNERS[self.owner_start:]
        for _, owner in retained:
            if isinstance(owner, int):
                module._unlock(owner)
                os.close(owner)
        module._UNKNOWN_INTENT_STORAGE_OWNERS[self.owner_start:] = [
            entry for entry in retained if not isinstance(entry[1], int)]

    def fixture(self, version):
        source = self.root / f'v{version}.db'
        destination = self.root / f'destination{version}.db'
        with contextlib.closing(sqlite3.connect(source)) as db, db:
            for sql in module._SCHEMA if version == 3 else module._SCHEMA[:-1]:
                db.execute(sql.replace('CHECK(version=2)', f'CHECK(version={version})'))
            db.execute('INSERT INTO settlement_meta VALUES(1,?,?,?)',
                       (version, 'source', str(self.kernel.resolve())))
            if version == 3:
                db.execute('INSERT INTO settlement_recovery_cursor VALUES(1,NULL)')
        method = getattr(SettlementJournal, f'upgrade_v{version}_copy')
        return source, destination, lambda: method(source, destination, source_id='source', kernel_path=self.kernel, timeout_seconds=5 if os.name == 'nt' else 1)

    def test_unknown_destination_close_preserves_live_connection_and_file(self):
        for version in (2, 3):
            with self.subTest(version=version):
                source, destination, upgrade = self.fixture(version)
                original = module._ParticipatingConnection.close
                failure = OSError('injected unconfirmed destination close')
                def close(connection):
                    if is_staging(getattr(connection, '_intent_owner_path', None)):
                        raise failure
                    return original(connection)
                before = len(module._UNKNOWN_INTENT_STORAGE_OWNERS)
                try:
                    with patch.object(module._ParticipatingConnection, 'close', close):
                        with self.assertRaises(OSError) as raised:
                            upgrade()
                    self.assertIs(raised.exception, failure)
                    self.assertFalse(destination.exists())
                    staging_file = Path(failure.settlement_staging_path) / 'journal.sqlite3'
                    self.assertTrue(staging_file.exists())
                    self.assertIsInstance(failure.settlement_cleanup_error, module.SettlementBusyError)
                    self.assertEqual(failure.settlement_destination_path, str(destination))
                    retained = module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]
                    connections = [owner for path, owner in retained
                                   if path == str(staging_file) and isinstance(owner, sqlite3.Connection)]
                    self.assertEqual(len(connections), 1)
                    self.assertEqual(connections[0].execute('SELECT 1').fetchone()[0], 1)
                    with self.assertRaises(MaintenanceBusyError):
                        with maintenance_lease(staging_file, 'other', 'verify', timeout=0): pass
                    with contextlib.closing(sqlite3.connect(source)) as db, db:
                        self.assertEqual(db.execute('SELECT version FROM settlement_meta').fetchone()[0], version)
                finally:
                    retained = module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]
                    for _, owner in retained:
                        if isinstance(owner, sqlite3.Connection):
                            original(owner)
                    for _, owner in retained:
                        if not isinstance(owner, sqlite3.Connection):
                            owner.__exit__(None, None, None)
                    del module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]

    @unittest.skipUnless(os.path.isdir('/proc/self/fd'), 'requires descriptor inspection')
    def test_destination_identity_failure_reports_retained_path(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                original = os.fstat
                def fstat(fd):
                    if is_staging(os.readlink(f'/proc/self/fd/{fd}')):
                        raise OSError('injected identity failure')
                    return original(fd)
                with patch.object(module.os, 'fstat', fstat):
                    with self.assertRaises(OSError) as raised: upgrade()
                self.assertFalse(destination.exists())
                self.assertTrue((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())
                self.assertIsInstance(raised.exception.settlement_cleanup_error, module.SettlementBusyError)

    def test_success_and_confirmed_failure_cleanup(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                original = SettlementJournal._validate
                def fail_target(journal, connection):
                    value = original(journal, connection)
                    if is_staging(journal.path) and value == version + 1:
                        raise SettlementBindingError('injected validation failure')
                    return value
                with patch.object(SettlementJournal, '_validate', fail_target):
                    with self.assertRaisesRegex(SettlementBindingError, 'injected'):
                        upgrade()
                self.assertFalse(destination.exists())
                self.assertFalse(any((directory / 'journal.sqlite3').exists()
                                     for directory in self.root.glob('.settlement-legacy-*')))
                journal = upgrade()
                with contextlib.closing(sqlite3.connect(destination)) as db, db:
                    self.assertEqual(db.execute('SELECT version FROM settlement_meta').fetchone()[0], version + 1)
                self.assertEqual(journal.path, str(destination))

    @unittest.skipUnless(os.name == 'posix', 'replacement of an open SQLite file requires POSIX')
    def test_replaced_destination_is_not_removed(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                replacement = self.root / f'replacement{version}'
                replacement.write_bytes(b'other owner')
                original = SettlementJournal._validate
                def replace_target(journal, connection):
                    value = original(journal, connection)
                    if is_staging(journal.path) and value == version + 1:
                        os.replace(replacement, destination)
                        raise SettlementBindingError('destination replaced')
                    return value
                with patch.object(SettlementJournal, '_validate', replace_target):
                    with self.assertRaises(SettlementBindingError) as raised:
                        upgrade()
                self.assertEqual(destination.read_bytes(), b'other owner')
                self.assertFalse((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())

    def test_competing_participant_cannot_enter_during_copy(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                original = SettlementJournal._validate
                def hold_and_fail(journal, connection):
                    value = original(journal, connection)
                    if is_staging(journal.path) and value == version + 1:
                        with self.assertRaises(MaintenanceBusyError):
                            with storage_participant(journal.path): pass
                        raise SettlementBindingError('injected with active participant')
                    return value
                before = len(module._UNKNOWN_INTENT_STORAGE_OWNERS)
                try:
                    with patch.object(SettlementJournal, '_validate', hold_and_fail):
                        with self.assertRaises(SettlementBindingError) as raised:
                            upgrade()
                    self.assertFalse(destination.exists())
                finally:
                    del module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]

    def test_interrupted_participant_entry_retains_exact_owner(self):
        for version in (2, 3):
            for owner_kind in ('source', 'destination'):
                with self.subTest(version=version, owner=owner_kind):
                    # Each combination needs fresh paths.
                    with tempfile.TemporaryDirectory() as directory:
                        self.root = Path(directory).resolve()
                        self.kernel = self.root / 'kernel.db'
                        source, destination, upgrade = self.fixture(version)
                        observed = []
                        original = module.storage_participant
                        class InterruptedEntry:
                            def __init__(self, inner): self.inner = inner
                            def __enter__(self):
                                self.inner.__enter__()
                                raise KeyboardInterrupt('injected after lock acquisition')
                            def __exit__(self, *args): return self.inner.__exit__(*args)
                        def participant(path, **kwargs):
                            inner = original(path, **kwargs)
                            if (path == str(source) if owner_kind == 'source' else is_staging(path)):
                                owner = InterruptedEntry(inner)
                                observed.append(owner)
                                return owner
                            return inner
                        before = len(module._UNKNOWN_INTENT_STORAGE_OWNERS)
                        try:
                            with patch.object(module, 'storage_participant', participant):
                                with self.assertRaises(KeyboardInterrupt): upgrade()
                            path = source if owner_kind == 'source' else Path(observed[0].inner.gen.gi_frame.f_locals['database_path'])
                            self.assertTrue(path.exists())
                            self.assertTrue(any(p == str(path) and o is observed[0]
                                                for p, o in module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]))
                            with self.assertRaises(MaintenanceBusyError):
                                with maintenance_lease(path, 'test', 'verify', timeout=0): pass
                        finally:
                            for owner in observed:
                                owner.__exit__(None, None, None)
                            for _, owner in module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]:
                                if owner not in observed:
                                    owner.__exit__(None, None, None)
                            del module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]

    def test_public_replacement_before_stage_open_is_not_overwritten(self):
        for version in (2, 3):
            for cooperative in (True, False):
                with self.subTest(version=version, cooperative=cooperative), tempfile.TemporaryDirectory() as directory:
                    self.root = Path(directory).resolve()
                    self.kernel = self.root / 'kernel.db'
                    _, destination, upgrade = self.fixture(version)
                    other = self.root / 'other.db'
                    with contextlib.closing(sqlite3.connect(other)) as db, db:
                        db.execute('CREATE TABLE important(value TEXT)')
                        db.execute("INSERT INTO important VALUES('retained')")
                    original = module._open_intent_connection
                    injected = []
                    def opening(path, mode, deadline, **kwargs):
                        if is_staging(path) and not injected:
                            injected.append(True)
                            if cooperative:
                                destination.touch()
                                with self.assertRaises(MaintenanceBusyError):
                                    with maintenance_lease(destination, 'other', 'replace', timeout=0):
                                        os.replace(other, destination)
                            else:
                                os.replace(other, destination)
                        return original(path, mode, deadline, **kwargs)
                    with patch.object(module, '_open_intent_connection', opening):
                        with self.assertRaises(FileExistsError): upgrade()
                    with contextlib.closing(sqlite3.connect(other if cooperative else destination)) as db, db:
                        self.assertEqual(db.execute('SELECT value FROM important').fetchone()[0], 'retained')

    def test_source_close_error_does_not_mask_destination_close_error(self):
        for version in (2, 3):
            with self.subTest(version=version):
                source, destination, upgrade = self.fixture(version)
                original = module._ParticipatingConnection.close
                destination_failure = OSError('destination close')
                source_failure = OSError('source close')
                target_failed = []
                def close(connection):
                    path = getattr(connection, '_intent_owner_path', None)
                    if is_staging(path):
                        target_failed.append(True)
                        raise destination_failure
                    if path == str(source) and target_failed:
                        raise source_failure
                    return original(connection)
                before = len(module._UNKNOWN_INTENT_STORAGE_OWNERS)
                try:
                    with patch.object(module._ParticipatingConnection, 'close', close):
                        with self.assertRaises(OSError) as raised: upgrade()
                    self.assertIs(raised.exception, destination_failure)
                    self.assertIs(destination_failure.settlement_source_close_error, source_failure)
                    self.assertFalse(destination.exists())
                    self.assertTrue(Path(destination_failure.settlement_staging_path).exists())
                finally:
                    retained = module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]
                    for _, owner in retained:
                        if isinstance(owner, sqlite3.Connection): original(owner)
                    for _, owner in retained:
                        if not isinstance(owner, sqlite3.Connection): owner.__exit__(None, None, None)
                    del module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]

    def test_atomic_publish_does_not_replace_late_destination(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                other = self.root / f'other{version}.db'
                with contextlib.closing(sqlite3.connect(other)) as db, db:
                    db.execute('CREATE TABLE important(value TEXT)')
                    db.execute("INSERT INTO important VALUES('retained')")
                link = os.link
                def competing_link(source, target, *args, **kwargs):
                    if str(target) == str(destination):
                        os.replace(other, destination)
                    return link(source, target, *args, **kwargs)
                with patch.object(module.os, 'link', competing_link):
                    with self.assertRaises(FileExistsError) as raised: upgrade()
                with contextlib.closing(sqlite3.connect(destination)) as db, db:
                    self.assertEqual(db.execute('SELECT value FROM important').fetchone()[0], 'retained')
                self.assertTrue(Path(raised.exception.settlement_staging_path).exists())

    def test_unsupported_hard_link_fails_closed(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                link = os.link
                def unsupported(source, target, *args, **kwargs):
                    if str(target) == str(destination):
                        raise OSError('hard links unsupported')
                    return link(source, target, *args, **kwargs)
                with patch.object(module.os, 'link', unsupported):
                    with self.assertRaisesRegex(OSError, 'unsupported') as raised: upgrade()
                self.assertFalse(destination.exists())
                self.assertTrue((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())

    def test_interrupted_publication_retains_both_names(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                link = os.link
                def interrupted(source, target, *args, **kwargs):
                    link(source, target, *args, **kwargs)
                    if str(target) == str(destination):
                        raise KeyboardInterrupt('after publish')
                with patch.object(module.os, 'link', interrupted):
                    with self.assertRaises(KeyboardInterrupt) as raised: upgrade()
                self.assertTrue(destination.exists())
                self.assertTrue((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())
                with contextlib.closing(sqlite3.connect(destination)) as db, db:
                    self.assertEqual(db.execute('SELECT version FROM settlement_meta').fetchone()[0], version + 1)

    def test_destination_sidecar_blocks_publication(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                sidecar = Path(str(destination) + '-wal')
                sidecar.write_bytes(b'other owner')
                with self.assertRaises(FileExistsError): upgrade()
                self.assertFalse(destination.exists())
                self.assertEqual(sidecar.read_bytes(), b'other owner')

    @unittest.skipUnless(os.name == 'posix', 'directory fsync is POSIX-specific')
    def test_directory_sync_failure_preserves_published_and_staged_copy(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                sync = os.fsync
                def fail_directory(fd):
                    if destination.exists() and stat.S_ISDIR(os.fstat(fd).st_mode):
                        raise OSError('directory fsync failed')
                    return sync(fd)
                with patch.object(module.os, 'fsync', fail_directory):
                    with self.assertRaisesRegex(OSError, 'directory fsync failed') as raised: upgrade()
                self.assertTrue(destination.exists())
                self.assertTrue((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())

    def test_public_participant_cannot_create_sidecar_at_publication(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                link = os.link
                attempted = []
                def competing(source, target, *args, **kwargs):
                    if str(target) == str(destination):
                        attempted.append(True)
                        with self.assertRaises(MaintenanceBusyError):
                            with storage_participant(destination):
                                Path(str(destination) + '-wal').touch()
                    return link(source, target, *args, **kwargs)
                with patch.object(module.os, 'link', competing): upgrade()
                self.assertTrue(attempted)
                self.assertTrue(destination.exists())
                self.assertFalse(Path(str(destination) + '-wal').exists())

    def test_public_maintenance_lease_cannot_create_sidecar_at_publication(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                link = os.link
                def competing(source, target, *args, **kwargs):
                    if str(target) == str(destination):
                        destination.write_bytes(b'other owner')
                        with self.assertRaises(MaintenanceBusyError):
                            with maintenance_lease(destination, 'other', 'replace', timeout=0):
                                Path(str(destination) + '-wal').touch()
                    return link(source, target, *args, **kwargs)
                with patch.object(module.os, 'link', competing):
                    with self.assertRaises(FileExistsError) as raised: upgrade()
                self.assertEqual(destination.read_bytes(), b'other owner')
                self.assertFalse(Path(str(destination) + '-wal').exists())
                self.assertTrue(raised.exception.settlement_public_lock_retained)

    def test_sidecar_appearing_after_publication_retains_public_lock(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                link = os.link
                def inject(source, target, *args, **kwargs):
                    link(source, target, *args, **kwargs)
                    if str(target) == str(destination):
                        Path(str(destination) + '-wal').write_bytes(b'other owner')
                with patch.object(module.os, 'link', inject):
                    with self.assertRaises(module.SettlementBusyError) as raised: upgrade()
                self.assertTrue(destination.exists())
                self.assertEqual(Path(str(destination) + '-wal').read_bytes(), b'other owner')
                self.assertTrue(raised.exception.settlement_public_lock_retained)
                self.assertTrue((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())
                with self.assertRaises(MaintenanceBusyError):
                    with maintenance_lease(destination, 'other', 'verify', timeout=0): pass

    def test_interrupted_public_lock_acquisition_retains_descriptor(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                acquire = module._acquire
                def interrupted(fd, **kwargs):
                    acquire(fd, **kwargs)
                    if kwargs['path'] == module._coordination_paths(destination)[1]:
                        raise KeyboardInterrupt('after public lock acquisition')
                before = len(module._UNKNOWN_INTENT_STORAGE_OWNERS)
                with patch.object(module, '_acquire', interrupted):
                    with self.assertRaises(KeyboardInterrupt) as raised: upgrade()
                self.assertTrue((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())
                owners = module._UNKNOWN_INTENT_STORAGE_OWNERS[before:]
                self.assertEqual(len(owners), 1)
                self.assertEqual(owners[0][0], str(destination))
                self.assertIsInstance(owners[0][1], int)
                with self.assertRaises(MaintenanceBusyError):
                    with storage_participant(destination): pass

    def test_known_public_lock_conflict_cleans_stage_and_reports_path(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                with storage_participant(destination):
                    with self.assertRaises(MaintenanceBusyError) as raised: upgrade()
                self.assertFalse((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())
                self.assertEqual(raised.exception.settlement_destination_path, str(destination))
                self.assertFalse(any((directory / 'journal.sqlite3').exists()
                                     for directory in self.root.glob('.settlement-legacy-*')))

    def test_cleanup_failure_preserves_primary_and_stage(self):
        for version in (2, 3):
            with self.subTest(version=version):
                _, destination, upgrade = self.fixture(version)
                validate = SettlementJournal._validate
                unlink = os.unlink
                def fail_validation(journal, connection):
                    result = validate(journal, connection)
                    if is_staging(journal.path) and result == version + 1:
                        raise SettlementBindingError('original validation failure')
                    return result
                def fail_unlink(path, *args, **kwargs):
                    if is_staging(str(path)):
                        raise OSError('stage cleanup failed')
                    return unlink(path, *args, **kwargs)
                with patch.object(SettlementJournal, '_validate', fail_validation), \
                     patch.object(module.os, 'unlink', fail_unlink):
                    with self.assertRaisesRegex(SettlementBindingError, 'original validation') as raised:
                        upgrade()
                self.assertFalse(destination.exists())
                self.assertIsInstance(raised.exception.settlement_cleanup_error, OSError)
                self.assertTrue((Path(raised.exception.settlement_staging_path) / 'journal.sqlite3').exists())

    def test_stage_participant_keeps_lock_names_after_database_cleanup(self):
        for version in (2, 3):
            for fail in (False, True):
                with self.subTest(version=version, fail=fail), tempfile.TemporaryDirectory() as directory:
                    self.root = Path(directory)
                    self.kernel = self.root / 'kernel.db'
                    _, destination, upgrade = self.fixture(version)
                    finish = module._finish_legacy_staging
                    validate = SettlementJournal._validate
                    observed = []
                    def pause_with_participant(staging, path, identity):
                        self.assertFalse(Path(path).exists())
                        lock = module._coordination_paths(path)[1]
                        anchor = Path(path + module._LOCK_ANCHOR_SUFFIX)
                        with storage_participant(path):
                            self.assertTrue(lock.exists())
                            self.assertTrue(anchor.exists())
                            finish(staging, path, identity)
                            self.assertTrue(lock.exists())
                            self.assertTrue(anchor.exists())
                            with self.assertRaises(MaintenanceBusyError):
                                with storage_participant(path, timeout=0):
                                    # Shared participation is allowed; check
                                    # exclusive contention using the OS lock.
                                    fd = module._open_lock_file(lock)
                                    try:
                                        module._acquire(fd, exclusive=True, timeout=0, path=lock)
                                    finally:
                                        os.close(fd)
                            observed.append(True)
                    def fail_validation(journal, connection):
                        value = validate(journal, connection)
                        if fail and is_staging(journal.path) and value == version + 1:
                            raise SettlementBindingError('injected validation')
                        return value
                    with patch.object(module, '_finish_legacy_staging', pause_with_participant), \
                         patch.object(SettlementJournal, '_validate', fail_validation):
                        if fail:
                            with self.assertRaises(SettlementBindingError): upgrade()
                        else:
                            upgrade()
                    self.assertEqual(observed, [True])
                    self.assertEqual(destination.exists(), not fail)


if __name__ == '__main__':
    unittest.main()
