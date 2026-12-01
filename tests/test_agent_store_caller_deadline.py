"""Caller admission deadlines do not change background store operations."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from dispatcher_sdk.agents.store import AgentStore


class AgentStoreCallerDeadlineTests(unittest.TestCase):
    def test_service_observations_read_committed_populated_snapshot(self):
        import sqlite3
        from dispatcher_sdk.agents.defaults import agent_defaults
        from dispatcher_sdk.agents.services import ServiceRegistry
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / 'agents.db')
            services = ServiceRegistry(store)
            store.services = services
            config = agent_defaults()
            config['lifetime'] = 'service'
            config['instance']['mode'] = 'fixed'
            row = store.accept('request', 'worker', 'v', config, 'input', 'prompt', session_key='A')
            expected = services.service_status('worker')
            self.assertEqual(len(expected['sessions']), 1)
            self.assertEqual(len(expected['instances']), 1)
            writer = sqlite3.connect(store.path)
            try:
                writer.execute('BEGIN IMMEDIATE')
                writer.execute('UPDATE agent_services SET accepting=0')
                for name, read, value in (
                    ('pending', lambda: services.pending(), [{'invocation_id': row['invocation_id'], 'state': 'queued'}]),
                    ('filtered', lambda: services.pending('worker'), [{'invocation_id': row['invocation_id'], 'state': 'queued'}]),
                    ('status', lambda: services.service_status('worker'), expected),
                    ('names', services.names, ['worker']),
                ):
                    with self.subTest(read=name), store._caller_control_deadline(time.monotonic() + .1):
                        self.assertEqual(read(), value)
                        self.assertTrue(writer.in_transaction)
            finally:
                writer.rollback()
                writer.close()

    def test_pending_control_observation_does_not_require_writer_admission(self):
        import sqlite3
        from dispatcher_sdk.agents.control_operations import ControlOperations
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / 'agents.db')
            controls = ControlOperations(store, None, None)
            writer = sqlite3.connect(store.path)
            try:
                writer.execute('BEGIN IMMEDIATE')
                with store._caller_control_deadline(time.monotonic() + .1):
                    self.assertEqual(controls.pending(), [])
                self.assertTrue(writer.in_transaction)
            finally:
                writer.rollback()
                writer.close()

    def test_invocation_observations_do_not_require_writer_admission(self):
        import sqlite3
        from dispatcher_sdk.agents.defaults import agent_defaults
        from dispatcher_sdk.agents.native_ownership import NativeOwnershipLedger
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / 'agents.db')
            row = store.accept('request', 'worker', 'v', agent_defaults(), 'input', 'prompt')
            native = NativeOwnershipLedger(store, Path(directory) / 'receipts')
            identity = dict(invocation_id=row['invocation_id'], execution_id='execution',
                            lease_id='lease', attempt=1, fence=1, effect_id='effect', deadline=row['deadline'])
            operation = native.prepare(identity)
            expected = [{'operation_id': operation['operation_id'], **identity,
                         'state': 'prepared', 'receipt': None}]
            writer = sqlite3.connect(store.path)
            try:
                writer.execute('BEGIN IMMEDIATE')
                for name, read, value in (
                    ('get', lambda: store.get(row['invocation_id']), row),
                    ('run_rows', lambda: store.run_rows(row['run_id']), [row]),
                    ('native.get', lambda: native.get(operation['operation_id']), expected[0]),
                    ('native.for_invocation', lambda: native.for_invocation(row['invocation_id']), expected),
                ):
                    with self.subTest(read=name), store._caller_control_deadline(time.monotonic() + .1):
                        self.assertEqual(read(), value)
                        self.assertTrue(writer.in_transaction)
            finally:
                writer.rollback()
                writer.close()

    def test_pending_read_waits_for_exclusive_writer_with_original_cutoff(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / 'agents.db')
            writer = sqlite3.connect(store.path, isolation_level=None)
            results, errors = [], []
            started = threading.Event()
            def read():
                try:
                    with store._caller_control_deadline(time.monotonic() + .5):
                        started.set()
                        results.append(store.pending())
                except BaseException as error:
                    errors.append(error)
            worker = threading.Thread(target=read)
            try:
                # Under WAL, an un-exclusived BEGIN IMMEDIATE/EXCLUSIVE does not
                # block readers; close idle pooled handles first so
                # PRAGMA locking_mode=EXCLUSIVE + write holds the genuine WAL
                # exclusive lock until released back to NORMAL.
                store._pool.close_idle()
                writer.execute('PRAGMA locking_mode=EXCLUSIVE')
                writer.execute('BEGIN IMMEDIATE')
                writer.execute('DELETE FROM agent_configs WHERE 0')
                worker.start()
                self.assertTrue(started.wait(1))
                time.sleep(.03)
                self.assertTrue(worker.is_alive())
                writer.rollback()
                writer.close()
                worker.join(1)
                self.assertFalse(worker.is_alive())
                self.assertEqual(errors, [])
                self.assertEqual(results, [[]])
            finally:
                try:
                    if writer.in_transaction:
                        writer.rollback()
                except sqlite3.ProgrammingError:
                    pass
                writer.close()
                if worker.ident is not None:
                    worker.join(1)

    def test_pending_read_does_not_wait_for_uncommitted_writer(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / 'agents.db')
            writer = sqlite3.connect(store.path)
            try:
                writer.execute('BEGIN IMMEDIATE')
                writer.execute("INSERT INTO agent_configs VALUES('uncommitted','{}',0)")
                with store._caller_control_deadline(time.monotonic() + .1):
                    self.assertEqual(store.pending(), [])
                    self.assertIsNone(store.plan('missing'))
                    self.assertEqual(store.open_plans(), [])
                self.assertTrue(writer.in_transaction)
            finally:
                writer.rollback()
                writer.close()
            with self.assertRaises(sqlite3.OperationalError):
                with store.transaction(_read_only=True) as db:
                    db.execute("INSERT INTO agent_configs VALUES('forbidden','{}',0)")

    def test_earliest_nested_deadline_and_exception_restoration(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / 'agents.db')
            with store._caller_control_deadline(time.monotonic() - 1):
                with store._caller_control_deadline(time.monotonic() + 10):
                    with self.assertRaises(TimeoutError):
                        store.config({'expired': True})
            version = store.config({'valid': True})
            self.assertTrue(version)

    def test_expiry_before_commit_rolls_back_and_store_remains_usable(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / 'agents.db')
            with store._caller_control_deadline(time.monotonic() + .03):
                with self.assertRaises(TimeoutError):
                    with store.transaction() as db:
                        db.execute("INSERT INTO agent_configs VALUES('expired','{}',0)")
                        time.sleep(.04)
            with store.transaction() as db:
                self.assertIsNone(db.execute("SELECT version FROM agent_configs WHERE version='expired'").fetchone())
            self.assertTrue(store.config({'after': True}))

    def test_other_thread_and_store_do_not_inherit_cutoff(self):
        with tempfile.TemporaryDirectory() as directory:
            one = AgentStore(Path(directory) / 'one.db')
            two = AgentStore(Path(directory) / 'two.db')
            result = []
            with one._caller_control_deadline(time.monotonic() - 1):
                self.assertTrue(two.config({}))
                def worker():
                    try:
                        result.append(one.config({}))
                    except BaseException as error:
                        result.append(error)
                thread = threading.Thread(target=worker)
                thread.start()
                thread.join(2)
                self.assertFalse(thread.is_alive())
            self.assertEqual(len(result), 1)
            self.assertIsInstance(result[0], str)

    def test_reader_blocked_commit_uses_original_cutoff_without_replaying_body(self):
        import sqlite3
        from unittest.mock import patch
        from dispatcher_sdk.execution_kernel.host import RuntimeHost
        from tests.test_agent_root_commit_attempt_identity import _Runtime, _Bridge
        for gated in (False, True):
            for expire in (False, True):
                # 1) Genuine WAL writer contention: external BEGIN IMMEDIATE blocks writer admission.
                with self.subTest(mode='wal_writer', gated=gated, expire=expire), tempfile.TemporaryDirectory() as directory:
                    store = AgentStore(Path(directory) / 'agents.db')
                    host = RuntimeHost(_Runtime(), _Bridge())
                    external = sqlite3.connect(store.path, isolation_level=None, check_same_thread=False)
                    external.execute('BEGIN IMMEDIATE')
                    release = threading.Event()
                    released = threading.Event()
                    def release_external():
                        if not expire:
                            time.sleep(.03)
                        else:
                            release.wait(2)
                        external.rollback()
                        released.set()
                    thread = threading.Thread(target=release_external)
                    thread.start()
                    bodies = []
                    options = {'_commit_gate': host, '_commit_identity': ('test',)} if gated else {}
                    try:
                        def transaction():
                            with store._caller_control_deadline(time.monotonic() + (.03 if expire else 1)):
                                with store.transaction(**options) as db:
                                    bodies.append(True)
                                    db.execute("INSERT INTO agent_configs VALUES('test','{}',0)")
                        if expire:
                            with self.assertRaises(TimeoutError):
                                transaction()
                            self.assertEqual(bodies, [])
                        else:
                            transaction()
                            self.assertEqual(bodies, [True])
                        self.assertEqual(host._root_commit_unknown, set())
                        self.assertEqual(host._root_commit_owners, {})
                    finally:
                        release.set()
                        thread.join(2)
                        external.close()
                    self.assertTrue(released.is_set())
                    with store.transaction() as db:
                        count = db.execute("SELECT count(*) FROM agent_configs WHERE version='test'").fetchone()[0]
                        self.assertEqual(count, 0 if expire else 1)

                # 2) Contended commit retry uses the original cutoff without replaying the body.
                with self.subTest(mode='commit_retry', gated=gated, expire=expire), tempfile.TemporaryDirectory() as directory:
                    store = AgentStore(Path(directory) / 'agents.db')
                    host = RuntimeHost(_Runtime(), _Bridge())
                    release = threading.Event()
                    released = threading.Event()
                    def release_commit():
                        release.wait(2)
                        if not expire:
                            time.sleep(.03)
                        released.set()
                    thread = threading.Thread(target=release_commit)
                    thread.start()
                    real_connect = sqlite3.connect

                    class _BusyCommitConnection:
                        def __init__(self, conn):
                            self._conn = conn
                        def __getattr__(self, name):
                            return getattr(self._conn, name)
                        @property
                        def in_transaction(self):
                            return self._conn.in_transaction
                        @property
                        def row_factory(self):
                            return self._conn.row_factory
                        @row_factory.setter
                        def row_factory(self, value):
                            self._conn.row_factory = value
                        def commit(self):
                            if not released.is_set():
                                raise sqlite3.OperationalError('database is locked')
                            return self._conn.commit()

                    def busy_connect(*args, **kwargs):
                        return _BusyCommitConnection(real_connect(*args, **kwargs))

                    bodies = []
                    options = {'_commit_gate': host, '_commit_identity': ('test',)} if gated else {}
                    try:
                        def transaction():
                            with patch('dispatcher_sdk.agents.store.sqlite3.connect', side_effect=busy_connect):
                                with store._caller_control_deadline(time.monotonic() + (.03 if expire else 1)):
                                    with store.transaction(**options) as db:
                                        bodies.append(True)
                                        db.execute("INSERT INTO agent_configs VALUES('test','{}',0)")
                                        if not expire:
                                            release.set()
                        if expire:
                            with self.assertRaises(TimeoutError):
                                transaction()
                        else:
                            transaction()
                        self.assertEqual(bodies, [True])
                        self.assertEqual(host._root_commit_unknown, set())
                        self.assertEqual(host._root_commit_owners, {})
                    finally:
                        release.set()
                        thread.join(2)
                    self.assertTrue(released.is_set())
                    with store.transaction() as db:
                        count = db.execute("SELECT count(*) FROM agent_configs WHERE version='test'").fetchone()[0]
                        self.assertEqual(count, 0 if expire else 1)
