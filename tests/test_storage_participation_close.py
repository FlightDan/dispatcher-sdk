"""Receipt ownership and close ordering for participating connections."""
import contextlib

import gc
import inspect
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import threading
import unittest
import weakref
from unittest.mock import patch

import dispatcher_sdk.storage_connection as storage_connection
from dispatcher_sdk.maintenance import MaintenanceBusyError, maintenance_lease
from dispatcher_sdk.storage_connection import (
    _ParticipatingConnection,
    _UNKNOWN_PARTICIPATION_EXITS,
    connect,
)

# Preserve the real test owner and its directory if close is unconfirmed.
_UNCONFIRMED_TEST_CONNECTIONS = {}


class FakeReceipt:
    def __init__(self, error=None):
        self.error = error
        self.calls = 0
        self.connection = None
        self.sqlite_was_closed = False

    def __exit__(self, *args):
        self.calls += 1
        try:
            self.connection().execute("SELECT 1")
        except sqlite3.ProgrammingError:
            self.sqlite_was_closed = True
        if self.error is not None:
            raise self.error


class ParticipationCloseTests(unittest.TestCase):
    def make_connection(self, error=None):
        connection = sqlite3.connect(":memory:", factory=_ParticipatingConnection)
        receipt = FakeReceipt(error)
        receipt.connection = weakref.ref(connection)
        connection._participation = receipt
        self.addCleanup(_UNKNOWN_PARTICIPATION_EXITS.pop, id(connection), None)
        return connection, receipt

    def test_successful_exit_is_once_and_after_sqlite_close(self):
        connection, receipt = self.make_connection()
        connection.close()
        connection.close()
        self.assertEqual(receipt.calls, 1)
        self.assertTrue(receipt.sqlite_was_closed)
        self.assertIsNone(connection._participation)
        self.assertEqual(connection._participation_exit_state, "confirmed_exit")

    def test_failed_exit_retains_receipt_and_never_retries(self):
        connection, receipt = self.make_connection(RuntimeError("exit failed"))
        key = id(connection)
        with self.assertRaisesRegex(RuntimeError, "exit failed"):
            connection.close()
        self.assertTrue(receipt.sqlite_was_closed)
        self.assertIs(connection._participation, receipt)
        self.assertEqual(connection._participation_exit_state, "unknown")
        with self.assertRaisesRegex(RuntimeError, "outcome is unknown"):
            connection.close()
        connection.__del__()
        self.assertEqual(receipt.calls, 1)
        connection_ref, receipt_ref = weakref.ref(connection), weakref.ref(receipt)
        del connection, receipt
        gc.collect()
        self.assertIs(connection_ref(), _UNKNOWN_PARTICIPATION_EXITS[key])
        self.assertIs(connection_ref()._participation, receipt_ref())
        # Fake receipt owns no real maintenance resource. Resolve only this
        # test object explicitly, without retrying its exit.
        owner = _UNKNOWN_PARTICIPATION_EXITS.pop(key)
        owner._participation_exit_state = "confirmed_exit"
        owner._participation = None
        del owner
        gc.collect()
        self.assertIsNone(connection_ref())
        self.assertIsNone(receipt_ref())

    def test_interrupted_exit_is_not_retried(self):
        connection, receipt = self.make_connection(KeyboardInterrupt("interrupted"))
        with self.assertRaises(KeyboardInterrupt):
            connection.close()
        with self.assertRaisesRegex(RuntimeError, "outcome is unknown"):
            connection.close()
        self.assertEqual(receipt.calls, 1)
        self.assertIs(_UNKNOWN_PARTICIPATION_EXITS[id(connection)], connection)
        # Fake receipt only; avoid retaining it after this test.
        _UNKNOWN_PARTICIPATION_EXITS.pop(id(connection))
        connection._participation_exit_state = "confirmed_exit"
        connection._participation = None

    def test_interrupted_confirmed_exit_finishes_bookkeeping_on_retry(self):
        lines, start = inspect.getsourcelines(_ParticipatingConnection._close_participation)
        confirmation = next(index for index, line in enumerate(lines)
                            if 'self._participation.__exit__' in line)
        targets = [start + index for index, line in enumerate(lines)
                   if index > confirmation and line.strip() in (
                       'self._participation = None',
                       '_UNKNOWN_PARTICIPATION_EXITS.pop(id(self), None)')]
        # Interrupt each bookkeeping step after confirmed_exit was recorded.
        self.assertEqual(len(targets), 2)
        for target in targets:
            with self.subTest(target=target):
                connection, receipt = self.make_connection()
                key = id(connection)
                def interrupt(frame, event, arg):
                    if (frame.f_code is _ParticipatingConnection._close_participation.__code__
                            and event == 'line' and frame.f_lineno == target):
                        sys.settrace(None)
                        raise KeyboardInterrupt('after confirmed exit')
                    return interrupt
                try:
                    sys.settrace(interrupt)
                    with self.assertRaises(KeyboardInterrupt):
                        connection.close()
                finally:
                    sys.settrace(None)
                self.assertEqual(connection._participation_exit_state, 'confirmed_exit')
                self.assertIs(_UNKNOWN_PARTICIPATION_EXITS[key], connection)
                connection.close()
                self.assertNotIn(key, _UNKNOWN_PARTICIPATION_EXITS)
                self.assertIsNone(connection._participation)
                self.assertEqual(receipt.calls, 1)

    def test_reentrant_close_after_confirmed_exit_is_idempotent(self):
        connection, receipt = self.make_connection()
        lines, start = inspect.getsourcelines(_ParticipatingConnection._close_participation)
        targets = [start + index for index, line in enumerate(lines)
                   if line.strip() == '_UNKNOWN_PARTICIPATION_EXITS.pop(id(self), None)']
        self.assertEqual(len(targets), 1)
        entered = []

        def reenter(frame, event, arg):
            if (frame.f_code is _ParticipatingConnection._close_participation.__code__
                    and event == 'line' and frame.f_lineno == targets[-1]):
                sys.settrace(None)
                connection.close()
                entered.append(True)
            return reenter

        try:
            sys.settrace(reenter)
            connection.close()
        finally:
            sys.settrace(None)
        self.assertEqual(entered, [True])
        self.assertEqual(receipt.calls, 1)
        self.assertNotIn(id(connection), _UNKNOWN_PARTICIPATION_EXITS)
        self.assertIsNone(connection._participation)

    def test_interruption_before_exit_confirmation_stays_unknown(self):
        connection, receipt = self.make_connection()
        lines, start = inspect.getsourcelines(_ParticipatingConnection._close_participation)
        target = next(start + index for index, line in enumerate(lines)
                      if line.strip() == 'self._participation_exit_state = "confirmed_exit"'
                      and index > next(i for i, item in enumerate(lines)
                                       if 'self._participation.__exit__' in item))
        def interrupt(frame, event, arg):
            if (frame.f_code is _ParticipatingConnection._close_participation.__code__
                    and event == 'line' and frame.f_lineno == target):
                sys.settrace(None)
                raise KeyboardInterrupt('before confirmation')
            return interrupt
        try:
            sys.settrace(interrupt)
            with self.assertRaises(KeyboardInterrupt):
                connection.close()
        finally:
            sys.settrace(None)
        self.assertEqual(connection._participation_exit_state, 'unknown')
        self.assertIs(_UNKNOWN_PARTICIPATION_EXITS[id(connection)], connection)
        with self.assertRaisesRegex(RuntimeError, 'outcome is unknown'):
            connection.close()
        self.assertEqual(receipt.calls, 1)
        # The fake receipt owns no OS resource.
        _UNKNOWN_PARTICIPATION_EXITS.pop(id(connection))
        connection._participation_exit_state = 'confirmed_exit'
        connection._participation = None

    def test_reentrant_close_during_exit_handoff_does_not_corrupt_owner(self):
        lines, start = inspect.getsourcelines(_ParticipatingConnection._close_participation)
        targets = [start + i for i, line in enumerate(lines) if line.strip() in (
            '_UNKNOWN_PARTICIPATION_EXITS[id(self)] = self',
            'self._participation_exit_state = "unknown"')]
        self.assertEqual(len(targets), 2)
        for target in targets:
            with self.subTest(target=target):
                connection, receipt = self.make_connection()
                nested = []
                def reenter(frame, event, arg):
                    if (frame.f_code is _ParticipatingConnection._close_participation.__code__
                            and event == 'line' and frame.f_lineno == target):
                        sys.settrace(None)
                        with self.assertRaisesRegex(RuntimeError, 'already in progress'):
                            connection.close()
                        nested.append(True)
                    return reenter
                try:
                    sys.settrace(reenter)
                    connection.close()
                finally:
                    sys.settrace(None)
                self.assertEqual(nested, [True])
                self.assertEqual(receipt.calls, 1)
                self.assertNotIn(id(connection), _UNKNOWN_PARTICIPATION_EXITS)

    def test_interrupted_sqlite_handoff_closes_real_connection_before_unlock(self):
        for readonly in (False, True):
            with self.subTest(readonly=readonly), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'store.sqlite'
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    db.execute('CREATE TABLE data(value INTEGER)')
                real_connect = sqlite3.connect
                caller_thread = threading.current_thread()
                observed = []
                def interrupted(*args, **kwargs):
                    if threading.current_thread() is not caller_thread:
                        return real_connect(*args, **kwargs)
                    db = real_connect(*args, **kwargs)
                    observed.append(db)
                    with self.assertRaises(MaintenanceBusyError):
                        with maintenance_lease(path, 'test', 'blocked'):
                            pass
                    raise KeyboardInterrupt('after sqlite opened')
                with patch.object(storage_connection.sqlite3, 'connect', interrupted):
                    with self.assertRaisesRegex(KeyboardInterrupt, 'after sqlite opened'):
                        if readonly:
                            storage_connection._connect_readonly(path)
                        else:
                            connect(path)
                self.assertEqual(len(observed), 1)
                with self.assertRaises(sqlite3.ProgrammingError):
                    observed[0].execute('SELECT 1')
                with maintenance_lease(path, 'test', 'released'):
                    pass

    def test_interrupted_handoff_with_unconfirmed_close_retains_real_owner(self):
        for readonly in (False, True):
            with self.subTest(readonly=readonly), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'store.sqlite'
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    db.execute('CREATE TABLE data(value INTEGER)')
                real_connect = sqlite3.connect
                caller_thread = threading.current_thread()
                observed = []
                def interrupted(*args, **kwargs):
                    if threading.current_thread() is not caller_thread:
                        return real_connect(*args, **kwargs)
                    observed.append(real_connect(*args, **kwargs))
                    raise KeyboardInterrupt('after sqlite opened')
                with patch.object(storage_connection.sqlite3, 'connect', interrupted), \
                     patch.object(_ParticipatingConnection, 'close', side_effect=OSError('injected close failure')):
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        if readonly:
                            storage_connection._connect_readonly(path)
                        else:
                            connect(path)
                self.assertIsInstance(raised.exception.storage_connection_cleanup_error, OSError)
                owners = [(key, owner) for key, owner in storage_connection._UNKNOWN_PARTICIPATION_OPENS.items()
                          if owner['connection'] is observed[0]]
                self.assertEqual(len(owners), 1)
                self.assertEqual(observed[0].execute('SELECT 1').fetchone()[0], 1)
                with self.assertRaises(MaintenanceBusyError):
                    with maintenance_lease(path, 'test', 'blocked'):
                        pass
                # The injected close failed before doing anything, so this
                # test can explicitly resolve its real owner exactly once.
                observed[0].close()
                storage_connection._UNKNOWN_PARTICIPATION_OPENS.pop(owners[0][0])
                with maintenance_lease(path, 'test', 'released'):
                    pass

    def test_interrupted_return_restores_owner_before_unconfirmed_close(self):
        lines, start = inspect.getsourcelines(storage_connection._connect_with_participation)
        target = next(start + i for i, line in enumerate(lines)
                      if line.strip() == 'return connection')
        for readonly in (False, True):
            with self.subTest(readonly=readonly), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'store.sqlite'
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    db.execute('CREATE TABLE data(value INTEGER)')
                observed = []
                def interrupt(frame, event, arg):
                    if (frame.f_code is storage_connection._connect_with_participation.__code__
                            and event == 'line' and frame.f_lineno == target):
                        observed.append(frame.f_locals['connection'])
                        sys.settrace(None)
                        raise KeyboardInterrupt('interrupted return')
                    return interrupt
                try:
                    with patch.object(_ParticipatingConnection, 'close', side_effect=OSError('close failed')):
                        sys.settrace(interrupt)
                        with self.assertRaisesRegex(KeyboardInterrupt, 'interrupted return') as raised:
                            if readonly:
                                storage_connection._connect_readonly(path)
                            else:
                                connect(path)
                finally:
                    sys.settrace(None)
                self.assertIsInstance(raised.exception.storage_connection_cleanup_error, OSError)
                owners = [(key, owner) for key, owner in storage_connection._UNKNOWN_PARTICIPATION_OPENS.items()
                          if owner['connection'] is observed[0]]
                self.assertEqual(len(owners), 1)
                self.assertEqual(observed[0].execute('SELECT 1').fetchone()[0], 1)
                with self.assertRaises(MaintenanceBusyError):
                    with maintenance_lease(path, 'test', 'blocked'):
                        pass
                # The injected close failed before any physical operation.
                observed[0].close()
                storage_connection._UNKNOWN_PARTICIPATION_OPENS.pop(owners[0][0])
                with maintenance_lease(path, 'test', 'released'):
                    pass

    def test_repeated_missing_readonly_open_does_not_retain_participants(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'missing.sqlite'
            before = set(storage_connection._UNKNOWN_PARTICIPATION_OPENS)
            for _ in range(3):
                with self.assertRaises(sqlite3.OperationalError):
                    storage_connection._connect_readonly(path)
            self.assertEqual(set(storage_connection._UNKNOWN_PARTICIPATION_OPENS), before)
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                db.execute('CREATE TABLE data(value INTEGER)')
            with maintenance_lease(path, 'test', 'available'):
                pass

    def test_real_participant_blocks_maintenance_until_successful_close(self):
        directory = tempfile.mkdtemp(prefix="sdk-participation-close-")
        connection = None
        close_attempted = False
        close_confirmed = False
        completed = False
        try:
            path = Path(directory) / "store.sqlite"
            connection = connect(path)
            _UNCONFIRMED_TEST_CONNECTIONS[directory] = connection
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(path, "test", "blocked"):
                    self.fail("live connection lost its participation")
            close_attempted = True
            connection.close()
            close_confirmed = True
            _UNCONFIRMED_TEST_CONNECTIONS.pop(directory)
            connection.close()
            with maintenance_lease(path, "test", "released") as lease:
                lease.check(path)
            completed = True
        finally:
            if connection is not None and not close_attempted:
                # One cleanup attempt only; a failed or interrupted close has
                # an unknown outcome and keeps the exact owner and directory.
                close_attempted = True
                connection.close()
                close_confirmed = True
                _UNCONFIRMED_TEST_CONNECTIONS.pop(directory)
            if completed and close_confirmed:
                shutil.rmtree(directory)
