"""SQLite cancellation observation for native startup; not launch authorization."""
import contextlib
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, PropertyMock, patch

from dispatcher_sdk.agents.application import _InvocationContext
from dispatcher_sdk.agents.permissions import PermissionJournal
from dispatcher_sdk.agents.store import AgentStore


class StartupCancellationTests(unittest.TestCase):
    def test_expired_cancellation_refuses_without_storage_or_budget_authority(self):
        store = Mock()
        kernel = Mock()
        app = SimpleNamespace(_closing=threading.Event(), store=store)
        context = _InvocationContext(app, {'invocation_id': 'expired', 'deadline': 10}, kernel)
        with patch('dispatcher_sdk.agents.application.time.time', return_value=11):
            self.assertTrue(context.cancelled())
        store.get.assert_not_called()
        kernel.effects.is_active.assert_not_called()

    def test_expiry_during_lease_verification_does_not_start_budget_capture(self):
        now = [9]
        store = Mock()
        store.get.return_value = {'cancel_requested': False, 'permissions_denied': False}
        def verify():
            now[0] = 11
            return True
        class Kernel:
            effects = SimpleNamespace(is_active=Mock(side_effect=verify))
            @property
            def budget(self):
                raise AssertionError('expired refusal must not start a budget sample')
        context = _InvocationContext(SimpleNamespace(_closing=threading.Event(), store=store),
                                     {'invocation_id': 'crossing', 'deadline': 10}, Kernel())
        with patch('dispatcher_sdk.agents.application.time.time', side_effect=lambda: now[0]):
            self.assertTrue(context.cancelled())
        store.get.assert_called_once_with('crossing')
        context.kernel_context.effects.is_active.assert_called_once()

    def test_live_cancellation_retains_budget_and_lease_errors(self):
        store = Mock()
        store.get.return_value = {'cancel_requested': False, 'permissions_denied': False}
        kernel = Mock()
        kernel.effects.is_active.return_value = True
        kernel.budget.remaining_work_seconds = 5
        context = _InvocationContext(SimpleNamespace(_closing=threading.Event(), store=store),
                                     {'invocation_id': 'live', 'deadline': 10}, kernel)
        with patch('dispatcher_sdk.agents.application.time.time', return_value=9):
            self.assertFalse(context.cancelled())
            error = RuntimeError('authority unknown')
            kernel.effects.is_active.side_effect = error
            with self.assertRaises(RuntimeError) as raised:
                context.cancelled()
            self.assertIs(error, raised.exception)
            kernel.effects.is_active.side_effect = None
            with patch.object(type(kernel), 'budget', new_callable=PropertyMock,
                              create=True, side_effect=error):
                with self.assertRaises(RuntimeError) as raised:
                    context.cancelled()
                self.assertIs(error, raised.exception)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'control.sqlite3'
        self.store = AgentStore(self.path)
        self.config = {'budget': {'seconds': 120}}
        self.root = self.store.accept('root', 'parent', 'v', self.config, {}, 'prompt', plan={})
        self.node = self.store.node(self.root, key='child', agent='worker', config=self.config,
            input={}, prompt='prompt', bindings=[], parent_invocation_id=self.root['invocation_id'], depth=1)
        self.journal = PermissionJournal(self.store)

    def test_committed_role_revocation_and_subtree_cancel_survive_restore(self):
        root, node = self.root['invocation_id'], self.node['invocation_id']
        self.assertFalse(self.store.startup_cancelled(root))
        self.assertFalse(self.store.startup_cancelled(node))
        # A closed planned run is not rewritten by the journal, but the role
        # denial is still visible to this read-only observation.
        self.store.close_plan(self.root['run_id'])
        self.journal.decide('worker', action='revoke', request_id='deny')
        self.assertFalse(self.store.startup_cancelled(root))
        self.assertTrue(self.store.startup_cancelled(node))
        self.journal.decide('worker', action='restore', request_id='restore')
        self.assertFalse(self.store.startup_cancelled(node))
        # On an open plan the revocation records a durable cancellation, so
        # restoring the role cannot revive the original invocation.
        other = self.store.accept('other', 'writer', 'v', self.config, {}, 'prompt', plan={})
        self.journal.decide('writer', action='revoke', request_id='deny-open')
        self.journal.decide('writer', action='restore', request_id='restore-open')
        self.assertTrue(self.store.startup_cancelled(other['invocation_id']))
        self.store.cancel(node)
        self.assertTrue(self.store.startup_cancelled(node))
        self.assertFalse(self.store.startup_cancelled(root))
        self.store.cancel(root)
        self.assertTrue(self.store.startup_cancelled(root))
        self.assertTrue(AgentStore(self.path).startup_cancelled(node))
        with self.assertRaises(KeyError):
            self.store.startup_cancelled('missing')

    def test_immediate_writer_allows_committed_read_and_exclusive_fails_bounded(self):
        identity = self.root['invocation_id']
        with contextlib.closing(sqlite3.connect(self.path, timeout=.1)) as writer, writer:
            mode = writer.execute('PRAGMA journal_mode').fetchone()[0]
            self.assertEqual(mode.lower(), 'wal')
            before_schema = writer.execute('PRAGMA schema_version').fetchone()[0]
            before = tuple(writer.iterdump())
            writer.execute('BEGIN IMMEDIATE')
            writer.execute('UPDATE agent_requests SET cancel_requested=1 WHERE invocation_id=?', (identity,))
            start = time.monotonic()
            self.assertFalse(self.store.startup_cancelled(identity), 'must read committed state')
            self.assertLess(time.monotonic() - start, .5)
            writer.rollback()
            writer.execute('BEGIN EXCLUSIVE')
            start = time.monotonic()
            self.assertFalse(
                self.store.startup_cancelled(identity),
                'WAL allows committed snapshot reads while BEGIN EXCLUSIVE is held',
            )
            self.assertLess(time.monotonic() - start, .5)
            writer.rollback()
            self.store._pool.close_idle()
            writer.execute('PRAGMA locking_mode=EXCLUSIVE')
            writer.execute('BEGIN IMMEDIATE')
            writer.execute('UPDATE agent_requests SET cancel_requested=1 WHERE invocation_id=?', (identity,))
            start = time.monotonic()
            with self.assertRaises(sqlite3.OperationalError):
                self.store.startup_cancelled(identity)
            elapsed = time.monotonic() - start
            self.assertLess(elapsed, .5, f'exclusive lock observation took {elapsed:.3f}s')
            writer.rollback()
            writer.execute('PRAGMA locking_mode=NORMAL')
            writer.execute('BEGIN IMMEDIATE')
            writer.rollback()
            self.assertEqual(writer.execute('PRAGMA schema_version').fetchone()[0], before_schema)
            self.assertEqual(tuple(writer.iterdump()), before)

    def test_close_and_original_deadline_short_circuit_without_store_or_kernel(self):
        class NeverRead:
            def startup_cancelled(self, _):
                raise AssertionError('fast path touched the store')
        closing = threading.Event()
        app = SimpleNamespace(_closing=closing, store=NeverRead())
        row = {'invocation_id': 'example', 'deadline': time.time() + 60}
        context = _InvocationContext(app, row, object())
        closing.set()
        self.assertTrue(context.native_startup_cancelled())
        closing.clear()
        row['deadline'] = time.time() - 1
        self.assertTrue(context.native_startup_cancelled())


if __name__ == '__main__':
    unittest.main()
