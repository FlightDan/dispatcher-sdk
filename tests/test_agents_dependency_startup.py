"""Startup helper behavior; lock ownership and host integration stay external."""
import contextlib
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents import dependency_startup as startup
from dispatcher_sdk.agents.store import AgentStore


def schema(path):
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        return list(db.iterdump())


class DependencyStartupTests(unittest.TestCase):
    def test_fresh_initialize_activate_and_reopen_rotate_epoch(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'control.sqlite3'
            self.assertTrue(startup.preflight(path))
            self.assertFalse(path.exists())
            store = startup.open_store(path, fresh=True)
            self.assertFalse(startup.preflight(path))
            self.assertFalse(store._dependency_plan_modes)
            epoch = startup.activate(store)
            self.assertTrue(store._dependency_plan_modes)
            self.assertTrue(callable(store._terminal_hook))
            with self.assertRaises(delivery.DependencyDeliveryError):
                startup.activate(store)
            reopened = startup.open_store(path, fresh=False)
            newer = startup.activate(reopened)
            self.assertNotEqual(epoch, newer)
            with reopened.transaction() as db:
                self.assertEqual(db.execute('SELECT epoch FROM agent_dependency_clock').fetchone()[0], newer)

    def test_existing_unmigrated_and_partial_store_are_readonly_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'control.sqlite3'
            AgentStore(path)
            before = schema(path)
            with self.assertRaises(delivery.DependencyDeliveryError):
                startup.preflight(path)
            with self.assertRaises(delivery.DependencyDeliveryError):
                startup.open_store(path, fresh=False)
            with self.assertRaises(FileExistsError):
                startup.open_store(path, fresh=True)
            self.assertEqual(before, schema(path))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'control.sqlite3'
            path.touch()
            with self.assertRaises(delivery.DependencyDeliveryError):
                startup.preflight(path)
            self.assertEqual(path.stat().st_size, 0)

    def test_fresh_initialization_interruption_rolls_back_both_schemas(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'control.sqlite3'
            original = delivery.initialize_dependency_store
            def interrupted(db):
                original(db)
                raise RuntimeError('initialization interrupted')
            with patch.object(delivery, 'initialize_dependency_store', side_effect=interrupted):
                with self.assertRaisesRegex(RuntimeError, 'initialization interrupted'):
                    startup.open_store(path, fresh=True)
            with contextlib.closing(sqlite3.connect(path)) as db, db:
                self.assertEqual(db.execute("SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").fetchall(), [])
            with self.assertRaises(delivery.DependencyDeliveryError):
                startup.preflight(path)
            self.assertFalse((Path(directory) / 'execution.sqlite3').exists())

    def test_failed_epoch_commit_never_installs_hook_or_modes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'control.sqlite3'
            store = startup.open_store(path, fresh=True)
            original = delivery.begin_host_epoch
            def interrupted(db):
                original(db)
                raise RuntimeError('epoch interrupted')
            with patch.object(delivery, 'begin_host_epoch', side_effect=interrupted):
                with self.assertRaisesRegex(RuntimeError, 'epoch interrupted'):
                    startup.activate(store)
            self.assertIsNone(store._terminal_hook)
            self.assertFalse(store._dependency_plan_modes)
            with store.transaction() as db:
                self.assertIsNone(db.execute('SELECT epoch FROM agent_dependency_clock').fetchone()[0])
            self.assertIsInstance(startup.activate(store), str)


if __name__ == '__main__':
    unittest.main()
