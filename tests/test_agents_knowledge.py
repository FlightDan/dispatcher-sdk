import contextlib
import math
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.agents.knowledge import (
    KnowledgeConflictError, KnowledgePermissionError, KnowledgeStore, ScopedKnowledge,
)


class KnowledgeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "knowledge.sqlite"
        self.store = KnowledgeStore(self.path)

    def test_history_reopen_cas_and_copies(self):
        with self.assertRaises(KeyError):
            self.store.read("rules")
        value = {"items": [1]}
        first = self.store.commit("rules", value, None)
        value["items"].append(2)
        first["value"]["items"].append(3)
        self.assertEqual(self.store.read("rules")["value"], {"items": [1]})
        self.store.commit("rules", {"items": [4]}, 1)
        with self.assertRaises(KnowledgeConflictError):
            self.store.commit("rules", {}, 1)
        with self.assertRaises(KnowledgeConflictError):
            self.store.commit("rules", {}, None)
        reopened = KnowledgeStore(self.path)
        self.assertEqual(reopened.read("rules", 1)["value"], {"items": [1]})
        self.assertEqual(reopened.read("rules")["version"], 2)
        with self.assertRaises(KeyError):
            reopened.read("rules", 3)

    def test_competing_writers_have_one_winner(self):
        self.store.commit("rules", 0, None)
        barrier = threading.Barrier(3)
        outcomes = []
        def writer(value):
            barrier.wait()
            try:
                outcomes.append(self.store.commit("rules", value, 1))
            except KnowledgeConflictError:
                outcomes.append("conflict")
        threads = [threading.Thread(target=writer, args=(value,)) for value in (1, 2)]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join(10)
            self.assertFalse(thread.is_alive())
        self.assertEqual(sum(item == "conflict" for item in outcomes), 1)
        self.assertEqual(len(outcomes), 2)
        self.assertEqual(self.store.read("rules")["version"], 2)

    def test_scoped_exact_permissions_and_revocation(self):
        active = [True]
        scoped = ScopedKnowledge(self.store, {"write": ["rules"]}, lambda: active[0])
        scoped.commit("rules", 1, None)
        with self.assertRaises(KnowledgePermissionError):
            scoped.read("rules")
        with self.assertRaises(KnowledgePermissionError):
            scoped.commit("other", 2, None)
        active[0] = False
        with self.assertRaises(KnowledgePermissionError):
            scoped.commit("rules", 3, 1)
        reader = ScopedKnowledge(self.store, {"read": ["rules"]}, lambda: active[0])
        with self.assertRaises(KnowledgePermissionError):
            reader.read("rules")
        self.assertEqual(self.store.read("rules")["value"], 1)
        with self.assertRaises(ValueError):
            ScopedKnowledge(self.store, {"read": ["*"]}, lambda: True)

    def test_revocation_checked_after_transaction_lock(self):
        self.store.commit("rules", 1, None)
        active = [True]
        scoped = ScopedKnowledge(self.store, {"write": ["rules"]}, lambda: active[0])
        db = sqlite3.connect(self.path)
        db.execute("BEGIN IMMEDIATE")
        started = threading.Event()
        errors = []
        def writer():
            started.set()
            try:
                scoped.commit("rules", 2, 1)
            except Exception as exc:
                errors.append(exc)
        thread = threading.Thread(target=writer)
        thread.start()
        started.wait(2)
        time.sleep(0.1)
        active[0] = False
        db.rollback()
        db.close()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], KnowledgePermissionError)
        self.assertEqual(self.store.read("rules")["version"], 1)

    def test_invalid_json_and_names_are_rejected(self):
        cycle = []
        cycle.append(cycle)
        for value in (float("nan"), math.inf, {1: "bad"}, (1,), cycle, object()):
            with self.subTest(value=type(value)):
                with self.assertRaises(ValueError):
                    self.store.commit("rules", value, None)
        for name in ("", "../escape", "*", "a/b", "a" * 129):
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    self.store.commit(name, 1, None)
        for version in (True, 0, -1, "1"):
            with self.assertRaises(ValueError):
                self.store.commit("rules", 1, version)
        with self.assertRaises(KeyError):
            self.store.read("rules")

    def test_unknown_or_foreign_schema_refused(self):
        from dispatcher_sdk.agents import knowledge

        # Inject an unsupported read result; never rewrite SDK-owned schema.
        # Connections, transactions and the rejecting validator remain real.
        observed = []

        class UnknownVersionCursor(sqlite3.Cursor):
            def fetchall(cursor):
                rows = super().fetchall()
                observed.append(rows)
                return [(2,)]

        class UnknownVersionConnection(sqlite3.Connection):
            def execute(connection, sql, *args, **kwargs):
                if sql == "SELECT version FROM knowledge_schema":
                    return connection.cursor(factory=UnknownVersionCursor).execute(sql, *args, **kwargs)
                return super().execute(sql, *args, **kwargs)

        def connect(*args, **kwargs):
            return sqlite3.connect(*args, factory=UnknownVersionConnection, **kwargs)

        proxy = SimpleNamespace(**{**vars(sqlite3), "connect": connect})
        with patch.object(knowledge, "sqlite3", proxy):
            with self.assertRaisesRegex(ValueError, "unsupported knowledge schema"):
                KnowledgeStore(self.path)
            with self.assertRaisesRegex(ValueError, "unsupported knowledge schema"):
                self.store.read("rules")
        self.assertEqual(observed, [[(1,)], [(1,)]])
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute("SELECT version FROM knowledge_schema").fetchall(), [(1,)])
        self.assertEqual(KnowledgeStore(self.path).path, self.store.path)
        foreign = Path(self.temp.name) / "foreign.sqlite"
        with contextlib.closing(sqlite3.connect(foreign)) as db, db:
            db.execute("CREATE TABLE unrelated (value TEXT)")
        with self.assertRaises(ValueError):
            KnowledgeStore(foreign)


if __name__ == "__main__":
    unittest.main()
