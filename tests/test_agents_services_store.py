import tempfile
import time
import unittest
from pathlib import Path

from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.services import ServiceError, ServiceRegistry
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class ServiceStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = AgentStore(Path(self.temp.name) / "state.sqlite")
        self.registry = ServiceRegistry(self.store)
        self.serial = 0

    def config(self, policy="queue", capacity=2, mode="keyed"):
        cfg = agent_defaults()
        cfg["lifetime"] = "service"
        cfg["mailbox"] = {"policy": policy, "capacity": capacity}
        cfg["session"]["mode"] = mode
        return cfg

    def add(self, key="one", *, config=None, version="v1"):
        self.serial += 1
        config = config or self.config()
        row = self.store.accept("request-" + str(self.serial), "worker", version, config, "task", "prompt")
        with self.store.transaction() as db:
            self.registry.attach(db, row, key)
        return row

    def meta(self, row):
        with self.store.transaction() as db:
            return self.registry.metadata(db, row["invocation_id"])

    def test_fifo_versions_session_and_replay(self):
        first, second = self.add(), self.add()
        self.assertFalse(self.registry.claim(second))
        self.assertTrue(self.registry.claim(first))
        self.registry.bind_native(first["invocation_id"], "native-1")
        with self.assertRaises(AgentConflictError):
            self.registry.bind_native(first["invocation_id"], "native-other")
        self.assertFalse(self.registry.claim(second))
        self.registry.settle(first["invocation_id"], True)
        self.assertTrue(self.registry.claim(second))
        self.assertEqual(self.meta(second)["native_session_id"], "native-1")
        self.assertEqual(self.registry.validate_replay(second, "one")["sequence"], 2)
        with self.assertRaises(AgentConflictError):
            self.registry.validate_replay(second, "other")
        other = self.add(version="v2")
        self.assertNotEqual(self.meta(other)["session_scope_id"], self.meta(second)["session_scope_id"])
        self.assertEqual(self.meta(other)["service_id"], self.meta(second)["service_id"])
        self.assertTrue(self.registry.claim(other))
        self.assertIsNone(self.meta(other)["native_session_id"])
        self.registry.settle(second["invocation_id"], True)
        self.registry.settle(other["invocation_id"], True)

    def test_configuration_a_b_a_uses_new_epoch_and_preserves_old_queue(self):
        self.store.services = self.registry
        config = self.config(capacity=4)
        def accept(identity, version):
            return self.store.accept(identity, "worker", version, config, "task", "prompt", session_key="one")
        a1 = accept("a1", "A")
        old_waiter = accept("a-waiter", "A")
        self.assertTrue(self.registry.claim(a1))
        self.registry.bind_native(a1["invocation_id"], "old-native")
        b = accept("b", "B")
        a2 = accept("a2", "A")
        metas = [self.meta(row) for row in (a1, old_waiter, b, a2)]
        self.assertEqual([item["config_epoch"] for item in metas], [1, 1, 2, 3])
        self.assertEqual(metas[0]["session_scope_id"], metas[1]["session_scope_id"])
        self.assertEqual(len({metas[i]["session_scope_id"] for i in (0, 2, 3)}), 3)
        self.assertIsNone(metas[3]["native_session_id"])
        self.assertTrue(self.registry.claim(a2))
        self.assertFalse(self.registry.claim(old_waiter))
        self.registry.settle(a1["invocation_id"], False)
        reopened_store = AgentStore(self.store.path)
        reopened = ServiceRegistry(reopened_store)
        reopened_store.services = reopened
        a3 = reopened_store.accept("a3", "worker", "A", config, "task", "prompt", session_key="one")
        replay = reopened_store.accept("a1", "worker", "A", config, "task", "prompt", session_key="one")
        with reopened_store.transaction() as db:
            after_restart = reopened.metadata(db, a3["invocation_id"])
            replay_meta = reopened.metadata(db, replay["invocation_id"])
        self.assertEqual(after_restart["session_scope_id"], metas[3]["session_scope_id"])
        self.assertEqual(after_restart["config_epoch"], 3)
        self.assertEqual(replay_meta["session_scope_id"], metas[0]["session_scope_id"])
        self.assertEqual(replay_meta["native_session_id"], "old-native")
        self.assertTrue(replay_meta["quarantined"])

    def test_prior_schema_refuses_without_automatic_upgrade(self):
        old = AgentStore(Path(self.temp.name) / "old.sqlite")
        with old.transaction() as db:
            db.execute("CREATE TABLE agent_service_schema(version INTEGER NOT NULL)")
            db.execute("INSERT INTO agent_service_schema VALUES(1)")
        with self.assertRaisesRegex(ServiceError, "explicit upgrade required"):
            ServiceRegistry(old)
        with old.transaction() as db:
            self.assertEqual(db.execute("SELECT version FROM agent_service_schema").fetchone()[0], 1)

    def test_queue_capacity_and_replace_pending(self):
        first = self.add(config=self.config(capacity=1))
        self.assertTrue(self.registry.claim(first))
        waiting = self.add(config=self.config(capacity=1))
        with self.assertRaises(ServiceError):
            self.add(config=self.config(capacity=1))
        replacement = self.add(config=self.config("replace_pending", 1))
        self.assertEqual(self.meta(waiting)["state"], "cancelled")
        self.assertTrue(self.store.get(waiting["invocation_id"])["cancel_requested"])
        self.assertFalse(self.registry.claim(replacement))
        self.registry.settle(first["invocation_id"], True)
        self.assertTrue(self.registry.claim(replacement))

    def test_cancel_replace_quarantine_and_persistence(self):
        active = self.add()
        self.assertTrue(self.registry.claim(active))
        queued = self.add()
        replacement = self.add(config=self.config("cancel_and_replace"))
        self.assertTrue(self.store.get(active["invocation_id"])["cancel_requested"])
        self.assertEqual(self.meta(queued)["state"], "cancelled")
        self.assertFalse(self.registry.claim(replacement))
        self.registry.settle(active["invocation_id"], False)
        reopened = ServiceRegistry(AgentStore(self.store.path))
        self.assertTrue(reopened.service_status("worker")["sessions"][0]["quarantined"])
        self.assertFalse(reopened.claim(active))
        self.assertFalse(reopened.claim(replacement))
        with self.assertRaises(ServiceError):
            reopened.bind_native(active["invocation_id"], "unsafe")
        reopened.settle(active["invocation_id"], True)
        self.assertTrue(reopened.claim(replacement))

    def test_stop_drain_cancel_resume_and_new_mode(self):
        active = self.add()
        self.assertTrue(self.registry.claim(active))
        waiting = self.add()
        self.registry.stop("worker", "drain")
        with self.assertRaises(ServiceError):
            self.add()
        self.registry.settle(active["invocation_id"], True)
        self.assertTrue(self.registry.claim(waiting))
        self.registry.stop("worker", "cancel")
        self.assertTrue(self.store.get(waiting["invocation_id"])["cancel_requested"])
        reopened = ServiceRegistry(AgentStore(self.store.path))
        self.assertFalse(reopened.service_status("worker")["accepting"])
        reopened.resume("worker")
        one, two = self.add(None, config=self.config(mode="new")), self.add(None, config=self.config(mode="new"))
        self.assertNotEqual(self.meta(one)["session_scope_id"], self.meta(two)["session_scope_id"])
        self.assertTrue(self.registry.claim(one))
        self.assertTrue(self.registry.claim(two))

    def test_reject_and_key_requirement(self):
        with self.assertRaises(ServiceError):
            self.add(None)
        first = self.add(config=self.config("reject"))
        with self.assertRaises(ServiceError):
            self.add(config=self.config("reject"))
        self.assertTrue(self.registry.claim(first))
        with self.assertRaises(ServiceError):
            self.add(config=self.config("reject"))

    def test_atomic_accept_and_input_key_replay(self):
        self.store.services = self.registry
        config = self.config(capacity=1)
        config["session"]["key"] = "account"
        first = self.store.accept("atomic-1", "worker", "v1", config, {"account": "alice"}, "prompt")
        self.assertEqual(self.meta(first)["session_key"], "alice")
        self.assertEqual(self.store.accept("atomic-1", "worker", "v1", config,
                                           {"account": "alice"}, "prompt")["invocation_id"], first["invocation_id"])
        with self.assertRaises(AgentConflictError):
            self.store.accept("atomic-1", "worker", "v1", config,
                              {"account": "alice"}, "prompt", session_key="bob")
        with self.assertRaises(ServiceError):
            self.store.accept("atomic-2", "worker", "v1", config, {"account": "alice"}, "prompt")
        self.assertIsNone(self.store.by_request("atomic-2"))
        with self.assertRaises(ServiceError):
            self.store.accept("atomic-3", "worker", "v1", self.config(mode="new"), "task", "prompt", session_key="key")
        self.assertIsNone(self.store.by_request("atomic-3"))

    def test_queued_cancel_and_expiry_behind_owner_are_settled(self):
        owner = self.add()
        self.assertTrue(self.registry.claim(owner))
        cancelled = self.add()
        self.store.cancel(cancelled["invocation_id"])
        self.assertFalse(self.registry.claim(cancelled))
        self.assertEqual(self.meta(cancelled)["state"], "cancelled")
        self.assertEqual(self.store.get(cancelled["invocation_id"])["state"], "cancelled")
        self.registry.settle(owner["invocation_id"], False)
        cfg = self.config()
        cfg["budget"]["seconds"] = .02
        expired = self.add(config=cfg)
        time.sleep(.05)
        self.assertFalse(self.registry.claim(expired))
        self.assertEqual(self.meta(expired)["state"], "cancelled")
        self.assertEqual(self.meta(owner)["owner"], owner["invocation_id"])
        self.assertTrue(self.meta(owner)["quarantined"])


if __name__ == "__main__":
    unittest.main()
