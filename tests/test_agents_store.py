import contextlib
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class AgentStoreTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.tmp_path = Path(self.directory.name)

    def test_plan_nodes_are_atomic_replayable_and_share_root_run(self):
        path = self.tmp_path / "control.sqlite3"
        store = AgentStore(path)
        config = {"budget": {"seconds": 100}}
        version = store.config({"agents": ["root", "worker"]})
        root = store.accept("external", "root", version, config, {"task": 1}, "root prompt",
                            plan={"steps": ["one", "two"]})
        args = dict(agent="worker", config=config, input={"task": 2}, prompt="work",
                    bindings={"source": {"invocation_id": root["invocation_id"], "member": "output"}},
                    parent_invocation_id=root["invocation_id"], depth=1)
        first = store.node(root, key="one", **args)
        second = store.node(root, key="two", **args)
        assert first["run_id"] == second["run_id"] == root["run_id"]
        assert first["invocation_id"] != second["invocation_id"]
        assert first["deadline"] <= root["deadline"]
        assert store.node(root, key="one", **args) == first
        with self.assertRaises(AgentConflictError):
            store.node(root, key="one", **{**args, "bindings": {"source": "changed"}})
        with self.assertRaises(AgentConflictError):
            store.node(root, key="one", **{**args, "depth": 2})
        with self.assertRaises(AgentConflictError):
            store.node(root, key="one", **{**args, "parent_invocation_id": None})
        assert store.by_request(first["request_id"])["bindings"] == args["bindings"]
        assert store.plan(root["run_id"]) == {"run_id": root["run_id"],
            "root_invocation_id": root["invocation_id"], "document": {"steps": ["one", "two"]}, "closed": False}
        assert len(store.open_plans()) == 1
        with contextlib.closing(sqlite3.connect(path)) as db, db:
            assert db.execute("SELECT count(*) FROM agent_requests").fetchone()[0] == 1
            assert db.execute("SELECT count(*) FROM agent_nodes").fetchone()[0] == 2
            assert db.execute("SELECT count(*) FROM agent_node_bindings").fetchone()[0] == 2

        store.stage(first["invocation_id"], {"command": 1}, 0)
        store.revise_stage(first["invocation_id"], 2)
        store.bind_session(first["invocation_id"], "session")
        store.artifact(first["invocation_id"], "out", "value")
        store.mark_submitted(first["invocation_id"])
        with self.assertRaises(AgentConflictError):
            store.revise_stage(first["invocation_id"], 3)
        store.finish(first["invocation_id"], "succeeded", {"value": 1})
        with self.assertRaises(AgentConflictError):
            store.finish(first["invocation_id"], "failed", {"value": 2})
        store.cancel(second["invocation_id"])
        store.close_plan(root["run_id"])
        reopened = AgentStore(path)
        assert reopened.plan(root["run_id"])["closed"]
        assert reopened.open_plans() == []
        assert len(reopened.run_rows(root["run_id"])) == 3
        assert reopened.get(first["invocation_id"])["expected_revision"] == 2
        assert reopened.artifacts(first["invocation_id"]) == {"out": "value"}
        assert reopened.get(second["invocation_id"])["cancel_requested"] == 1
        assert reopened.node(root, key="one", **args)["invocation_id"] == first["invocation_id"]
        with self.assertRaises(AgentConflictError):
            reopened.node(root, key="three", **args)


    def test_concurrent_replay_and_terminal_fact(self):
        store = AgentStore(self.tmp_path / "control.sqlite3")
        config = {"budget": {"seconds": 100}}
        root = store.accept("root", "root", "v", config, None, "prompt", plan={})
        args = dict(key="work", agent="worker", config=config, input=None, prompt="work",
                    bindings={"upstream": [1]}, parent_invocation_id=root["invocation_id"], depth=1)
        with ThreadPoolExecutor(max_workers=4) as pool:
            rows = list(pool.map(lambda _: store.node(root, **args), range(4)))
        self.assertEqual(len({row["invocation_id"] for row in rows}), 1)
        self.assertEqual(len(store.run_rows(root["run_id"])), 2)
        next_round = store.node(root, **{**args, "round": 1})
        self.assertNotEqual(next_round["invocation_id"], rows[0]["invocation_id"])
        store.finish(next_round["invocation_id"], "cancelled", None)
        with self.assertRaises(AgentConflictError):
            store.stage(next_round["invocation_id"], {"work": True}, 0)
        self.assertEqual(store.get(next_round["invocation_id"])["state"], "cancelled")

    def test_node_can_share_a_transaction_and_rolls_back_with_it(self):
        store = AgentStore(self.tmp_path / "control.sqlite3")
        config = {"budget": {"seconds": 100}}
        root = store.accept("root", "root", "v", config, None, "prompt", plan={})
        args = dict(key="work", agent="worker", config=config, input=None,
                    prompt="work", bindings={"source": root["invocation_id"]})
        with self.assertRaisesRegex(RuntimeError, "abort"):
            with store.transaction() as db:
                store.node(root, **args, _db=db)
                raise RuntimeError("abort")
        self.assertEqual(len(store.run_rows(root["run_id"])), 1)
        with store.transaction() as db:
            created = store.node(root, **args, _db=db)
            replayed = store.node(root, **args, _db=db)
            self.assertEqual(created["invocation_id"], replayed["invocation_id"])
        self.assertEqual(store.node(root, **args)["invocation_id"], created["invocation_id"])
        self.assertEqual(len(store.run_rows(root["run_id"])), 2)
        with contextlib.closing(sqlite3.connect(store.path, isolation_level=None)) as db, db:
            with self.assertRaisesRegex(ValueError, "active control transaction"):
                store.node(root, **{**args, "key": "other"}, _db=db)
        self.assertEqual(len(store.run_rows(root["run_id"])), 2)

    def test_legacy_root_metadata_and_frozen_plan_replay(self):
        store = AgentStore(self.tmp_path / "control.sqlite3")
        config = {"budget": {"seconds": 100}}
        root = store.accept("legacy", "root", "v", config, None, "prompt")
        assert root["root_invocation_id"] == root["invocation_id"]
        assert root["problem_id"] == root["run_id"]
        assert store.plan(root["run_id"]) is None
        with self.assertRaises(AgentConflictError):
            store.accept("legacy", "root", "v", config, None, "prompt", plan={})

    def test_atomic_terminal_and_stopped_root(self):
        path = self.tmp_path / "control.sqlite3"
        store = AgentStore(path)
        config = {"budget": {"seconds": 100}}
        root = store.accept("root", "root", "v", config, None, "prompt", plan={})
        args = dict(key="blocked", agent="worker", config=config, input=None,
                    prompt="work", bindings={"missing": "upstream"})
        terminal = {"state": "failed", "result": {"reason": "input_failed"}}
        node = store.node(root, **args, terminal=terminal)
        reopened = AgentStore(path)
        restored = reopened.get(node["invocation_id"])
        self.assertEqual((restored["state"], restored["result"], restored["bindings"]),
                         ("failed", terminal["result"], args["bindings"]))
        self.assertNotIn(node["invocation_id"], {row["invocation_id"] for row in reopened.pending()})
        self.assertEqual(reopened.node(root, **args, terminal=terminal)["invocation_id"], node["invocation_id"])
        with self.assertRaises(AgentConflictError):
            reopened.node(root, **args)
        with self.assertRaises(ValueError):
            reopened.node(root, **{**args, "key": "bad"}, terminal={"state": "succeeded", "result": None})
        runnable = reopened.node(root, **{**args, "key": "existing"})
        reopened.cancel(root["invocation_id"])
        self.assertEqual(reopened.node(root, **{**args, "key": "existing"})["invocation_id"], runnable["invocation_id"])
        with self.assertRaises(PermissionError):
            reopened.node(root, **{**args, "key": "new"})
        cancelled = reopened.node(root, **{**args, "key": "new"},
                                  terminal={"state": "cancelled", "result": None})
        self.assertEqual(cancelled["state"], "cancelled")
        expired = store.accept("expired", "root", "v", {"budget": {"seconds": -1}}, None, "prompt", plan={})
        with self.assertRaises(PermissionError):
            store.node(expired, **{**args, "key": "expired"})

    def test_controller_intent_replay_and_terminal_state(self):
        path = self.tmp_path / "control.sqlite3"
        store = AgentStore(path)
        config = {"budget": {"seconds": 100}}
        root = store.accept("root", "agent", "v", config, None, "prompt", plan={})
        run_id = root["run_id"]
        command = {"execution_id": "controller:1", "payload": {"root": root["invocation_id"]}}
        self.assertIsNone(store.controller(run_id))
        self.assertEqual(store.stage_controller(run_id, command), {"run_id": run_id,
            "root_invocation_id": root["invocation_id"], "command": command, "state": "staged"})
        self.assertEqual(store.stage_controller(run_id, command)["state"], "staged")
        with self.assertRaises(AgentConflictError):
            store.stage_controller(run_id, {"execution_id": "other"})
        reopened = AgentStore(path)
        self.assertEqual(reopened.controller(run_id)["command"], command)
        reopened.mark_controller_submitted(run_id)
        reopened.mark_controller_submitted(run_id)
        reopened.finish_controller(run_id, "recovery_required")
        reopened.finish_controller(run_id, "recovery_required")
        with self.assertRaises(AgentConflictError):
            reopened.finish_controller(run_id, "succeeded")
        with self.assertRaises(AgentConflictError):
            reopened.mark_controller_submitted(run_id)
        reopened.close_plan(run_id)
        self.assertEqual(reopened.stage_controller(run_id, command)["state"], "recovery_required")
        self.assertEqual(AgentStore(path).controller(run_id)["state"], "recovery_required")

    def test_controller_requires_open_plan_and_matching_root(self):
        path = self.tmp_path / "control.sqlite3"
        store = AgentStore(path)
        config = {"budget": {"seconds": 100}}
        legacy = store.accept("legacy", "agent", "v", config, None, "prompt")
        self.assertIsNone(store.controller(legacy["run_id"]))
        with self.assertRaises(KeyError):
            store.stage_controller(legacy["run_id"], {})
        closed = store.accept("closed", "agent", "v", config, None, "prompt", plan={})
        store.close_plan(closed["run_id"])
        with self.assertRaises(KeyError):
            store.stage_controller(closed["run_id"], {})
        orphan = store.accept("orphan", "agent", "v", config, None, "prompt", plan={})
        with contextlib.closing(sqlite3.connect(path)) as db, db:
            db.execute("DELETE FROM agent_requests WHERE invocation_id=?", (orphan["invocation_id"],))
        with self.assertRaises(KeyError):
            store.stage_controller(orphan["run_id"], {})
        with self.assertRaises(KeyError):
            store.mark_controller_submitted("missing")
        with self.assertRaises(ValueError):
            store.finish_controller("missing", "submitted")

    def test_artifact_versions_and_legacy_rows(self):
        path = self.tmp_path / "control.sqlite3"
        store = AgentStore(path)
        base = {"budget": {"seconds": 100}}
        response = store.accept("response", "agent", "v", base, None, "prompt")
        goal = store.accept("goal", "agent", "v", {**base, "completion": {"mode": "goal"}}, None, "prompt")
        response_id, goal_id = response["invocation_id"], goal["invocation_id"]
        store.stage(response_id, {}, 0)
        store.stage(goal_id, {}, 0)
        store.artifact(response_id, "out", "initial")
        store.artifact(response_id, "out", "initial")
        with self.assertRaises(AgentConflictError):
            store.artifact(response_id, "out", "changed")
        with self.assertRaises(AgentConflictError):
            store.artifact(response_id, "out", "later", step=1)
        with self.assertRaises(ValueError):
            store.artifact(response_id, "out", "initial", step=True)
        store.artifact(goal_id, "out", "initial")
        store.artifact(goal_id, "out", "revised", step=1)
        store.artifact(goal_id, "out", "initial", step=0)
        with self.assertRaises(AgentConflictError):
            store.artifact(goal_id, "out", "different", step=1)
        store.artifact(goal_id, "other", "later", step=3)
        with self.assertRaises(AgentConflictError):
            store.artifact(goal_id, "other", "earlier", step=2)
        self.assertEqual(store.artifacts(goal_id), {"out": "revised", "other": "later"})
        self.assertEqual(AgentStore(path).artifact_history(goal_id, "out"), [
            {"version": 1, "step": 0, "value": "initial"},
            {"version": 2, "step": 1, "value": "revised"}])
        with contextlib.closing(sqlite3.connect(path)) as db, db:
            db.execute("INSERT INTO agent_artifacts VALUES(?,?,?,?)", (goal_id, "legacy", '"old"', 10))
        self.assertEqual(store.artifact_history(goal_id, "legacy"), [{"version": 1, "step": 0, "value": "old"}])
        with self.assertRaises(AgentConflictError):
            store.artifact(goal_id, "legacy", "new", step=1)
        store.artifact(goal_id, "legacy", "old")
        store.artifact(goal_id, "legacy", "new", step=1)
        self.assertEqual(len(store.artifact_history(goal_id, "legacy")), 2)
        store.cancel(goal_id)
        with self.assertRaises(PermissionError):
            store.artifact(goal_id, "out", "again", step=2)
        store.finish(response_id, "succeeded", {})
        with self.assertRaises(PermissionError):
            store.artifact(response_id, "out", "initial")
        expired = store.accept("expired-artifact", "agent", "v", {"budget": {"seconds": -1}}, None, "prompt")
        store.stage(expired["invocation_id"], {}, 0)
        with self.assertRaises(PermissionError):
            store.artifact(expired["invocation_id"], "out", "late")

    def test_admission_intent_and_logical_subtree_cancel_are_durable(self):
        path = self.tmp_path / "control.sqlite3"
        store = AgentStore(path)
        config = {"budget": {"seconds": 100}}
        root = store.accept("root", "root", "v", config, None, "root", plan={})
        def node(key, parent, **options):
            return store.node(root, key=key, agent="worker", config=config, input=key,
                prompt="work", bindings=[], parent_invocation_id=parent["invocation_id"], **options)
        parent = node("parent", root)
        child = node("child", parent, origin={"original_fence": 1}, deadline=parent["deadline"] - 1)
        sibling = node("sibling", root)
        self.assertEqual(child["state"], "admission_pending")
        self.assertLess(child["deadline"], parent["deadline"])
        with self.assertRaises(AgentConflictError):
            store.stage(child["invocation_id"], {}, 0)
        reopened = AgentStore(path)
        self.assertEqual(reopened.get(child["invocation_id"])["content"]["origin"], {"original_fence": 1})
        reopened.admit_node(child["invocation_id"])
        self.assertEqual(reopened.get(child["invocation_id"])["state"], "accepted")
        reopened.stage(child["invocation_id"], {}, 0)
        reopened.cancel(parent["invocation_id"])
        self.assertTrue(reopened.get(parent["invocation_id"])["cancel_requested"])
        self.assertTrue(reopened.get(child["invocation_id"])["cancel_requested"])
        self.assertFalse(reopened.get(sibling["invocation_id"])["cancel_requested"])
        self.assertFalse(reopened.get(root["invocation_id"])["cancel_requested"])
        with self.assertRaises(PermissionError):
            node("late-child", parent)
