"""Terminal facts are Agent-control evidence, not SDK result receipts."""
import contextlib
import sqlite3
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.agents.dependency_facts import terminal_fact
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore
from dispatcher_sdk.execution_kernel.contracts import ExecutionResultV2


class DependencyFactTests(unittest.TestCase):
    def test_terminal_snapshot_preserves_versions_and_actual_intent(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}, "completion": {"mode": "goal"}}
            root = store.accept("request", "root", "v", config, None, "prompt", plan={})
            with store.transaction() as db:
                with self.assertRaisesRegex(ValueError, "no terminal"):
                    terminal_fact(store, db, root["invocation_id"])
            store.stage(root["invocation_id"], {"execution_id": "intent-only"}, 0)
            store.artifact(root["invocation_id"], "answer", "old", step=0)
            store.artifact(root["invocation_id"], "answer", "new", step=1)
            store.finish(root["invocation_id"], "succeeded", {"value": {"output": "done"}})
            with store.transaction() as db:
                fact = terminal_fact(store, db, root["invocation_id"])
            self.assertEqual(fact["kind"], "agent_control_terminal_fact")
            self.assertEqual(fact["source"], {"kind": "agent_control"})
            self.assertEqual(fact["command_intent"], {"execution_id": "intent-only"})
            self.assertNotIn("execution_id", fact)
            self.assertNotIn("result_id", fact)
            self.assertEqual(fact["artifacts"], {"answer": {"version": 2, "value": "new"}})
            self.assertEqual(fact["root_invocation_id"], root["invocation_id"])
            with contextlib.closing(sqlite3.connect(store.path)) as db, db:
                with self.assertRaisesRegex(ValueError, "active control transaction"):
                    terminal_fact(store, db, root["invocation_id"])
            with store.transaction() as db:
                db.execute("UPDATE agent_artifact_versions SET value='\"inconsistent\"' WHERE invocation_id=? AND name='answer' AND version=2", (root["invocation_id"],))
                with self.assertRaisesRegex(AgentConflictError, "latest version"):
                    terminal_fact(store, db, root["invocation_id"])
                db.execute("UPDATE agent_artifacts SET value='true' WHERE invocation_id=? AND name='answer'", (root["invocation_id"],))
                db.execute("UPDATE agent_artifact_versions SET value='1' WHERE invocation_id=? AND name='answer' AND version=2", (root["invocation_id"],))
                with self.assertRaisesRegex(AgentConflictError, "latest version"):
                    terminal_fact(store, db, root["invocation_id"])

    def test_local_terminal_node_and_legacy_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}}
            root = store.accept("request", "root", "v", config, None, "prompt", plan={})
            node = store.node(root, key="failed", agent="worker", config=config,
                              input={}, prompt="work", bindings=[],
                              terminal={"state": "failed", "result": {"reason": "local"}})
            with store.transaction() as db:
                db.execute("INSERT INTO agent_artifacts VALUES (?,?,?,?)", (node["invocation_id"], "legacy", '"x"', 1))
                fact = terminal_fact(store, db, node["invocation_id"])
            self.assertEqual(fact["state"], "failed")
            self.assertEqual(fact["plan_key"], "failed")
            self.assertIsNone(fact["command_intent"])
            self.assertEqual(fact["artifacts"], {"legacy": {"version": 1, "value": "x"}})
            with store.transaction() as db:
                db.execute("DELETE FROM agent_node_meta WHERE invocation_id=?", (node["invocation_id"],))
                with self.assertRaisesRegex(AgentConflictError, "node metadata"):
                    terminal_fact(store, db, node["invocation_id"])
            other = AgentStore(Path(directory) / "other.sqlite3")
            with other.transaction() as db:
                with self.assertRaisesRegex(ValueError, "different control store"):
                    terminal_fact(store, db, node["invocation_id"])

    def test_sdk_observation_must_match_saved_command_and_result(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            root = store.accept("request", "root", "v", {"budget": {"seconds": 100}}, None, "prompt")
            native = ExecutionResultV2(result_id="result", execution_id="execution", status="succeeded",
                attempt=1, fence=1, effect_ids=[], started_at=1.0, completed_at=2.0,
                correlation_id=root["run_id"], causation_id=None,
                value={"outcome": "succeeded", "output": "ok"}, error=None).to_dict()
            store.stage(root["invocation_id"], {"execution_id": "execution",
                        "correlation_id": root["run_id"], "causation_id": None}, 0)
            store.finish(root["invocation_id"], "succeeded", native)
            with store.transaction() as db:
                fact = terminal_fact(store, db, root["invocation_id"], observed_result=native)
                self.assertEqual(fact["source"], {"kind": "sdk_result_observation", "execution_id": "execution",
                                                  "result_id": "result", "attempt": 1, "fence": 1})
                with self.assertRaisesRegex(AgentConflictError, "SDK terminal observation"):
                    terminal_fact(store, db, root["invocation_id"], observed_result={**native, "result_id": "other"})
                with self.assertRaisesRegex(AgentConflictError, "SDK terminal observation"):
                    terminal_fact(store, db, root["invocation_id"], observed_result={**native, "execution_id": "other"})
                db.execute("UPDATE agent_requests SET state='failed' WHERE invocation_id=?", (root["invocation_id"],))
                with self.assertRaisesRegex(AgentConflictError, "SDK terminal observation"):
                    terminal_fact(store, db, root["invocation_id"], observed_result=native)
                db.execute("UPDATE agent_requests SET state='cancelled',cancel_requested=1 WHERE invocation_id=?", (root["invocation_id"],))
                cancelled = terminal_fact(store, db, root["invocation_id"], observed_result=native)
                self.assertEqual(cancelled["state"], "cancelled")
                db.execute("UPDATE agent_requests SET state='succeeded' WHERE invocation_id=?", (root["invocation_id"],))
                with self.assertRaisesRegex(AgentConflictError, "SDK terminal observation"):
                    terminal_fact(store, db, root["invocation_id"], observed_result=native)


if __name__ == "__main__":
    unittest.main()
