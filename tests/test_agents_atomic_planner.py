"""Transaction-level planner checks; these do not prove runtime delivery."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents.application import AgentApp
from dispatcher_sdk.agents.store import AgentStore


class AtomicPlannerTests(unittest.TestCase):
    def test_each_successor_uses_atomic_snapshot_and_independent_transaction(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            app = AgentApp.__new__(AgentApp)
            app.store = store
            root_config = {"budget": {"seconds": 100}, "completion": {"mode": "goal"}}
            worker_config = {"budget": {"seconds": 100}, "dependencies": [],
                             "inputs": {"value": {"ref": "root.artifacts.answer"}}}
            plan = {"root": "root", "agents": {
                "root": {"config": root_config, "prompt": "root"},
                "first": {"config": worker_config, "prompt": "first"},
                "second": {"config": worker_config, "prompt": "second"}}}
            root = store.accept("root-request", "root", "v", root_config, None, "root", plan=plan)
            store.stage(root["invocation_id"], {"command": "root"}, 0)
            store.artifact(root["invocation_id"], "answer", "first", step=0)
            store.artifact(root["invocation_id"], "answer", "second", step=1)
            store.finish(root["invocation_id"], "succeeded", {"value": {"output": "done"}})
            original = store.node

            def fail_after_write(*args, **kwargs):
                original(*args, **kwargs)
                raise RuntimeError("injected admission failure")

            with store.transaction() as db:
                first = app._stage_ready_node(db, root["run_id"], target="first")
            self.assertEqual(first["decision"], "staged")
            with patch.object(store, "node", side_effect=fail_after_write):
                with self.assertRaisesRegex(RuntimeError, "injected admission failure"):
                    with store.transaction() as db:
                        app._stage_ready_node(db, root["run_id"], target="second")
            self.assertEqual(len(store.run_rows(root["run_id"])), 2)
            with store.transaction() as db:
                second = app._stage_ready_node(db, root["run_id"], target="second")
            self.assertEqual(second["decision"], "staged")
            for row in (first["node"], second["node"]):
                self.assertEqual(row["input"], {"value": "second"})
                self.assertEqual(row["bindings"][0]["invocation_id"], root["invocation_id"])
                self.assertEqual(row["bindings"][0]["version"], 2)
            with store.transaction() as db:
                self.assertEqual(app._stage_ready_node(db, root["run_id"], target="first")["decision"], "existing")
                self.assertEqual(app._stage_ready_node(db, root["run_id"], target="second")["decision"], "existing")
            self.assertEqual(len(store.run_rows(root["run_id"])), 3)

    def test_later_target_detects_current_ambiguous_producers(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            app = AgentApp.__new__(AgentApp)
            app.store = store
            config = {"budget": {"seconds": 100}, "dependencies": [], "inputs": {}}
            consumer_config = {**config, "inputs": {"value": {"ref": "producer.output"}}}
            plan = {"root": "root", "agents": {
                "root": {"config": config, "prompt": "root"},
                "producer": {"config": config, "prompt": "producer"},
                "consumer": {"config": consumer_config, "prompt": "consumer"}}}
            root = store.accept("root-request", "root", "v", config, None, "root", plan=plan)
            dynamic = store.node(root, key="dynamic:producer", agent="producer", config=config,
                                 input={}, prompt="producer", bindings=[])
            store.finish(dynamic["invocation_id"], "succeeded", {"value": {"output": "dynamic"}})
            with store.transaction() as db:
                self.assertEqual(app._stage_ready_node(db, root["run_id"], target="producer")["decision"], "staged")
            with store.transaction() as db:
                decision = app._stage_ready_node(db, root["run_id"], target="consumer")
                self.assertEqual(decision["decision"], "terminal")
            consumer = next(row for row in store.run_rows(root["run_id"]) if row["agent"] == "consumer")
            self.assertEqual(consumer["state"], "failed")
            self.assertEqual(consumer["result"]["value"]["failure"]["code"], "ambiguous")

    def test_cancelled_root_without_cancel_flag_settles_successor(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            app = AgentApp.__new__(AgentApp)
            app.store = store
            config = {"budget": {"seconds": 100}, "dependencies": [], "inputs": {}}
            plan = {"root": "root", "agents": {
                "root": {"config": config, "prompt": "root"},
                "worker": {"config": config, "prompt": "worker"}}}
            root = store.accept("root-request", "root", "v", config, None, "root", plan=plan)
            store.finish(root["invocation_id"], "cancelled", {"reason": "cancelled"})
            self.assertFalse(store.get(root["invocation_id"])["cancel_requested"])
            with store.transaction() as db:
                decision = app._stage_ready_node(db, root["run_id"], target="worker")
                self.assertEqual(decision["decision"], "terminal")
            worker = next(row for row in store.run_rows(root["run_id"]) if row["agent"] == "worker")
            self.assertEqual(worker["state"], "cancelled")
            self.assertEqual(worker["result"]["value"]["failure"]["code"], "root_cancelled_or_expired")


if __name__ == "__main__":
    unittest.main()
