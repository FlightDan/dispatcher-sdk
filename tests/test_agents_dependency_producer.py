"""Transactional producer primitives; no host integration is implied."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents.dependency_producer import event_id_for, record_terminal, target_scope, terminal_event_hook
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore, encode
from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.task_instances import TaskRegistry
from dispatcher_sdk.execution_kernel.contracts import ExecutionResultV2


class DependencyProducerTests(unittest.TestCase):
    def test_event_plan_without_registry_only_for_default_tasks_and_reopens(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
            store._dependency_plan_modes = True
            config = agent_defaults()
            plan = {"root": "root", "agents": {"root": {"config": config, "prompt": "root"}}}
            root = store.accept("simple", "root", "v", config, "input", "root", plan=plan)
            task = agent_defaults()
            task['instance']['mode'] = 'fixed'
            task_plan = {"root": "root", "agents": {"root": {"config": task, "prompt": "root"}}}
            with self.assertRaisesRegex(AgentConflictError, "no frozen task epochs"):
                store.accept("keyed", "root", "v", task, "input", "root", plan=task_plan)
            with self.assertRaisesRegex(AgentConflictError, "already contains task epochs"):
                store.accept("forged-epochs", "root", "v", config, "input", "root",
                             plan={**plan, "task_epochs": {"bogus": 1}})
            with self.assertRaisesRegex(AgentConflictError, "role configurations conflict"):
                store.accept("conflicting-role", "root", "v", config, "input", "root",
                             plan={**plan, "roles": {"root": {"config": task, "prompt": "root"}}})
            with self.assertRaisesRegex(AgentConflictError, "root configuration differs"):
                store.accept("conflicting-root", "root", "v", task, "input", "root", plan=plan)
            with store.transaction() as db:
                self.assertIsNone(db.execute("SELECT 1 FROM agent_requests WHERE request_id='keyed'").fetchone())
                self.assertIsNone(db.execute("SELECT 1 FROM agent_requests WHERE request_id='forged-epochs'").fetchone())
                self.assertIsNone(db.execute("SELECT 1 FROM agent_requests WHERE request_id='conflicting-role'").fetchone())
                self.assertIsNone(db.execute("SELECT 1 FROM agent_requests WHERE request_id='conflicting-root'").fetchone())
            reopened = AgentStore(store.path)
            reopened.task_instances = TaskRegistry(reopened)
            reopened._dependency_plan_modes = True
            self.assertEqual(reopened.by_request("simple")["invocation_id"], root["invocation_id"])

    def test_store_plan_mode_hooks_create_replay_and_close_in_original_transaction(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = agent_defaults()
            plan = {"root": "root", "agents": {"root": {"config": config, "prompt": "root"}}}
            legacy = store.accept("legacy", "root", "v", config, None, "root", plan=plan)
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'legacy_scan',0,document FROM agent_plans WHERE run_id=?",
                           (legacy["run_id"], legacy["invocation_id"], legacy["run_id"]))
            store._dependency_plan_modes = True
            with patch.object(delivery, "create_event_plan", side_effect=RuntimeError("marker failed")):
                with self.assertRaisesRegex(RuntimeError, "marker failed"):
                    store.accept("new", "root", "v", config, None, "root", plan=plan)
            with store.transaction() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM agent_requests WHERE request_id='new'").fetchone()[0], 0)
            current = store.accept("new", "root", "v", config, None, "root", plan=plan)
            self.assertEqual(store.accept("new", "root", "v", config, None, "root", plan=plan)["invocation_id"], current["invocation_id"])
            self.assertEqual(store.accept("legacy", "root", "v", config, None, "root", plan=plan)["invocation_id"], legacy["invocation_id"])
            for row, expected in ((legacy, "legacy_scan"), (current, "event")):
                store.close_plan(row["run_id"])
                store.close_plan(row["run_id"])
                with store.transaction() as db:
                    self.assertEqual(delivery.plan_mode(db, row["run_id"], row["invocation_id"]),
                                     {"mode": expected, "ended": True})
            with store.transaction() as db:
                db.execute("DELETE FROM agent_dependency_plan_modes WHERE run_id=?", (current["run_id"],))
            with self.assertRaises(delivery.DependencyDeliveryError):
                store.accept("new", "root", "v", config, None, "root", plan=plan)

    def test_host_hook_rejects_orphaned_plan_and_allows_true_standalone(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}}
            plan = {"root": "root", "agents": {"root": {"config": config, "prompt": "root"},
                    "child": {"config": config, "prompt": "child"}}}
            root = store.accept("planned", "root", "v", config, None, "root", plan=plan)
            child = store.node(root, key="role:child", agent="child", config=config,
                               input={}, prompt="child", bindings=[])
            standalone = store.accept("standalone", "root", "v", config, None, "root")
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                           (root["run_id"], root["invocation_id"], root["run_id"]))
                db.execute("DELETE FROM agent_plans WHERE run_id=?", (root["run_id"],))
            store._terminal_hook = terminal_event_hook(store)
            for row in (root, child):
                with self.assertRaisesRegex(AgentConflictError, "orphaned plan"):
                    store.finish(row["invocation_id"], "failed", {"value": "local"})
                self.assertEqual(store.get(row["invocation_id"])["state"], "accepted")
            store.finish(standalone["invocation_id"], "failed", {"value": "local"})
            self.assertEqual(store.get(standalone["invocation_id"])["state"], "failed")
            with store.transaction() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_events").fetchone()[0], 0)

    def test_host_hook_preserves_legacy_replay_and_fails_closed_for_missing_event(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}}
            template = {"config": config, "prompt": "root"}
            plan = {"root": "root", "agents": {"root": template}}
            legacy = store.accept("legacy", "root", "v", config, None, "root", plan=plan)
            store.finish(legacy["invocation_id"], "succeeded", {"value": "old"})
            current = store.accept("current", "root", "v", config, None, "root", plan=plan)
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                for row, mode in ((legacy, "legacy_scan"), (current, "event")):
                    db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,?,0,document FROM agent_plans WHERE run_id=?",
                               (row["run_id"], row["invocation_id"], mode, row["run_id"]))
            store._terminal_hook = terminal_event_hook(store)
            store.finish(legacy["invocation_id"], "succeeded", {"value": "old"})
            store.finish(current["invocation_id"], "succeeded", {"value": "new"})
            with store.transaction() as db:
                self.assertIsNone(db.execute("SELECT 1 FROM agent_dependency_events WHERE event_id=?",
                                             (event_id_for(legacy["invocation_id"]),)).fetchone())
                self.assertIsNotNone(db.execute("SELECT 1 FROM agent_dependency_events WHERE event_id=?",
                                                (event_id_for(current["invocation_id"]),)).fetchone())
                db.execute("DELETE FROM agent_dependency_events WHERE event_id=?", (event_id_for(current["invocation_id"]),))
            with self.assertRaisesRegex(AgentConflictError, "missing on replay"):
                store.finish(current["invocation_id"], "succeeded", {"value": "new"})
            with store.transaction() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_events").fetchone()[0], 0)

    def test_store_terminal_hook_commits_with_finish_and_direct_terminal_node(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}}
            plan = {"root": "root", "agents": {
                role: {"config": config, "prompt": role} for role in ("root", "other")}}
            root = store.accept("request", "root", "v", config, None, "root", plan=plan)
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
            def fail(db, invocation_id, *, observed_result, replay):
                raise RuntimeError("terminal hook failed")
            store._terminal_hook = fail
            with self.assertRaisesRegex(RuntimeError, "terminal hook failed"):
                store.finish(root["invocation_id"], "succeeded", {"value": "done"})
            self.assertEqual(store.get(root["invocation_id"])["state"], "accepted")
            terminal = {"state": "failed", "result": {"value": "failed"}}
            with self.assertRaisesRegex(RuntimeError, "terminal hook failed"):
                store.node(root, key="role:other", agent="other", config=config, input={},
                           prompt="other", bindings=[], terminal=terminal)
            self.assertEqual(len(store.run_rows(root["run_id"])), 1)

            calls = []
            def hook(db, invocation_id, *, observed_result, replay):
                calls.append((invocation_id, replay))
                if replay and db.execute("SELECT 1 FROM agent_dependency_events WHERE event_id=?",
                                         (event_id_for(invocation_id),)).fetchone() is None:
                    raise AgentConflictError("missing original terminal event")
                record_terminal(store, db, invocation_id, observed_result=observed_result)
            store._terminal_hook = hook
            node = store.node(root, key="role:other", agent="other", config=config, input={},
                              prompt="other", bindings=[], terminal=terminal)
            store.finish(root["invocation_id"], "succeeded", {"value": "done"})
            store.finish(root["invocation_id"], "succeeded", {"value": "done"})
            store.node(root, key="role:other", agent="other", config=config, input={},
                       prompt="other", bindings=[], terminal=terminal)
            self.assertEqual(calls, [(node["invocation_id"], False), (root["invocation_id"], False),
                                     (root["invocation_id"], True), (node["invocation_id"], True)])
            with store.transaction() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_events").fetchone()[0], 2)
                db.execute("DELETE FROM agent_dependency_receipts WHERE event_id=?", (event_id_for(root["invocation_id"]),))
                db.execute("DELETE FROM agent_dependency_events WHERE event_id=?", (event_id_for(root["invocation_id"]),))
            with self.assertRaisesRegex(AgentConflictError, "missing original"):
                store.finish(root["invocation_id"], "succeeded", {"value": "done"})

    def test_terminal_and_complete_targets_commit_or_rollback_together(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}}
            plan = {"root": "root", "agents": {
                role: {"config": config, "prompt": role} for role in ("root", "a", "b")}}
            root = store.accept("request", "root", "v", config, None, "prompt", plan=plan)
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)

            def terminalize(db):
                db.execute("UPDATE agent_requests SET state='succeeded',result=? WHERE invocation_id=?",
                           (encode({"value": {"output": "done"}}), root["invocation_id"]))
                return record_terminal(store, db, root["invocation_id"])

            with self.assertRaisesRegex(RuntimeError, "interrupt"):
                with store.transaction() as db:
                    terminalize(db)
                    raise RuntimeError("interrupt")
            self.assertEqual(store.get(root["invocation_id"])["state"], "accepted")
            def interrupt_seal(db, event_id, scopes):
                db.execute("INSERT INTO agent_dependency_receipts(event_id,scope) VALUES (?,?)", (event_id, scopes[0]))
                raise RuntimeError("scope interrupted")

            with patch.object(delivery, "seal_targets", side_effect=interrupt_seal):
                with self.assertRaisesRegex(RuntimeError, "scope interrupted"):
                    with store.transaction() as db:
                        terminalize(db)
            self.assertEqual(store.get(root["invocation_id"])["state"], "accepted")
            with store.transaction() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_events").fetchone()[0], 0)
                self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_receipts").fetchone()[0], 0)
                event = terminalize(db)
                self.assertEqual(record_terminal(store, db, root["invocation_id"]), event)
                scopes = {row[0] for row in db.execute("SELECT scope FROM agent_dependency_receipts WHERE event_id=?", (event,))}
                self.assertEqual(scopes, {target_scope(root["run_id"], "a"), target_scope(root["run_id"], "b")})
            with store.transaction() as db:
                db.execute("DELETE FROM agent_dependency_receipts WHERE event_id=? AND scope=?",
                           (event, target_scope(root["run_id"], "a")))
                with self.assertRaisesRegex(AgentConflictError, "targets or receipts"):
                    record_terminal(store, db, root["invocation_id"])

    def test_wrong_frozen_root_is_rejected_before_event_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}}
            template = {"config": config, "prompt": "prompt"}
            plan = {"root": "root", "agents": {"root": template, "other": template}}
            root = store.accept("request", "root", "v", config, None, "prompt", plan=plan)
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("UPDATE agent_requests SET state='failed',result=? WHERE invocation_id=?",
                           (encode({"failure": "local"}), root["invocation_id"]))
                db.execute("UPDATE agent_plans SET document=? WHERE run_id=?",
                           (encode({**plan, "root": "other"}), root["run_id"]))
                with self.assertRaisesRegex(AgentConflictError, "frozen plan"):
                    record_terminal(store, db, root["invocation_id"])
                self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_events").fetchone()[0], 0)

    def test_standalone_terminal_has_durable_empty_target_set(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            root = store.accept("request", "root", "v", {"budget": {"seconds": 100}}, None, "prompt")
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("UPDATE agent_requests SET state='failed',result=? WHERE invocation_id=?",
                           (encode({"failure": "local"}), root["invocation_id"]))
                event = record_terminal(store, db, root["invocation_id"])
                self.assertEqual(record_terminal(store, db, root["invocation_id"]), event)
                self.assertEqual(db.execute("SELECT count(*) FROM agent_dependency_receipts WHERE event_id=?", (event,)).fetchone()[0], 0)

    def test_sdk_source_replays_after_cancel_flag_changes_and_freezes_plan(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            config = {"budget": {"seconds": 100}}
            template = {"config": config, "prompt": "prompt"}
            plan = {"root": "root", "agents": {"root": template, "other": template}}
            root = store.accept("request", "root", "v", config, None, "prompt", plan=plan)
            store.stage(root["invocation_id"], {"execution_id": "execution", "correlation_id": root["run_id"],
                                               "causation_id": None}, 0)
            native = ExecutionResultV2(result_id="result", execution_id="execution", status="succeeded",
                attempt=1, fence=1, effect_ids=[], started_at=1.0, completed_at=2.0,
                correlation_id=root["run_id"], causation_id=None,
                value={"outcome": "succeeded"}, error=None).to_dict()
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("UPDATE agent_requests SET state='succeeded',result=? WHERE invocation_id=?",
                           (encode(native), root["invocation_id"]))
                event = record_terminal(store, db, root["invocation_id"], observed_result=native)
            store.cancel(root["invocation_id"])
            reopened = AgentStore(store.path)
            with reopened.transaction() as db:
                self.assertEqual(record_terminal(reopened, db, root["invocation_id"]), event)
                changed = {"root": "root", "agents": {"root": template,
                           "other": {"config": config, "prompt": "changed"}}}
                db.execute("UPDATE agent_plans SET document=? WHERE run_id=?", (encode(changed), root["run_id"]))
                with self.assertRaises(AgentConflictError):
                    record_terminal(reopened, db, root["invocation_id"])


if __name__ == "__main__":
    unittest.main()
