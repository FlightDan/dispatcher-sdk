"""Dependency inbox primitives with synthetic Agent control facts only."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.agents import dependency_delivery as delivery
from dispatcher_sdk.agents.application import AgentApp
from dispatcher_sdk.agents.dependency_consumer import consume_target
from dispatcher_sdk.agents.dependency_producer import record_terminal, target_scope
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore, encode


class DependencyConsumerTests(unittest.TestCase):
    def test_two_producers_lost_ack_and_frozen_plan_conflict(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            app = AgentApp.__new__(AgentApp)
            app.store = store
            simple = {"budget": {"seconds": 100}, "dependencies": [], "inputs": {}}
            consumer = {**simple, "inputs": {"left": {"ref": "a.output"},
                                            "right": {"ref": "b.output"}}}
            plan = {"root": "root", "agents": {
                "root": {"config": simple, "prompt": "root"},
                "a": {"config": simple, "prompt": "a"},
                "b": {"config": simple, "prompt": "b"},
                "consumer": {"config": consumer, "prompt": "consumer"}}}
            root = store.accept("request", "root", "v", simple, None, "root", plan=plan)
            producers = {role: store.node(root, key="role:" + role, agent=role,
                        config=simple, input={}, prompt=role, bindings=[]) for role in ("a", "b")}
            scope = target_scope(root["run_id"], "consumer")
            now = [100.0]
            with patch.object(delivery, "_monotonic_time", side_effect=lambda: now[0]):
                with store.transaction() as db:
                    delivery.initialize_dependency_store(db)
                    db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                               (root["run_id"], root["invocation_id"], root["run_id"]))
                    epoch = delivery.begin_host_epoch(db)

                def finish(role):
                    with store.transaction() as db:
                        db.execute("UPDATE agent_nodes SET state='succeeded',result=? WHERE invocation_id=?",
                                   (encode({"value": {"output": role.upper()}}), producers[role]["invocation_id"]))
                        return record_terminal(store, db, producers[role]["invocation_id"])

                first_event = finish("a")
                with store.transaction() as db:
                    first_token = delivery.claim_delivery(db, first_event, scope, "host", expected_epoch=epoch, lease_seconds=1)
                first = consume_target(app, first_event, scope, "host", first_token, epoch=epoch)
                self.assertEqual(first["outcome"], {"decision": "waiting", "node": None})
                self.assertFalse(any(row["agent"] == "consumer" for row in store.run_rows(root["run_id"])))
                with store.transaction() as db:
                    delivery.acknowledge_delivery(db, first_event, scope, "host", first_token, expected_epoch=epoch)

                second_event = finish("b")
                # Dynamic work in the same Run is outside the consumer's
                # binding scope and must not need a dependency event here.
                store.node(root, key="dynamic:unrelated", agent="other", config=simple,
                           input={}, prompt="other", bindings=[], terminal={
                               "state": "failed", "result": {"value": "unrelated"}})
                with store.transaction() as db:
                    token = delivery.claim_delivery(db, second_event, scope, "host", expected_epoch=epoch, lease_seconds=1)
                    db.execute("UPDATE agent_nodes SET result=? WHERE invocation_id=?",
                               (encode({"value": {"output": "tampered"}}), producers["a"]["invocation_id"]))
                with self.assertRaises(AgentConflictError):
                    consume_target(app, second_event, scope, "host", token, epoch=epoch)
                self.assertFalse(any(row["agent"] == "consumer" for row in store.run_rows(root["run_id"])))
                with store.transaction() as db:
                    db.execute("UPDATE agent_nodes SET result=? WHERE invocation_id=?",
                               (encode({"value": {"output": "A"}}), producers["a"]["invocation_id"]))
                    db.execute("UPDATE agent_nodes SET config=? WHERE invocation_id=?",
                               (encode({**simple, "tags": {"tampered": True}}), producers["a"]["invocation_id"]))
                with self.assertRaises(AgentConflictError):
                    consume_target(app, second_event, scope, "host", token, epoch=epoch)
                with store.transaction() as db:
                    db.execute("UPDATE agent_nodes SET config=? WHERE invocation_id=?",
                               (encode(simple), producers["a"]["invocation_id"]))
                    changed = {**plan, "agents": {**plan["agents"], "consumer": {"config": consumer, "prompt": "changed"}}}
                    db.execute("UPDATE agent_plans SET document=? WHERE run_id=?", (encode(changed), root["run_id"]))
                with self.assertRaises(delivery.DependencyDeliveryError):
                    consume_target(app, second_event, scope, "host", token, epoch=epoch)
                with store.transaction() as db:
                    self.assertFalse(delivery.inspect_receipt(db, second_event, scope)["consumed"])
                    db.execute("UPDATE agent_plans SET document=? WHERE run_id=?", (encode(plan), root["run_id"]))
                with patch.object(delivery, "consume_delivery", side_effect=RuntimeError("consume interrupted")):
                    with self.assertRaisesRegex(RuntimeError, "consume interrupted"):
                        consume_target(app, second_event, scope, "host", token, epoch=epoch)
                self.assertFalse(any(row["agent"] == "consumer" for row in store.run_rows(root["run_id"])))
                with store.transaction() as db:
                    self.assertFalse(delivery.inspect_receipt(db, second_event, scope)["consumed"])
                applied = consume_target(app, second_event, scope, "host", token, epoch=epoch)
                self.assertTrue(applied["first_consumption"])
                node = applied["outcome"]["node"]
                self.assertEqual(node["input"], {"left": "A", "right": "B"})
                self.assertEqual({item["invocation_id"] for item in node["bindings"]},
                                 {item["invocation_id"] for item in producers.values()})

                # The consumption committed but its acknowledgement was lost.
                now[0] = 102.0
                with store.transaction() as db:
                    replay_token = delivery.claim_delivery(db, second_event, scope, "host", expected_epoch=epoch, lease_seconds=1)
                    db.execute("UPDATE agent_node_bindings SET document=? WHERE invocation_id=?",
                               (encode([]), node["invocation_id"]))
                with self.assertRaises(AgentConflictError):
                    consume_target(app, second_event, scope, "host", replay_token, epoch=epoch)
                with store.transaction() as db:
                    db.execute("UPDATE agent_node_bindings SET document=? WHERE invocation_id=?",
                               (encode(node["bindings"]), node["invocation_id"]))
                    db.execute("UPDATE agent_nodes SET config=? WHERE invocation_id=?",
                               (encode({**consumer, "budget": {"seconds": 999}}), node["invocation_id"]))
                with self.assertRaises(AgentConflictError):
                    consume_target(app, second_event, scope, "host", replay_token, epoch=epoch)
                with store.transaction() as db:
                    db.execute("UPDATE agent_nodes SET config=? WHERE invocation_id=?",
                               (encode(consumer), node["invocation_id"]))
                    db.execute("UPDATE agent_node_meta SET depth=1 WHERE invocation_id=?", (node["invocation_id"],))
                with self.assertRaises(AgentConflictError):
                    consume_target(app, second_event, scope, "host", replay_token, epoch=epoch)
                with store.transaction() as db:
                    db.execute("UPDATE agent_node_meta SET depth=0 WHERE invocation_id=?", (node["invocation_id"],))
                    db.execute("UPDATE agent_dependency_receipts SET outcome=? WHERE event_id=? AND scope=?",
                               (encode({"decision": "staged", "node": None}), second_event, scope))
                with self.assertRaises(AgentConflictError):
                    consume_target(app, second_event, scope, "host", replay_token, epoch=epoch)
                with store.transaction() as db:
                    db.execute("UPDATE agent_dependency_receipts SET outcome=? WHERE event_id=? AND scope=?",
                               (encode(applied["outcome"]), second_event, scope))
                store.node(root, key="dynamic:later", agent="other", config=simple,
                           input={}, prompt="other", bindings=[], terminal={
                               "state": "failed", "result": {"value": "later"}})
                store.node(root, key="dynamic:later-a", agent="a", config=simple,
                           input={}, prompt="a", bindings=[], terminal={
                               "state": "failed", "result": {"value": "unrelated duplicate"}})
                with patch.object(app, "_stage_ready_node", side_effect=AssertionError("planner must not replay")):
                    replay = consume_target(app, second_event, scope, "host", replay_token, epoch=epoch)
                self.assertFalse(replay["first_consumption"])
                self.assertEqual(replay["outcome"], applied["outcome"])
                with store.transaction() as db:
                    delivery.acknowledge_delivery(db, second_event, scope, "host", replay_token, expected_epoch=epoch)
                # A later event sees the existing target; a later, unbound
                # duplicate producer must not rewrite or block that outcome.
                store.finish(root["invocation_id"], "succeeded", {"value": {"output": "root"}})
                with store.transaction() as db:
                    root_event = record_terminal(store, db, root["invocation_id"])
                    root_token = delivery.claim_delivery(db, root_event, scope, "host", expected_epoch=epoch, lease_seconds=1)
                existing = consume_target(app, root_event, scope, "host", root_token, epoch=epoch)
                self.assertEqual(existing["outcome"]["decision"], "existing")
                self.assertEqual(existing["outcome"]["node"]["invocation_id"], node["invocation_id"])
                self.assertEqual(sum(row["agent"] == "consumer" for row in store.run_rows(root["run_id"])), 1)

    def test_existing_terminal_successor_requires_matching_terminal_fact(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            app = AgentApp.__new__(AgentApp)
            app.store = store
            config = {"budget": {"seconds": 100}, "dependencies": [], "inputs": {}}
            plan = {"root": "root", "agents": {
                "root": {"config": config, "prompt": "root"},
                "target": {"config": config, "prompt": "target"}}}
            root = store.accept("request", "root", "v", config, None, "root", plan=plan)
            terminal = {"state": "failed", "result": {"value": {"failure": "example"}}}
            node = store.node(root, key="role:target", agent="target", config=config,
                              input={}, prompt="target", bindings=[], terminal=terminal)
            store.finish(root["invocation_id"], "succeeded", {"value": {"output": "root"}})
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                           (root["run_id"], root["invocation_id"], root["run_id"]))
                epoch = delivery.begin_host_epoch(db)
                event = record_terminal(store, db, root["invocation_id"])
                record_terminal(store, db, node["invocation_id"])
                scope = target_scope(root["run_id"], "target")
                token = delivery.claim_delivery(db, event, scope, "host", expected_epoch=epoch, lease_seconds=10)
                db.execute("UPDATE agent_nodes SET result=? WHERE invocation_id=?",
                           (encode({"value": "tampered"}), node["invocation_id"]))
            with self.assertRaises(AgentConflictError):
                consume_target(app, event, scope, "host", token, epoch=epoch)
            with store.transaction() as db:
                self.assertFalse(delivery.inspect_receipt(db, event, scope)["consumed"])
                db.execute("UPDATE agent_nodes SET result=? WHERE invocation_id=?",
                           (encode(terminal["result"]), node["invocation_id"]))
                db.execute("UPDATE agent_dependency_plan_modes SET mode='legacy_scan' WHERE run_id=?", (root["run_id"],))
            with self.assertRaisesRegex(AgentConflictError, "legacy scan"):
                consume_target(app, event, scope, "host", token, epoch=epoch)
            with store.transaction() as db:
                self.assertFalse(delivery.inspect_receipt(db, event, scope)["consumed"])
                db.execute("UPDATE agent_dependency_plan_modes SET mode='event' WHERE run_id=?", (root["run_id"],))
            consumed = consume_target(app, event, scope, "host", token, epoch=epoch)
            self.assertEqual(consumed["outcome"]["decision"], "existing")
            self.assertEqual(consumed["outcome"]["node"]["terminal"], terminal)
            with store.transaction() as db:
                db.execute("UPDATE agent_dependency_receipts SET outcome=? WHERE event_id=? AND scope=?",
                           (encode({"decision": "terminal", "node": {**consumed["outcome"]["node"], "state": "succeeded"}}),
                            event, scope))
            with self.assertRaises(AgentConflictError):
                consume_target(app, event, scope, "host", token, epoch=epoch)

    def test_new_terminal_successor_and_event_commit_or_rollback_together(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            app = AgentApp.__new__(AgentApp)
            app.store = store
            config = {"budget": {"seconds": 100}, "dependencies": [], "inputs": {}}
            target = {**config, "inputs": {"value": {"ref": "root.output"}}}
            plan = {"root": "root", "agents": {
                "root": {"config": config, "prompt": "root"},
                "target": {"config": target, "prompt": "target"}}}
            root = store.accept("request", "root", "v", config, None, "root", plan=plan)
            store.finish(root["invocation_id"], "failed", {"value": {"failure": "source"}})
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                           (root["run_id"], root["invocation_id"], root["run_id"]))
                epoch = delivery.begin_host_epoch(db)
                event = record_terminal(store, db, root["invocation_id"])
                scope = target_scope(root["run_id"], "target")
                token = delivery.claim_delivery(db, event, scope, "host", expected_epoch=epoch, lease_seconds=10)
            original = record_terminal
            def interrupt_successor(store_arg, db, invocation_id, **kwargs):
                if invocation_id != root["invocation_id"]:
                    raise RuntimeError("terminal event interrupted")
                return original(store_arg, db, invocation_id, **kwargs)
            with patch("dispatcher_sdk.agents.dependency_producer.record_terminal", side_effect=interrupt_successor):
                with self.assertRaisesRegex(RuntimeError, "terminal event interrupted"):
                    consume_target(app, event, scope, "host", token, epoch=epoch)
            self.assertFalse(any(row["agent"] == "target" for row in store.run_rows(root["run_id"])))
            with store.transaction() as db:
                self.assertFalse(delivery.inspect_receipt(db, event, scope)["consumed"])
            consumed = consume_target(app, event, scope, "host", token, epoch=epoch)
            self.assertEqual(consumed["outcome"]["decision"], "terminal")
            node = consumed["outcome"]["node"]
            self.assertEqual(node["terminal"]["result"]["value"]["failure"]["code"], "upstream_failure")
            with store.transaction() as db:
                from dispatcher_sdk.agents.dependency_producer import event_id_for
                self.assertIsNotNone(db.execute("SELECT 1 FROM agent_dependency_events WHERE event_id=?",
                                               (event_id_for(node["invocation_id"]),)).fetchone())
                self.assertTrue(delivery.inspect_receipt(db, event, scope)["consumed"])

    def test_closed_plan_does_not_require_unconsumed_producer_facts(self):
        with tempfile.TemporaryDirectory() as directory:
            store = AgentStore(Path(directory) / "control.sqlite3")
            app = AgentApp.__new__(AgentApp)
            app.store = store
            config = {"budget": {"seconds": 100}, "dependencies": [], "inputs": {}}
            target = {**config, "inputs": {"value": {"ref": "other.output"}}}
            plan = {"root": "root", "agents": {
                "root": {"config": config, "prompt": "root"},
                "other": {"config": config, "prompt": "other"},
                "target": {"config": target, "prompt": "target"}}}
            root = store.accept("request", "root", "v", config, None, "root", plan=plan)
            store.node(root, key="role:other", agent="other", config=config,
                       input={}, prompt="other", bindings=[], terminal={"state": "failed", "result": {}})
            store.finish(root["invocation_id"], "succeeded", {"value": "done"})
            with store.transaction() as db:
                delivery.initialize_dependency_store(db)
                db.execute("INSERT INTO agent_dependency_plan_modes SELECT ?,?,'event',0,document FROM agent_plans WHERE run_id=?",
                           (root["run_id"], root["invocation_id"], root["run_id"]))
                epoch = delivery.begin_host_epoch(db)
                event = record_terminal(store, db, root["invocation_id"])
                scope = target_scope(root["run_id"], "target")
                token = delivery.claim_delivery(db, event, scope, "host", expected_epoch=epoch, lease_seconds=10)
            with store.transaction() as db:
                delivery.end_marked_plan(db, root["run_id"], root["invocation_id"])
            consumed = consume_target(app, event, scope, "host", token, epoch=epoch)
            self.assertEqual(consumed["outcome"], {"decision": "plan_closed", "node": None})


if __name__ == "__main__":
    unittest.main()
