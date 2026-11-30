"""Transactional dependency-event consumption, pending host integration."""
from __future__ import annotations

import json

from . import dependency_delivery as delivery
from .bindings import BindingError, resolve_bindings
from .dependency_producer import event_id_for, record_terminal, target_scope, terminal_event_hook
from .store import AgentConflictError, encode


def _validate_outcome(outcome):
    if type(outcome) is not dict or set(outcome) != {"decision", "node"}:
        raise AgentConflictError("invalid durable dependency outcome")
    decision, node = outcome["decision"], outcome["node"]
    if type(decision) is not str:
        raise AgentConflictError("invalid durable dependency decision")
    if decision in {"waiting", "plan_closed"}:
        if node is not None:
            raise AgentConflictError("dependency outcome unexpectedly has a successor")
        return
    if (decision not in {"staged", "existing", "terminal"} or type(node) is not dict
            or set(node) != {"invocation_id", "state", "plan_key", "input", "bindings", "terminal"}
            or any(type(node[key]) is not str or not node[key] for key in ("invocation_id", "state", "plan_key"))
            or type(node["bindings"]) is not list
            or any(type(item) is not dict or type(item.get("invocation_id")) is not str
                   or not item["invocation_id"] for item in node["bindings"])
            or (decision == "terminal" and node["terminal"] is None)
            or (decision == "staged" and (node["terminal"] is not None or node["state"] != "accepted"))
            or (node["terminal"] is not None and (type(node["terminal"]) is not dict
                or node["terminal"].get("state") != node["state"]))):
        raise AgentConflictError("invalid durable dependency successor")


def _candidate_snapshot(app, db, run_id, scope, *, roles, problem_id, selected=None):
    """Validate only facts in the resolver's scope, or saved replay sources."""
    candidates = []
    for table in ("agent_requests", "agent_nodes"):
        rows = db.execute(f"SELECT * FROM {table} WHERE run_id=?", (run_id,)).fetchall()
        for raw in rows:
            row = app.store._request(raw, db)
            if (row["agent"] not in roles or row["problem_id"] != problem_id
                    or row["round"] != 0
                    or (selected is not None and row["invocation_id"] not in selected)):
                continue
            if row["state"] in {"succeeded", "failed", "cancelled", "recovery_required"}:
                source_event = event_id_for(row["invocation_id"])
                source_row = db.execute("SELECT content FROM agent_dependency_events WHERE event_id=?",
                                        (source_event,)).fetchone()
                if source_row is None:
                    raise delivery.DependencyDeliveryError("terminal candidate has no dependency event")
                if record_terminal(app.store, db, row["invocation_id"]) != source_event:
                    raise AgentConflictError("terminal candidate identity conflicts")
                delivery.receive_event(db, source_event, scope, json.loads(source_row[0]))
            values = db.execute("""SELECT a.name,a.value,
                COALESCE((SELECT MAX(v.version) FROM agent_artifact_versions v
                          WHERE v.invocation_id=a.invocation_id AND v.name=a.name), 1) AS version
                FROM agent_artifacts a WHERE a.invocation_id=?""", (row["invocation_id"],)).fetchall()
            candidates.append({**row,
                "artifacts": {item["name"]: json.loads(item["value"]) for item in values},
                "artifact_versions": {item["name"]: item["version"] for item in values}})
    return candidates


def _validate_node(app, db, saved, fact, target, candidates):
    if saved is None:
        return
    table = app.store._table(db, saved["invocation_id"])
    node = app.store._request(db.execute(f"SELECT * FROM {table} WHERE invocation_id=?",
                              (saved["invocation_id"],)).fetchone(), db)
    if any(encode(node[key]) != encode(saved[key]) for key in ("plan_key", "input", "bindings")):
        raise AgentConflictError("saved successor intent conflicts with its durable outcome")
    plan = fact["frozen_plan"]
    template = plan["agents"][target]
    content = node["content"]
    root = app.store._request(db.execute(
        "SELECT * FROM agent_requests WHERE invocation_id=?", (fact["root_invocation_id"],)).fetchone(), db)
    if (table != "agent_nodes" or node["agent"] != target or node["plan_key"] != "role:" + target
            or node["run_id"] != root["run_id"] or node["root_invocation_id"] != root["invocation_id"]
            or node["problem_id"] != root["problem_id"] or node["round"] != 0
            or node["parent_invocation_id"] is not None or node["depth"] != 0
            or node["config_version"] != root["config_version"]
            or encode(node["config"]) != encode(template["config"])
            or node["prompt"] != template["prompt"]
            or encode(content.get("config")) != encode(template["config"])
            or content.get("prompt") != template["prompt"]
            or content.get("agent") != target or content.get("config_version") != root["config_version"]
            or content.get("key") != node["plan_key"] or content.get("round") != node["round"]
            or content.get("parent_invocation_id") is not None or content.get("depth") != 0
            or encode(content.get("input")) != encode(node["input"])
            or encode(content.get("bindings")) != encode(node["bindings"])
            or encode(content.get("terminal")) != encode(saved["terminal"])):
        raise AgentConflictError("successor intent conflicts with its frozen plan")
    if "terminal" in content:
        terminal = content["terminal"]
        if (type(terminal) is not dict or set(terminal) != {"state", "result"}
                or terminal["state"] not in {"failed", "cancelled"}
                or node["state"] != terminal["state"]
                or encode(node["result"]) != encode(terminal["result"])):
            raise AgentConflictError("terminal successor conflicts with its admission fact")
        source_event = event_id_for(node["invocation_id"])
        source_row = db.execute("SELECT content FROM agent_dependency_events WHERE event_id=?",
                                (source_event,)).fetchone()
        if source_row is None or record_terminal(app.store, db, node["invocation_id"]) != source_event:
            raise AgentConflictError("terminal successor has no matching dependency event")
        return
    bindings = node["bindings"]
    if type(bindings) is not list or any(type(item) is not dict or type(item.get("invocation_id")) is not str for item in bindings):
        raise AgentConflictError("successor bindings are invalid")
    source_ids = {item["invocation_id"] for item in bindings}
    selected = [candidate for candidate in candidates if candidate["invocation_id"] in source_ids]
    try:
        inputs, expected = resolve_bindings(template["config"], selected,
            run_id=node["run_id"], problem_id=node["problem_id"], round=node["round"])
    except (BindingError, ValueError) as exc:
        raise AgentConflictError("successor bindings do not resolve to recorded producers") from exc
    if encode(inputs) != encode(node["input"]) or encode(expected) != encode(bindings):
        raise AgentConflictError("successor bindings or input conflict with recorded producers")


def consume_target(app, event_id, scope, owner, token, *, epoch):
    """Consume a scoped event and stage its successor in one control commit.

    This function performs no SDK calls. The host must submit a newly staged
    successor only after the returned transaction commits and must separately
    acknowledge the delivery. A replay returns the saved outcome and does not
    run the planner again. The host must hold its exclusive lock and epoch.
    """
    with app.store.transaction() as db:
        event_row = db.execute("SELECT content FROM agent_dependency_events WHERE event_id=?",
                               (event_id,)).fetchone()
        if event_row is None:
            raise delivery.DependencyDeliveryError("unknown dependency event")
        try:
            fact = json.loads(event_row[0])
            parts = json.loads(scope)
            if (type(parts) is not list or len(parts) != 3 or parts[0] != "agent-plan-target-v1"
                    or scope != target_scope(parts[1], parts[2]) or fact["run_id"] != parts[1]):
                raise ValueError("invalid scope")
        except (KeyError, TypeError, ValueError) as exc:
            raise AgentConflictError("dependency event scope is invalid") from exc
        mode = delivery.plan_mode(db, fact["run_id"], fact["root_invocation_id"])
        if mode["mode"] != "event":
            raise AgentConflictError("legacy scan plans cannot consume dependency events")
        # Revalidates the stored source fact, complete sealed scope set, and
        # exact frozen plan against the current control state before planning.
        if record_terminal(app.store, db, fact["invocation_id"]) != event_id:
            raise AgentConflictError("dependency event identity conflicts")
        delivery.receive_event(db, event_id, scope, fact)
        delivery.validate_lease(db, event_id, scope, owner, token, expected_epoch=epoch)
        receipt = delivery.inspect_receipt(db, event_id, scope)
        if receipt is None:
            raise delivery.DependencyDeliveryError("dependency receipt is missing")
        from .application import _dependencies
        roles = _dependencies(fact["frozen_plan"]["agents"][parts[2]]["config"])
        if receipt["consumed"]:
            outcome = receipt["outcome"]
            _validate_outcome(outcome)
            saved = outcome["node"]
            selected = set() if saved is None else {item["invocation_id"] for item in saved["bindings"]}
            candidates = _candidate_snapshot(app, db, parts[1], scope, roles=roles,
                                             problem_id=fact["problem_id"], selected=selected)
        else:
            decision = app._stage_ready_node(db, parts[1], target=parts[2])
            node = decision["node"]
            if decision["decision"] == "terminal":
                # This node was inserted by this planner call in the current
                # writer transaction. Its terminal event must commit with it.
                terminal_event_hook(app.store)(db, node["invocation_id"], observed_result=None, replay=False)
            outcome = {"decision": decision["decision"], "node": None if node is None else {
                "invocation_id": node["invocation_id"], "state": node["state"],
                "plan_key": node["plan_key"], "input": node["input"], "bindings": node["bindings"],
                "terminal": node["content"].get("terminal")}}
            _validate_outcome(outcome)
            if decision["decision"] == "plan_closed":
                candidates = []
            else:
                selected = (None if decision["decision"] != "existing" else
                            {item["invocation_id"] for item in outcome["node"]["bindings"]})
                candidates = _candidate_snapshot(app, db, parts[1], scope, roles=roles,
                                                 problem_id=fact["problem_id"], selected=selected)
        _validate_node(app, db, outcome["node"], fact, parts[2], candidates)
        created = delivery.consume_delivery(db, event_id, scope, owner, token, outcome, expected_epoch=epoch)
        return {"first_consumption": created, "outcome": outcome}
