"""Create terminal-fact events and their complete target scope set atomically.

These primitives are not yet wired to Agent host terminal transitions.
"""
from __future__ import annotations

import json

from . import dependency_delivery as delivery
from .dependency_facts import terminal_fact
from .store import AgentConflictError, encode


def event_id_for(invocation_id):
    """Use the immutable invocation identity as the terminal-event namespace."""
    if type(invocation_id) is not str or not invocation_id:
        raise ValueError("invocation_id must be a nonempty string")
    return encode(["agent-terminal-v1", invocation_id])


def target_scope(run_id, role):
    if any(type(value) is not str or not value for value in (run_id, role)):
        raise ValueError("run_id and role must be nonempty strings")
    return encode(["agent-plan-target-v1", run_id, role])


def terminal_event_hook(store):
    """Build the host hook; callers must establish schema, mode and host lock.

    A legacy plan stays scan-only for its whole lifetime. A replay of a new
    plan's terminal fact cannot manufacture a missing historical event.
    Standalone invocations have no plan targets and need no dependency event.
    """
    def hook(db, invocation_id, *, observed_result, replay):
        table = store._table(db, invocation_id)
        row = db.execute(f"SELECT run_id FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone()
        plan = db.execute("SELECT root_invocation_id FROM agent_plans WHERE run_id=?", (row[0],)).fetchone()
        if plan is None:
            if (table != "agent_requests"
                    or db.execute("SELECT 1 FROM agent_node_meta WHERE invocation_id=?", (invocation_id,)).fetchone()
                    or db.execute("SELECT 1 FROM agent_dependency_plan_modes WHERE run_id=? OR root_invocation_id=?",
                                  (row[0], invocation_id)).fetchone()):
                raise AgentConflictError("invocation has orphaned plan metadata")
            return
        mode = delivery.plan_mode(db, row[0], plan[0])
        if mode["mode"] == "legacy_scan":
            return
        if replay and db.execute("SELECT 1 FROM agent_dependency_events WHERE event_id=?",
                                 (event_id_for(invocation_id),)).fetchone() is None:
            raise AgentConflictError("original dependency event is missing on replay")
        record_terminal(store, db, invocation_id, observed_result=observed_result)
    return hook


def record_terminal(store, db, invocation_id, *, observed_result=None):
    """Record the terminal fact and every frozen-plan target in one transaction.

    The caller must hold the same Agent control writer transaction that wrote
    the terminal state. For an exact replay, the content and complete scope
    set must still match. An event with no plan or no target has an empty scope
    set; absence of receipts is complete because event and scopes commit as a
    single transaction. The actual SDK result is not inferred from an intent.
    """
    identity = event_id_for(invocation_id)
    existing_event = db.execute("SELECT content,targets FROM agent_dependency_events WHERE event_id=?",
                                (identity,)).fetchone()
    if existing_event is not None and existing_event[1] is None:
        raise AgentConflictError("existing dependency event has unsealed targets")
    previous = None if existing_event is None else json.loads(existing_event[0])
    if (observed_result is None and previous is not None
            and previous.get("source", {}).get("kind") == "sdk_result_observation"):
        # This is the already-recorded observation, not a fresh SDK query.
        observed_result = previous["result"]
    fact = terminal_fact(store, db, invocation_id, observed_result=observed_result,
                         _replay=previous is not None)
    plan_row = db.execute("SELECT document,root_invocation_id FROM agent_plans WHERE run_id=?",
                          (fact["run_id"],)).fetchone()
    targets = set()
    plan = None
    if plan_row is not None:
        try:
            plan = json.loads(plan_row[0])
            agents, root = plan["agents"], plan["root"]
            root_row = db.execute("SELECT agent FROM agent_requests WHERE run_id=? AND invocation_id=?",
                                  (fact["run_id"], plan_row[1])).fetchone()
            if (type(agents) is not dict or type(root) is not str or root not in agents
                    or root_row is None or root_row[0] != root
                    or any(type(role) is not str or not role for role in agents)
                    or any(type(template) is not dict or type(template.get("config")) is not dict
                           or type(template.get("prompt")) is not str for template in agents.values())):
                raise ValueError("invalid agent plan")
            targets = {target_scope(fact["run_id"], role) for role in agents if role != root}
        except (KeyError, TypeError, ValueError) as exc:
            raise AgentConflictError("invalid frozen plan for dependency event") from exc
    fact["frozen_plan"] = plan
    delivery.put_event(db, identity, fact)
    delivery.seal_targets(db, identity, sorted(targets))
    return identity
