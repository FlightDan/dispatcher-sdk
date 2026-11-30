"""Transactional control-condition wakeups, pending host integration."""
from __future__ import annotations

import time

from . import dependency_delivery as delivery
from .dependency_producer import terminal_event_hook
from .permissions import permissions_status
from .store import AgentConflictError


def wake_control_target(app, run_id, target):
    """Settle one event-plan target only for a current control condition.

    The caller owns host synchronization. No SDK calls occur in this function;
    the returned decision becomes actionable only after the transaction commits.
    """
    with app.store.transaction() as db:
        plan = app.store._plan(db.execute(
            "SELECT * FROM agent_plans WHERE run_id=?", (run_id,)).fetchone())
        if plan is None:
            raise delivery.DependencyDeliveryError("unknown dependency plan")
        mode = delivery.plan_mode(db, run_id, plan["root_invocation_id"])
        if mode["mode"] != "event":
            raise delivery.DependencyDeliveryError("control wake requires an event plan")
        if plan["closed"]:
            return {"decision": "plan_closed", "node": None}
        document = plan["document"]
        if (type(document) is not dict or type(document.get("agents")) is not dict
                or target not in document["agents"] or target == document.get("root")):
            raise AgentConflictError("invalid control wake target")
        raw = db.execute("SELECT * FROM agent_requests WHERE run_id=? AND invocation_id=?",
                         (run_id, plan["root_invocation_id"])).fetchone()
        if raw is None:
            raise AgentConflictError("control wake root identity is inconsistent")
        root = app.store._request(raw, db)
        if not (root["cancel_requested"] or root["state"] == "cancelled"
                or time.time() >= root["deadline"] or permissions_status(db, target)["denied"]):
            return {"decision": "waiting", "node": None}
        decision = app._stage_ready_node(db, run_id, target=target)
        if decision["decision"] == "terminal":
            # A configured store hook may already have created this same fact.
            # The guarded hook verifies exact replay or creates it in this commit.
            terminal_event_hook(app.store)(db, decision["node"]["invocation_id"],
                                           observed_result=None, replay=False)
        elif decision["decision"] == "existing" and decision["node"]["state"] in {
                "succeeded", "failed", "cancelled", "recovery_required"}:
            # Existing terminal work must have its original event. Replaying
            # a wake must never manufacture an event lost from durable state.
            terminal_event_hook(app.store)(db, decision["node"]["invocation_id"],
                                           observed_result=None, replay=True)
        elif decision["decision"] != "existing":
            raise AgentConflictError("control wake produced an unexpected planner decision")
        return decision
