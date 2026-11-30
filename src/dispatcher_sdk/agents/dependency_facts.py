"""Capture Agent-owned terminal facts for durable dependency delivery.

The command is an intent, not proof of SDK execution. This module does not
query the SDK or claim that a local fact establishes native settlement.
"""
from __future__ import annotations

import json
import os

from .store import AgentConflictError, encode


_TERMINAL = frozenset({"succeeded", "failed", "cancelled", "recovery_required"})


def terminal_fact(store, db, invocation_id, *, observed_result=None, _replay=False):
    """Capture one terminal control fact under the caller's transaction.

    Call after the invocation and node metadata are written in this same
    uncommitted transaction. Artifact snapshots include their actual version,
    with version 1 for a pre-versioning artifact. No SDK identity is inferred
    from the persisted command intent. If supplied, ``observed_result`` must
    come directly from an SDK observation made before this transaction; this
    function validates its contents but cannot authenticate the caller.
    """
    if not db.in_transaction:
        raise ValueError("terminal fact requires an active control transaction")
    main = next((item[2] for item in db.execute("PRAGMA database_list") if item[1] == "main"), None)
    if not main or not os.path.samefile(main, store.path):
        raise ValueError("terminal fact transaction belongs to a different control store")
    table = store._table(db, invocation_id)
    row = store._request(db.execute(
        f"SELECT * FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone(), db)
    if row["state"] not in _TERMINAL:
        raise ValueError("invocation has no terminal control fact")
    meta = db.execute("SELECT * FROM agent_node_meta WHERE invocation_id=?", (invocation_id,)).fetchone()
    plan = db.execute("SELECT root_invocation_id FROM agent_plans WHERE run_id=?", (row["run_id"],)).fetchone()
    if table == "agent_nodes":
        if meta is None or plan is None or meta["root_invocation_id"] != plan[0] or meta["problem_id"] != row["run_id"]:
            raise AgentConflictError("terminal node metadata or plan is missing or inconsistent")
        root = db.execute("SELECT 1 FROM agent_requests WHERE invocation_id=? AND run_id=?",
                          (meta["root_invocation_id"], row["run_id"])).fetchone()
        if root is None:
            raise AgentConflictError("terminal node root is missing or inconsistent")
    elif plan is not None:
        if (meta is None or plan[0] != invocation_id or meta["root_invocation_id"] != invocation_id
                or meta["parent_invocation_id"] is not None or meta["problem_id"] != row["run_id"]
                or meta["round"] != 0 or meta["depth"] != 0 or meta["plan_key"] != "root"):
            raise AgentConflictError("terminal root metadata or plan is missing or inconsistent")
    elif meta is not None:
        raise AgentConflictError("standalone terminal root has unexpected node metadata")
    artifacts = {}
    for artifact in db.execute(
            "SELECT name,value FROM agent_artifacts WHERE invocation_id=? ORDER BY name",
            (invocation_id,)).fetchall():
        history = db.execute("""SELECT version,value FROM agent_artifact_versions
            WHERE invocation_id=? AND name=? ORDER BY version DESC LIMIT 1""",
            (invocation_id, artifact["name"])).fetchone()
        try:
            value = json.loads(artifact["value"])
            current_encoded = encode(value)
            history_encoded = None if history is None else encode(json.loads(history["value"]))
        except (TypeError, ValueError) as exc:
            raise AgentConflictError("invalid terminal artifact content") from exc
        if history is not None:
            if type(history["version"]) is not int or history["version"] < 1:
                raise AgentConflictError("invalid terminal artifact version")
            if history_encoded != current_encoded:
                raise AgentConflictError("terminal artifact conflicts with latest version")
        artifacts[artifact["name"]] = {
            "version": 1 if history is None else history["version"], "value": value}
    source = {"kind": "agent_control"}
    if observed_result is not None:
        from ..execution_kernel.contracts import ExecutionResultV2
        try:
            native = ExecutionResultV2.from_dict(observed_result)
            canonical_native = native.to_dict()
            expected_causation = (None if row["parent_invocation_id"] is None
                                  else "agent:" + row["parent_invocation_id"])
            command = row["command"]
            if (encode(canonical_native) != encode(row["result"])
                    or not isinstance(command, dict)
                    or command.get("execution_id") != native.execution_id
                    or command.get("correlation_id") != row["run_id"]
                    or native.correlation_id != row["run_id"]
                    or command.get("causation_id") != expected_causation
                    or native.causation_id != expected_causation):
                raise ValueError("SDK observation differs from the saved terminal fact")
            value = native.value or {}
            if not isinstance(value, dict):
                raise ValueError("SDK result value is not an Agent outcome")
            expected_state = ("cancelled" if row["cancel_requested"] or native.status == "cancelled" else
                              "succeeded" if native.status == "succeeded" and value.get("outcome") == "succeeded"
                              else "failed")
            if not _replay and row["state"] != expected_state:
                raise ValueError("SDK observation differs from the saved terminal state")
        except (TypeError, ValueError, KeyError) as exc:
            raise AgentConflictError("invalid SDK terminal observation") from exc
        source = {"kind": "sdk_result_observation", "execution_id": native.execution_id,
                  "result_id": native.result_id, "attempt": native.attempt, "fence": native.fence}
    fact = {
        "kind": "agent_control_terminal_fact",
        "source": source,
        "invocation_id": row["invocation_id"], "run_id": row["run_id"],
        "root_invocation_id": row["root_invocation_id"], "agent": row["agent"],
        "problem_id": row["problem_id"], "round": row["round"],
        "plan_key": row["plan_key"], "state": row["state"], "config": row["config"],
        "result": row["result"], "command_intent": row["command"],
        "artifacts": artifacts,
    }
    try:
        encode(fact)
    except (TypeError, ValueError) as exc:
        raise AgentConflictError("invalid terminal fact content") from exc
    return fact
