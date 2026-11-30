"""Durable diagnostic observations and extensible supervision policies.

Artifact, activity, model-turn, validation, and custom progress signals are
observable facts stored durably alongside bounded supervision actions.
"""
from __future__ import annotations

import json
import math
import sqlite3
import time
from typing import Any
from uuid import uuid4


SUPPORTED_METRICS = (
    "artifact_versions",
    "native_activity",
    "model_turns",
    "validation_steps",
    "custom_progress",
)
SUPPORTED_ACTIONS = (
    "diagnose",
    "inject_guidance",
    "rework",
    "cancel_and_retry",
    "escalate",
)


def validate_policy(policy, *, agent=None):
    """Validate supervision configuration with extensible metrics and actions."""
    fields = {"enabled", "interval_seconds", "metrics", "diagnostic_agent", "actions"}
    if type(policy) is not dict or set(policy) != fields or type(policy["enabled"]) is not bool:
        raise ValueError("invalid supervision policy")
    if not policy["enabled"]:
        if (policy["interval_seconds"] is not None or policy["metrics"] != []
                or policy["diagnostic_agent"] is not None or policy["actions"] != []):
            raise ValueError("disabled supervision cannot declare active settings")
        return
    if type(policy["interval_seconds"]) is not int or policy["interval_seconds"] < 1:
        raise ValueError("supervision interval_seconds must be positive")
    metrics = policy["metrics"]
    actions = policy["actions"]
    if (
        type(metrics) is not list
        or not metrics
        or any(type(m) is not str or m not in SUPPORTED_METRICS for m in metrics)
        or len(set(metrics)) != len(metrics)
    ):
        raise ValueError("unsupported supervision metric or action")
    if (
        type(actions) is not list
        or not actions
        or any(type(a) is not str or a not in SUPPORTED_ACTIONS for a in actions)
        or len(set(actions)) != len(actions)
    ):
        raise ValueError("unsupported supervision metric or action")
    name = policy["diagnostic_agent"]
    if "diagnose" in actions:
        if type(name) is not str or not name.strip() or name == agent:
            raise ValueError("supervision requires a distinct diagnostic agent")
    elif name is not None and (type(name) is not str or not name.strip() or name == agent):
        raise ValueError("supervision requires a distinct diagnostic agent")


def artifact_versions(store, invocation_id):
    """Read committed version numbers; failures stay unknown, not empty."""
    try:
        with store.transaction(_read_only=True) as db:
            store._table(db, invocation_id)
            rows = db.execute("""SELECT a.name, COALESCE(MAX(v.version), 1) AS version
                FROM agent_artifacts a LEFT JOIN agent_artifact_versions v
                ON a.invocation_id=v.invocation_id AND a.name=v.name
                WHERE a.invocation_id=? GROUP BY a.name""", (invocation_id,)).fetchall()
            return {row["name"]: row["version"] for row in rows}
    except (KeyError, TypeError, ValueError, OSError, sqlite3.Error):
        return None


def _versions(value):
    if value is None:
        return None
    if (type(value) is not dict or any(type(k) is not str or not k or
            type(v) is not int or v < 1 for k, v in value.items())):
        raise ValueError("invalid artifact observation")
    return dict(sorted(value.items()))


def _normalize_metrics(policy: dict[str, Any], versions: Any, metrics_snapshot: dict[str, Any] | None) -> tuple[dict[str, int] | None, dict[str, Any] | None]:
    observed = _versions(versions)
    if metrics_snapshot is None:
        return observed, ({"artifact_versions": observed} if observed is not None else None)
    if type(metrics_snapshot) is not dict:
        raise ValueError("invalid supervision metrics snapshot")
    selected: dict[str, Any] = {}
    for metric in policy["metrics"]:
        if metric == "artifact_versions":
            if observed is None:
                return None, None
            selected["artifact_versions"] = observed
        else:
            val = metrics_snapshot.get(metric)
            if val is None:
                return observed, None
            selected[metric] = val
    return ({} if observed is None else observed), selected


def _metrics_regressed(old_obs: dict[str, Any], new_obs: dict[str, Any]) -> bool:
    for key, prev_val in old_obs.items():
        if key not in new_obs:
            return True
        cur_val = new_obs[key]
        if key == "artifact_versions":
            if type(prev_val) is dict and type(cur_val) is dict:
                if any(name not in cur_val or cur_val[name] < ver for name, ver in prev_val.items()):
                    return True
        elif isinstance(prev_val, (int, float)) and isinstance(cur_val, (int, float)):
            if cur_val < prev_val:
                return True
        elif isinstance(prev_val, dict) and isinstance(cur_val, dict):
            # Compare numeric monotonic counters inside dicts like native_activity={"seq": N}
            for subk, subv in prev_val.items():
                if isinstance(subv, (int, float)) and cur_val.get(subk, -1) < subv:
                    return True
    return False


def _identity(identity):
    keys = {"run_id", "invocation_id", "execution_id", "attempt", "fence"}
    if type(identity) is not dict or set(identity) != keys:
        raise ValueError("invalid supervision identity")
    if any(type(identity[k]) is not str or not identity[k] for k in ("run_id", "invocation_id", "execution_id")):
        raise ValueError("invalid supervision identity")
    if any(type(identity[k]) is not int or identity[k] < 0 for k in ("attempt", "fence")):
        raise ValueError("invalid supervision identity")
    return json.dumps(identity, sort_keys=True, separators=(",", ":"))


class SupervisionLedger:
    """Persist observations and stable pending intents in Agent-owned storage.

    Callers must use exact current SDK identity and recheck authority, budget,
    deadline and the observation immediately before any diagnostic dispatch.
    Intent presence is never dispatch authority or a completion receipt.
    """
    def __init__(self, store):
        self.store = store
        with store.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS agent_supervision_observations (
                identity TEXT PRIMARY KEY, run_id TEXT NOT NULL, invocation_id TEXT NOT NULL,
                observed_at REAL NOT NULL, versions TEXT, policy TEXT NOT NULL, generation INTEGER NOT NULL,
                reported INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_supervision_intents (
                incident_id TEXT PRIMARY KEY, identity TEXT NOT NULL, run_id TEXT NOT NULL,
                invocation_id TEXT NOT NULL, generation INTEGER NOT NULL, diagnostic_agent TEXT,
                observed_at REAL NOT NULL, versions TEXT NOT NULL, state TEXT NOT NULL,
                UNIQUE(identity, generation))""")
            obs_cols = {row["name"] for row in db.execute("PRAGMA table_info(agent_supervision_observations)")}
            if "snapshot" not in obs_cols:
                db.execute("ALTER TABLE agent_supervision_observations ADD COLUMN snapshot TEXT")
            columns = {row["name"] for row in db.execute("PRAGMA table_info(agent_supervision_intents)")}
            for name in ("target_invocation_id", "receipt_identity", "reason", "snapshot", "actions"):
                if name not in columns:
                    db.execute(f"ALTER TABLE agent_supervision_intents ADD COLUMN {name} TEXT")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_supervision_guidance (
                guidance_id TEXT PRIMARY KEY, incident_id TEXT NOT NULL, run_id TEXT NOT NULL,
                invocation_id TEXT NOT NULL, message TEXT NOT NULL, created_at REAL NOT NULL,
                delivered_at REAL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_supervision_actions (
                action_id TEXT PRIMARY KEY, incident_id TEXT NOT NULL, run_id TEXT NOT NULL,
                invocation_id TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL,
                created_at REAL NOT NULL)""")

    def observe(self, identity, policy, versions, *, authority_active, now=None, metrics_snapshot=None):
        """Record one bounded sample and return an existing/new supervision intent.

        ``authority_active`` must be True only after the host verifies the exact
        live SDK attempt and unrevoked Run. False/unknown clears the baseline.
        """
        validate_policy(policy)
        key = _identity(identity)
        if authority_active is not None and type(authority_active) is not bool:
            raise ValueError("authority status must be true, false or unknown")
        now = time.time() if now is None else now
        if type(now) not in (int, float) or not math.isfinite(now):
            raise ValueError("invalid observation time")
        observed, snap_obs = _normalize_metrics(policy, versions, metrics_snapshot)
        run_id, invocation_id = identity["run_id"], identity["invocation_id"]
        reason = "no_new_artifacts" if policy["metrics"] == ["artifact_versions"] else "no_progress"
        legacy_shape = policy["metrics"] == ["artifact_versions"] and policy["actions"] == ["diagnose"]
        with self.store.transaction() as db:
            if authority_active is True:
                db.execute("""UPDATE agent_supervision_intents SET state='superseded'
                    WHERE run_id=? AND invocation_id=? AND identity!=? AND state='pending'""",
                    (run_id, invocation_id, key))
            prior = db.execute("SELECT * FROM agent_supervision_observations WHERE identity=?", (key,)).fetchone()
            if not policy["enabled"] or authority_active is not True or observed is None or snap_obs is None:
                db.execute("UPDATE agent_supervision_intents SET state='superseded' WHERE identity=? AND state='pending'", (key,))
                db.execute("DELETE FROM agent_supervision_observations WHERE identity=?", (key,))
                return None
            encoded = json.dumps(observed, sort_keys=True, separators=(",", ":"))
            snap_encoded = json.dumps(snap_obs, sort_keys=True, separators=(",", ":"))
            policy_encoded = json.dumps(policy, sort_keys=True, separators=(",", ":"))
            if prior is None:
                last = db.execute("SELECT MAX(generation) FROM agent_supervision_intents WHERE identity=?", (key,)).fetchone()[0]
                db.execute(
                    "INSERT INTO agent_supervision_observations"
                    "(identity,run_id,invocation_id,observed_at,versions,policy,generation,reported,snapshot) "
                    "VALUES(?,?,?,?,?,?,?,0,?)",
                    (key, run_id, invocation_id, now, encoded, policy_encoded, (last or 0) + 1, snap_encoded),
                )
                return None
            old_snap = (
                json.loads(prior["snapshot"]) if prior["snapshot"] is not None
                else {"artifact_versions": json.loads(prior["versions"])}
            )
            if prior["policy"] != policy_encoded or now < prior["observed_at"] or _metrics_regressed(old_snap, snap_obs):
                db.execute("UPDATE agent_supervision_intents SET state='superseded' WHERE identity=? AND state='pending'", (key,))
                db.execute(
                    "UPDATE agent_supervision_observations SET observed_at=?,versions=?,policy=?,generation=generation+1,reported=0,snapshot=? WHERE identity=?",
                    (now, encoded, policy_encoded, snap_encoded, key),
                )
                return None
            if snap_obs != old_snap:
                db.execute("UPDATE agent_supervision_intents SET state='superseded' WHERE identity=? AND state='pending'", (key,))
                db.execute(
                    "UPDATE agent_supervision_observations SET observed_at=?,versions=?,generation=generation+1,reported=0,snapshot=? WHERE identity=?",
                    (now, encoded, snap_encoded, key),
                )
                return None
            if now - prior["observed_at"] < policy["interval_seconds"]:
                return None
            if not prior["reported"]:
                db.execute(
                    """INSERT INTO agent_supervision_intents
                    (incident_id,identity,run_id,invocation_id,generation,diagnostic_agent,observed_at,versions,state,reason,snapshot,actions)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        uuid4().hex,
                        key,
                        run_id,
                        invocation_id,
                        prior["generation"],
                        policy["diagnostic_agent"],
                        now,
                        encoded,
                        "pending",
                        reason,
                        None if legacy_shape else snap_encoded,
                        None if legacy_shape else json.dumps(policy["actions"], separators=(",", ":")),
                    ),
                )
                db.execute("UPDATE agent_supervision_observations SET reported=1 WHERE identity=?", (key,))
            intent = db.execute("SELECT * FROM agent_supervision_intents WHERE identity=? AND generation=? AND state='pending'",
                                (key, prior["generation"])).fetchone()
            return self._intent(intent)

    @staticmethod
    def _intent(row):
        if row is None:
            return None
        row_keys = row.keys()
        reason = row["reason"] if "reason" in row_keys and row["reason"] else "no_new_artifacts"
        value = {
            "incident_id": row["incident_id"],
            "identity": json.loads(row["identity"]),
            "generation": row["generation"],
            "diagnostic_agent": row["diagnostic_agent"],
            "observed_at": row["observed_at"],
            "artifact_versions": json.loads(row["versions"]),
            "reason": reason,
            "state": row["state"],
        }
        if "snapshot" in row_keys and row["snapshot"] is not None:
            value["metrics"] = json.loads(row["snapshot"])
        if "actions" in row_keys and row["actions"] is not None:
            value["actions"] = json.loads(row["actions"])
        if row["state"] == "dispatched":
            value.update(
                target_invocation_id=row["target_invocation_id"],
                receipt_identity=(json.loads(row["receipt_identity"]) if row["receipt_identity"] else None),
            )
        return value

    def pending(self, identity):
        key = _identity(identity)
        with self.store.transaction(_read_only=True) as db:
            row = db.execute(
                "SELECT * FROM agent_supervision_intents WHERE identity=? AND state='pending' ORDER BY generation DESC LIMIT 1",
                (key,),
            ).fetchone()
            return self._intent(row)

    def incident(self, incident_id):
        if type(incident_id) is not str or not incident_id:
            raise ValueError("invalid supervision incident")
        with self.store.transaction(_read_only=True) as db:
            return self._intent(
                db.execute("SELECT * FROM agent_supervision_intents WHERE incident_id=?", (incident_id,)).fetchone()
            )

    def mark_dispatched(self, intent, target_invocation_id, receipt_identity):
        """Record a previously verified ordinary receipt, never authorize it."""
        if (type(intent) is not dict or type(target_invocation_id) is not str or not target_invocation_id
                or type(receipt_identity) is not dict):
            raise ValueError("invalid diagnostic receipt")
        encoded = json.dumps(receipt_identity, sort_keys=True, separators=(",", ":"))
        with self.store.transaction() as db:
            row = db.execute("SELECT * FROM agent_supervision_intents WHERE incident_id=?", (intent.get("incident_id"),)).fetchone()
            if self._intent(row) != intent or row["state"] != "pending":
                raise ValueError("supervision incident is no longer pending")
            db.execute("""UPDATE agent_supervision_intents SET state='dispatched',
                target_invocation_id=?, receipt_identity=? WHERE incident_id=? AND state='pending'""",
                (target_invocation_id, encoded, intent["incident_id"]))
            return self._intent(db.execute("SELECT * FROM agent_supervision_intents WHERE incident_id=?", (intent["incident_id"],)).fetchone())

    def record_action(
        self,
        intent: dict[str, Any],
        action: str,
        detail: dict[str, Any],
        *,
        guidance_message: str | None = None,
        resolve_intent: bool = True,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Persist a non-diagnostic supervision action (`inject_guidance`, `rework`, `cancel_and_retry`, `escalate`)."""
        if action not in SUPPORTED_ACTIONS:
            raise ValueError(f"unsupported supervision action {action!r}")
        if type(intent) is not dict or type(intent.get("incident_id")) is not str:
            raise ValueError("invalid supervision intent")
        identity = intent["identity"]
        ts = time.time() if now is None else float(now)
        action_id = uuid4().hex
        encoded_detail = json.dumps(detail, sort_keys=True, separators=(",", ":"))
        with self.store.transaction() as db:
            row = db.execute(
                "SELECT * FROM agent_supervision_intents WHERE incident_id=?",
                (intent["incident_id"],),
            ).fetchone()
            if row is None or row["state"] not in {"pending", "dispatched"}:
                raise ValueError("supervision incident is no longer active")
            db.execute(
                "INSERT INTO agent_supervision_actions VALUES(?,?,?,?,?,?,?)",
                (action_id, intent["incident_id"], identity["run_id"], identity["invocation_id"], action, encoded_detail, ts),
            )
            if guidance_message is not None:
                db.execute(
                    "INSERT INTO agent_supervision_guidance VALUES(?,?,?,?,?,?,NULL)",
                    (uuid4().hex, intent["incident_id"], identity["run_id"], identity["invocation_id"], guidance_message, ts),
                )
            if resolve_intent and row["state"] == "pending":
                receipt = json.dumps({"action": action, "action_id": action_id}, sort_keys=True, separators=(",", ":"))
                db.execute(
                    "UPDATE agent_supervision_intents SET state='dispatched', target_invocation_id=?, receipt_identity=? WHERE incident_id=? AND state='pending'",
                    (identity["invocation_id"], receipt, intent["incident_id"]),
                )
        return {"action_id": action_id, "incident_id": intent["incident_id"], "action": action, "detail": detail, "created_at": ts}

    def pending_guidance(self, invocation_id: str, *, consume: bool = False) -> list[dict[str, Any]]:
        """Read (and optionally mark delivered) injected guidance for one invocation."""
        with self.store.transaction(_read_only=not consume) as db:
            rows = db.execute(
                "SELECT guidance_id, incident_id, message, created_at, delivered_at "
                "FROM agent_supervision_guidance WHERE invocation_id=? "
                + ("AND delivered_at IS NULL " if consume else "")
                + "ORDER BY created_at ASC",
                (invocation_id,),
            ).fetchall()
            if consume and rows:
                now = time.time()
                for r in rows:
                    db.execute(
                        "UPDATE agent_supervision_guidance SET delivered_at=? WHERE guidance_id=? AND delivered_at IS NULL",
                        (now, r["guidance_id"]),
                    )
            return [
                {
                    "guidance_id": r["guidance_id"],
                    "incident_id": r["incident_id"],
                    "message": r["message"],
                    "created_at": r["created_at"],
                    "delivered_at": r["delivered_at"],
                }
                for r in rows
            ]

    def actions_for(self, invocation_id: str) -> list[dict[str, Any]]:
        with self.store.transaction(_read_only=True) as db:
            rows = db.execute(
                "SELECT action_id, incident_id, action, detail, created_at "
                "FROM agent_supervision_actions WHERE invocation_id=? ORDER BY created_at ASC",
                (invocation_id,),
            ).fetchall()
            return [
                {
                    "action_id": r["action_id"],
                    "incident_id": r["incident_id"],
                    "action": r["action"],
                    "detail": json.loads(r["detail"]),
                    "created_at": r["created_at"],
                }
                for r in rows
            ]
