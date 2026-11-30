"""Durable, conservative host admission reservations.

The host must own its exclusive OS lock before restoring and must not dispatch
until restoration completes. These records do not settle executions or sessions.
"""
from __future__ import annotations

import json
import math
import sqlite3
import threading
import time

from .native_ownership import NativeCleanupUnknownError
from .store import AgentConflictError, encode


class ResourceCleanupUnknownError(RuntimeError):
    """There is insufficient exact evidence to release a reservation."""


_FIELDS = {"run_id", "invocation_id", "role", "session", "memory", "execution_id",
           "lease_id", "attempt", "fence", "effect_id", "deadline"}
_NATIVE_FIELDS = ("invocation_id", "execution_id", "lease_id", "attempt", "fence", "effect_id", "deadline")


def _identity(value):
    if type(value) is not dict or set(value) != _FIELDS:
        raise ValueError("invalid resource reservation identity")
    for key in ("run_id", "invocation_id", "role", "execution_id", "lease_id", "effect_id"):
        if type(value[key]) is not str or not value[key]:
            raise ValueError("invalid resource reservation identifier")
    if value["session"] is not None and (type(value["session"]) is not str or not value["session"]):
        raise ValueError("invalid resource session")
    if value["memory"] is not None and (type(value["memory"]) is not int or value["memory"] < 1):
        raise ValueError("invalid resource memory")
    if any(type(value[key]) is not int or value[key] < 1 for key in ("attempt", "fence")):
        raise ValueError("invalid resource execution generation")
    if type(value["deadline"]) not in (int, float) or not math.isfinite(value["deadline"]):
        raise ValueError("invalid resource deadline")
    if value["effect_id"] != "runtime:" + value["invocation_id"]:
        raise ValueError("invalid runtime effect identity")
    return dict(value)


def _contract_compatible(old_raw: str, new_raw: str, *, reserved_role: str | None = None,
                         declared_roles: frozenset[str] | set[str] | None = None) -> bool:
    if old_raw == new_raw:
        return True
    try:
        old = json.loads(old_raw)
        new = json.loads(new_raw)
    except (TypeError, ValueError):
        return False
    expected_keys = {"application", "roles", "memory"}
    if (type(old) is not dict or type(new) is not dict
            or set(old) != expected_keys or set(new) != expected_keys):
        return False
    if declared_roles is not None and reserved_role is not None and reserved_role not in declared_roles:
        return False
    if type(old["application"]) is not int or type(new["application"]) is not int or new["application"] < old["application"]:
        return False
    old_mem, new_mem = old["memory"], new["memory"]
    if old_mem is None and new_mem is not None:
        return False
    if old_mem is not None and new_mem is not None and (type(new_mem) is not int or new_mem < old_mem):
        return False
    old_roles, new_roles = old["roles"], new["roles"]
    if type(old_roles) is not dict or type(new_roles) is not dict:
        return False
    for role, old_limit in old_roles.items():
        if role in new_roles and (type(new_roles[role]) is not int or new_roles[role] < old_limit):
            return False
        if declared_roles is not None and role not in declared_roles and reserved_role == role:
            return False
    return True


def initialize_resource_ownership(db):
    db.execute('''CREATE TABLE IF NOT EXISTS agent_resource_ownership (
        invocation_id TEXT NOT NULL, host_id TEXT NOT NULL, identity TEXT NOT NULL,
        capacity_contract TEXT NOT NULL, state TEXT NOT NULL, proof TEXT,
        created REAL NOT NULL, released REAL, PRIMARY KEY(invocation_id, host_id, identity))''')
    db.execute("CREATE UNIQUE INDEX IF NOT EXISTS agent_resource_one_active ON agent_resource_ownership(invocation_id) WHERE state='reserved'")


class ResourceOwnershipLedger:
    def __init__(self, store, native_ownership, host_id, capacity_contract, *, declared_roles=None,
                 _initialize_schema: bool = True):
        if type(host_id) is not str or not host_id:
            raise ValueError("host identity required")
        if type(capacity_contract) is not dict:
            raise ValueError("capacity contract must be a mapping")
        self.store, self.native, self.host_id = store, native_ownership, host_id
        self.capacity_contract = encode(capacity_contract)
        self._declared_roles = None if declared_roles is None else frozenset(declared_roles)
        self._lock = threading.RLock()
        self._restored = set()
        self._initialized = False
        if _initialize_schema:
            with store.transaction() as db:
                initialize_resource_ownership(db)

    def reserve(self, identity):
        identity = _identity(identity)
        encoded = encode(identity)
        with self._lock, self.store.transaction() as db:
            row = db.execute("SELECT * FROM agent_resource_ownership WHERE invocation_id=? AND state='reserved'",
                             (identity["invocation_id"],)).fetchone()
            if row is not None:
                if (row["state"] == "reserved" and row["host_id"] == self.host_id
                        and row["identity"] == encoded and row["capacity_contract"] == self.capacity_contract):
                    return
                raise AgentConflictError("resource reservation identity already exists")
            previous = db.execute("SELECT 1 FROM agent_resource_ownership WHERE invocation_id=? AND host_id=? AND identity=?",
                                  (identity["invocation_id"], self.host_id, encoded)).fetchone()
            if previous is not None:
                raise AgentConflictError("released resource reservation cannot be replayed")
            db.execute("INSERT INTO agent_resource_ownership VALUES(?,?,?,?,?,?,?,?)",
                       (identity["invocation_id"], self.host_id, encoded, self.capacity_contract,
                        "reserved", None, time.time(), None))

    def locally_reserved(self, identity):
        """Read whether this exact local reservation remains durable.

        This is a snapshot, not a lock held after return. The caller must
        serialize it with local retirement when using it as a close barrier.
        Storage errors propagate rather than being treated as absence.
        """
        identity = _identity(identity)
        with self._lock:
            db = sqlite3.connect(self.store.path.as_uri() + '?mode=ro', uri=True, timeout=1)
            try:
                rows = db.execute(
                    "SELECT host_id, identity, capacity_contract, state FROM agent_resource_ownership "
                    "WHERE invocation_id=? AND state='reserved'",
                    (identity['invocation_id'],),
                ).fetchall()
            finally:
                db.close()
            return rows == [(self.host_id, encode(identity), self.capacity_contract, 'reserved')]

    def _proof(self, identity, kernel):
        operations = self.native.for_invocation(identity["invocation_id"])
        try:
            effect = kernel.get_effect(identity["effect_id"])
        except KeyError:
            if operations:
                return None
            return {"kind": "no_runtime_effect"}
        if (effect.effect_id != identity["effect_id"] or effect.execution_id != identity["execution_id"]
                or effect.lease_id != identity["lease_id"] or effect.attempt != identity["attempt"]
                or effect.fence != identity["fence"] or effect.name != "agent.runtime"
                or effect.request != {"invocation_id": identity["invocation_id"]}):
            return None
        if operations:
            receipts = []
            for operation in operations:
                if any(operation.get(key) != identity[key] for key in _NATIVE_FIELDS):
                    return None
                try:
                    receipts.append(self.native.complete(operation["operation_id"]))
                except NativeCleanupUnknownError:
                    return None
            return {"kind": "native_cleanup", "receipts": receipts}
        if (effect.state == "committed" and effect.recovery_id is None
                and effect.recovery_decision is None and effect.resolved_at is None
                and effect.indeterminate_at is None):
            return {"kind": "ordinary_runtime_commit", "effect_id": effect.effect_id}
        return None

    def _release_row(self, row, proof):
        with self.store.transaction() as db:
            cursor = db.execute('''UPDATE agent_resource_ownership SET state='released', proof=?, released=?
                WHERE invocation_id=? AND state='reserved' AND identity=? AND host_id=?''',
                (encode(proof), time.time(), row["invocation_id"], row["identity"], row["host_id"]))
            if cursor.rowcount != 1:
                raise AgentConflictError("resource reservation changed during release")

    def release(self, identity, kernel, *, quiescent):
        """Persist verified cleanup for this host before releasing its pool slot."""
        identity = _identity(identity)
        if quiescent is not True:
            raise ResourceCleanupUnknownError("handler quiescence is required")
        with self._lock:
            with self.store.transaction(_read_only=True) as db:
                row = db.execute("SELECT * FROM agent_resource_ownership WHERE invocation_id=? AND state='reserved'",
                                 (identity["invocation_id"],)).fetchone()
            if row is None or row["state"] != "reserved" or row["host_id"] != self.host_id or row["identity"] != encode(identity):
                raise AgentConflictError("resource reservation identity differs")
            proof = self._proof(identity, kernel)
            if proof is None:
                raise ResourceCleanupUnknownError("resource cleanup is not proven")
            self._release_row(row, proof)
            return proof

    def restore(self, pool, kernel):
        """Reconcile prior owners and restore every unresolved reservation."""
        with self._lock:
            if self._initialized:
                raise RuntimeError("resource ownership already restored")
            with self.store.transaction(_read_only=True) as db:
                rows = db.execute("SELECT * FROM agent_resource_ownership WHERE state='reserved' ORDER BY created, invocation_id").fetchall()
            for row in rows:
                identity = _identity(json.loads(row["identity"]))
                if not _contract_compatible(
                    row["capacity_contract"],
                    self.capacity_contract,
                    reserved_role=identity["role"],
                    declared_roles=self._declared_roles,
                ):
                    raise AgentConflictError("unfinished resource reservations require original host capacity")
                proof = self._proof(identity, kernel) if row["host_id"] != self.host_id else None
                if proof is not None:
                    self._release_row(row, proof)
                else:
                    pool.restore(identity["invocation_id"], identity["role"],
                                 session=identity["session"], memory=identity["memory"])
                    self._restored.add(identity["invocation_id"])
            self._initialized = True
            return sorted(self._restored)

    def reconcile(self, pool, kernel):
        """Release restored previous-host owners when exact late proof appears."""
        with self._lock:
            if not self._initialized:
                raise RuntimeError("resource ownership has not been restored")
            # Only restore populates this set, before dispatch starts. With
            # no retained owners there is nothing this host may reconcile;
            # avoid acquiring a database writer lock on every pump.
            if not self._restored:
                return []
            with self.store.transaction(_read_only=True) as db:
                rows = db.execute("SELECT * FROM agent_resource_ownership WHERE state='reserved' AND host_id != ?",
                                  (self.host_id,)).fetchall()
            released = []
            for row in rows:
                if row["invocation_id"] not in self._restored:
                    continue
                identity = _identity(json.loads(row["identity"]))
                proof = self._proof(identity, kernel)
                if proof is not None:
                    self._release_row(row, proof)
                    pool.release(identity["invocation_id"], cleanup_confirmed=True)
                    self._restored.remove(identity["invocation_id"])
                    released.append(identity["invocation_id"])
            return sorted(released)
