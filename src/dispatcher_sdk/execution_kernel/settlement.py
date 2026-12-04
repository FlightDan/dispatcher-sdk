"""Durable result obligations, separate from Kernel and telemetry admission.

This journal records facts only. Its states do not authorize execution or claim
that the Kernel accepted a result; callers must establish that through Kernel
CAS before recording settlement evidence.
"""
from __future__ import annotations

from contextlib import contextmanager, closing, nullcontext
import hashlib
import json
import math
import os
from pathlib import Path
import stat
import sqlite3
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
from types import MappingProxyType
from uuid import UUID, uuid4

from .._sqlite_admission import inprocess_write_gate, retry_sqlite_admission
from .._sqlite_errors import is_sqlite_contention
from ..maintenance import (MaintenanceBusyError, maintenance_lease, storage_participant,
                           _ParticipationCleanupReceipt,
                           _acquire, _assert_not_retired, _coordination_paths,
                           _open_lock_file, _unlock, _validate_lock_descriptor,
                           _LOCK_SUFFIX, _LOCK_ANCHOR_SUFFIX, _METADATA_SUFFIX,
                           _RETIRED_SUFFIX, _SNAPSHOT_READ_ONLY_MARKER)
from ..storage_connection import _ParticipatingConnection
from .contracts import ExecutionLease, ExecutionResultV2, _json_value, _load_json
from .budget import BudgetEnvelope


class SettlementConflictError(RuntimeError):
    """A stable obligation or its settlement conflicts with persisted facts."""


class SettlementBindingError(ValueError):
    """The journal belongs to another Kernel store or uses an unknown schema."""


class SettlementBusyError(TimeoutError):
    """The independent journal could not obtain admission within its bound."""


def _includes_evidence(saved, expected):
    return expected.keys() <= saved.keys() and _json({key: saved[key] for key in expected}) == _json(expected)


_STATES = {"pending", "recorded", "superseded", "recovery_required", "error"}
_TERMINAL = {"recorded", "superseded"}
_MAX_RECOVERY_RECORD_BYTES = 256 * 1024
_MAX_RECOVERY_ID_BYTES = 4096
_COMMITTED_SETTLEMENT_PHASE = "sdk_committed_settlement"
_KERNEL_DECISION_EVIDENCE_FIELDS = {"execution_state", "execution_revision", "result_id"}
_POSIX_SUPERVISOR_IDENTITY_PHASE = "posix_supervisor_identity"
_POSIX_SUPERVISOR_GONE_SOURCE = "posix_containment_and_supervisor_gone"
_POSIX_WORKER_CONTAINMENT_HANDOFF_PHASE = "posix_worker_containment_handoff"
_WORKER_TREE_CLEANUP_PHASE = "worker_tree_cleanup_observed"
_SCHEMA = (
    "CREATE TABLE settlement_meta(singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
    "version INTEGER NOT NULL CHECK(version=2), source_id TEXT NOT NULL, kernel_path TEXT NOT NULL)",
    "CREATE TABLE settlement_records(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL CHECK(attempt>0), "
    "fence INTEGER NOT NULL CHECK(fence>0), lease_json TEXT NOT NULL, payload_kind TEXT NOT NULL "
    "CHECK(payload_kind IN ('result','deferred')), payload_json TEXT NOT NULL, state TEXT NOT NULL "
    "CHECK(state IN ('pending','recorded','superseded','recovery_required','error')), "
    "evidence_json TEXT NOT NULL, revision INTEGER NOT NULL CHECK(revision>0), created_at REAL NOT NULL, "
    "updated_at REAL NOT NULL, PRIMARY KEY(execution_id,attempt,fence))",
    "CREATE INDEX settlement_pending ON settlement_records(state,created_at,execution_id,attempt,fence)",
    "CREATE TABLE settlement_notes(sequence INTEGER PRIMARY KEY AUTOINCREMENT, note_id TEXT NOT NULL UNIQUE, "
    "execution_id TEXT NOT NULL, attempt INTEGER NOT NULL CHECK(attempt>=0), fence INTEGER NOT NULL CHECK(fence>=0), "
    "phase TEXT NOT NULL, evidence_json TEXT NOT NULL, created_at REAL NOT NULL)",
    "CREATE INDEX settlement_notes_execution ON settlement_notes(execution_id,sequence)",
    "CREATE TABLE settlement_recovery_cursor(singleton INTEGER PRIMARY KEY CHECK(singleton=1), last_rowid INTEGER)",
)
_LIFECYCLE_RECEIPTS = (
    "CREATE TABLE settlement_lifecycle_receipts(store_id TEXT NOT NULL, outbox_sequence INTEGER NOT NULL "
    "CHECK(outbox_sequence>0), note_sequence INTEGER NOT NULL UNIQUE, "
    "PRIMARY KEY(store_id,outbox_sequence), FOREIGN KEY(note_sequence) REFERENCES settlement_notes(sequence))"
)
_SPLIT_RECEIPTS = (
    "CREATE TABLE settlement_split_receipts(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, "
    "fence INTEGER NOT NULL, decision_json TEXT NOT NULL, budget_json TEXT NOT NULL, "
    "PRIMARY KEY(execution_id,attempt,fence), FOREIGN KEY(execution_id,attempt,fence) "
    "REFERENCES settlement_records(execution_id,attempt,fence))"
)
_INTENT_BINDING = ("CREATE TABLE settlement_intent_binding(singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
    "kernel_store_id TEXT NOT NULL, runtime_source_id TEXT NOT NULL, journal_path TEXT NOT NULL, "
    "journal_incarnation_id TEXT NOT NULL)")
_INTENT_TABLE = ("CREATE TABLE settlement_preentry_intents(intent_id TEXT PRIMARY KEY NOT NULL, "
    "execution_id TEXT NOT NULL, attempt INTEGER NOT NULL CHECK(attempt>0), fence INTEGER NOT NULL CHECK(fence>0), "
    "lease_json TEXT NOT NULL, kernel_store_id TEXT NOT NULL, runtime_source_id TEXT NOT NULL, "
    "journal_path TEXT NOT NULL, journal_incarnation_id TEXT NOT NULL, created_at REAL NOT NULL, "
    "UNIQUE(execution_id,attempt,fence))")
_DELIVERY_PROOF = ("CREATE TABLE settlement_delivery_proofs(intent_id TEXT PRIMARY KEY NOT NULL, "
    "execution_id TEXT NOT NULL, attempt INTEGER NOT NULL CHECK(attempt>0), fence INTEGER NOT NULL CHECK(fence>0), "
    "authority_json TEXT NOT NULL, UNIQUE(execution_id,attempt,fence), "
    "FOREIGN KEY(intent_id) REFERENCES settlement_preentry_intents(intent_id))")
_DELIVERY_TRIGGERS = (
    "CREATE TRIGGER settlement_delivery_proofs_no_update BEFORE UPDATE ON settlement_delivery_proofs BEGIN SELECT RAISE(ABORT,'delivery proof is immutable'); END",
    "CREATE TRIGGER settlement_delivery_proofs_no_delete BEFORE DELETE ON settlement_delivery_proofs BEGIN SELECT RAISE(ABORT,'delivery proof is immutable'); END",
    "CREATE TRIGGER settlement_delivery_proofs_no_replace BEFORE INSERT ON settlement_delivery_proofs WHEN EXISTS (SELECT 1 FROM settlement_delivery_proofs WHERE intent_id=NEW.intent_id OR (execution_id=NEW.execution_id AND attempt=NEW.attempt AND fence=NEW.fence)) BEGIN SELECT RAISE(ABORT,'delivery proof is immutable'); END",
)
_LEGACY_PROVENANCE = ("CREATE TABLE settlement_legacy_provenance(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, "
    "fence INTEGER NOT NULL, lease_json TEXT NOT NULL, payload_kind TEXT NOT NULL, payload_json TEXT NOT NULL, "
    "state TEXT NOT NULL, evidence_json TEXT NOT NULL, revision INTEGER NOT NULL, created_at REAL NOT NULL, "
    "updated_at REAL NOT NULL, PRIMARY KEY(execution_id,attempt,fence))")
_LEGACY_PROVENANCE_TRIGGERS = (
    "CREATE TRIGGER settlement_legacy_provenance_no_insert BEFORE INSERT ON settlement_legacy_provenance BEGIN SELECT RAISE(ABORT,'legacy provenance is immutable'); END",
    "CREATE TRIGGER settlement_legacy_provenance_no_update BEFORE UPDATE ON settlement_legacy_provenance BEGIN SELECT RAISE(ABORT,'legacy provenance is immutable'); END",
    "CREATE TRIGGER settlement_legacy_provenance_no_delete BEFORE DELETE ON settlement_legacy_provenance BEGIN SELECT RAISE(ABORT,'legacy provenance is immutable'); END",
)

_V2_OBJECTS = frozenset({
    ("settlement_meta", "table"), ("settlement_records", "table"), ("settlement_pending", "index"),
    ("settlement_notes", "table"), ("settlement_notes_execution", "index"),
})
_V3_OBJECTS = _V2_OBJECTS | frozenset({("settlement_recovery_cursor", "table")})
_V4_OBJECTS = _V3_OBJECTS | frozenset({("settlement_lifecycle_receipts", "table")})
_V5_OBJECTS = _V4_OBJECTS | frozenset({("settlement_split_receipts", "table")})
_V6_OBJECTS = _V4_OBJECTS | frozenset({("settlement_intent_binding", "table"), ("settlement_preentry_intents", "table")})
_V7_OBJECTS = _V6_OBJECTS | frozenset({("settlement_delivery_proofs", "table")} | {
    (name, "trigger") for name in ("settlement_delivery_proofs_no_update", "settlement_delivery_proofs_no_delete", "settlement_delivery_proofs_no_replace")
})
_V8_OBJECTS = _V7_OBJECTS | frozenset({("settlement_legacy_provenance", "table")} | {
    (s.split()[2], "trigger") for s in _LEGACY_PROVENANCE_TRIGGERS
})
_VERSION_BY_OBJECTS = {
    _V8_OBJECTS: 8, _V7_OBJECTS: 7, _V6_OBJECTS: 6,
    _V5_OBJECTS: 5, _V4_OBJECTS: 4, _V3_OBJECTS: 3, _V2_OBJECTS: 2,
}
_DELIVERY_SQL_CHECKS = (("settlement_delivery_proofs", "table", _DELIVERY_PROOF),) + tuple(
    (s.split()[2], "trigger", s) for s in _DELIVERY_TRIGGERS
)
_PROVENANCE_SQL_CHECKS = (("settlement_legacy_provenance", "table", _LEGACY_PROVENANCE),) + tuple(
    (s.split()[2], "trigger", s) for s in _LEGACY_PROVENANCE_TRIGGERS
)

_COLUMNS = {
    "settlement_legacy_provenance": [("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2),
        ("fence", "INTEGER", 1, 3), ("lease_json", "TEXT", 1, 0), ("payload_kind", "TEXT", 1, 0),
        ("payload_json", "TEXT", 1, 0), ("state", "TEXT", 1, 0), ("evidence_json", "TEXT", 1, 0),
        ("revision", "INTEGER", 1, 0), ("created_at", "REAL", 1, 0), ("updated_at", "REAL", 1, 0)],
    "settlement_delivery_proofs": [("intent_id", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0),
        ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0), ("authority_json", "TEXT", 1, 0)],
    "settlement_intent_binding": [("singleton", "INTEGER", 0, 1), ("kernel_store_id", "TEXT", 1, 0),
        ("runtime_source_id", "TEXT", 1, 0), ("journal_path", "TEXT", 1, 0), ("journal_incarnation_id", "TEXT", 1, 0)],
    "settlement_preentry_intents": [("intent_id", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0),
        ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0), ("lease_json", "TEXT", 1, 0),
        ("kernel_store_id", "TEXT", 1, 0), ("runtime_source_id", "TEXT", 1, 0), ("journal_path", "TEXT", 1, 0),
        ("journal_incarnation_id", "TEXT", 1, 0), ("created_at", "REAL", 1, 0)],
    "settlement_split_receipts": [("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2),
        ("fence", "INTEGER", 1, 3), ("decision_json", "TEXT", 1, 0), ("budget_json", "TEXT", 1, 0)],
    "settlement_lifecycle_receipts": [("store_id", "TEXT", 1, 1), ("outbox_sequence", "INTEGER", 1, 2),
        ("note_sequence", "INTEGER", 1, 0)],
    "settlement_meta": [("singleton", "INTEGER", 0, 1), ("version", "INTEGER", 1, 0),
        ("source_id", "TEXT", 1, 0), ("kernel_path", "TEXT", 1, 0)],
    "settlement_records": [("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2),
        ("fence", "INTEGER", 1, 3), ("lease_json", "TEXT", 1, 0), ("payload_kind", "TEXT", 1, 0),
        ("payload_json", "TEXT", 1, 0), ("state", "TEXT", 1, 0), ("evidence_json", "TEXT", 1, 0),
        ("revision", "INTEGER", 1, 0), ("created_at", "REAL", 1, 0), ("updated_at", "REAL", 1, 0)],
    "settlement_notes": [("sequence", "INTEGER", 0, 1), ("note_id", "TEXT", 1, 0),
        ("execution_id", "TEXT", 1, 0), ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0),
        ("phase", "TEXT", 1, 0), ("evidence_json", "TEXT", 1, 0), ("created_at", "REAL", 1, 0)],
    "settlement_recovery_cursor": [("singleton", "INTEGER", 0, 1), ("last_rowid", "INTEGER", 0, 0)],
}


def _identifier(value: Any, name: str) -> str:
    if type(value) is not str or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _positive(value: Any, name: str) -> float:
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive")
    return float(value)


def _json(value: Any) -> str:
    _json_value(value)
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _canonical_uuid(value: Any) -> bool:
    try:
        return type(value) is str and len(value) == 36 and str(UUID(value)) == value
    except ValueError:
        return False


def _valid_linux_supervisor_identity(identity: Any) -> bool:
    if (type(identity) is not dict or set(identity) != {"boot_id", "pid_namespace", "pid", "launch_id"}
            or type(identity["pid_namespace"]) is not int or not 0 < identity["pid_namespace"] < 2**64
            or type(identity["pid"]) is not int or not 0 < identity["pid"] < 2**31):
        return False
    return _canonical_uuid(identity["boot_id"]) and _canonical_uuid(identity["launch_id"])


def _linux_supervisor_identity(*, launch_id: str | None = None) -> dict[str, Any] | None:
    """Capture our own PID in the active Linux boot and PID namespace."""
    if not sys.platform.startswith("linux"):
        return None
    try:
        with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as stream:
            boot_id = stream.read(38).strip()
        identity = {"boot_id": boot_id, "pid_namespace": os.stat("/proc/self/ns/pid").st_ino,
                    "pid": os.getpid(), "launch_id": str(uuid4()) if launch_id is None else launch_id}
    except (OSError, ValueError):
        return None
    return identity if _valid_linux_supervisor_identity(identity) else None


def _activated_json(value: Any, deadline: float, *, max_bytes: int = 256 * 1024) -> str:
    """Bound activated evidence before allocation and check its original deadline."""
    def check():
        if time.monotonic() >= deadline:
            raise SettlementBusyError('settlement evidence encoding budget elapsed')

    check()
    stack = [(iter((value,)), None)]
    active = set()
    nodes = 0
    floor = 0
    while stack:
        check()
        try:
            item = next(stack[-1][0])
        except StopIteration:
            _, container = stack.pop()
            if container is not None:
                active.remove(container)
            continue
        nodes += 1
        if nodes > max_bytes:
            raise ValueError('settlement evidence has too many JSON values')
        kind = type(item)
        if kind is str:
            if len(item) > max_bytes - floor:
                raise ValueError('settlement evidence exceeds byte limit')
            floor += len(item.encode('utf-8')) + 2
        elif kind in (dict, list):
            container = id(item)
            if container in active or len(stack) > 64:
                raise ValueError('cyclic or too deeply nested settlement evidence')
            active.add(container)
            floor += 2
            if kind is dict:
                def entries(mapping):
                    for key, child in mapping.items():
                        if type(key) is not str:
                            raise ValueError('settlement evidence has a non-string key')
                        yield key
                        yield child
                iterator = entries(item)
            else:
                iterator = iter(item)
            stack.append((iterator, container))
        elif item is None or kind is bool:
            floor += 1
        elif kind is int:
            if item.bit_length() > 16384:
                raise ValueError('settlement evidence integer exceeds limit')
            floor += 1
        elif kind is float:
            if not math.isfinite(item):
                raise ValueError('settlement evidence has a non-finite number')
            floor += 1
        else:
            raise ValueError('settlement evidence contains an unsupported value')
        if floor > max_bytes:
            raise ValueError('settlement evidence exceeds byte limit')
    encoder = json.JSONEncoder(ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
    chunks = []
    total = 0
    for chunk in encoder.iterencode(value):
        check()
        total += len(chunk.encode('utf-8'))
        if total > max_bytes:
            raise ValueError('settlement evidence exceeds byte limit')
        chunks.append(chunk)
    check()
    return ''.join(chunks)


def _activated_identifier(value: Any, name: str, *, max_chars: int = 4096) -> str:
    if type(value) is not str or len(value) > max_chars:
        raise ValueError(name + ' exceeds the activated identity limit')
    return _identifier(value, name)


def _activated_identity(identity: ExecutionLease | Mapping[str, Any]) -> None:
    values = identity.to_dict() if isinstance(identity, ExecutionLease) else identity
    if not isinstance(values, Mapping):
        raise TypeError('identity must be an ExecutionLease or identity mapping')
    if 'identity' in values:
        values = values['identity']
    if not isinstance(values, Mapping):
        raise TypeError('identity must be an ExecutionLease or identity mapping')
    _activated_identifier(values.get('execution_id'), 'execution_id')


def _key(identity: ExecutionLease | Mapping[str, Any], *, allow_unclaimed: bool = False) -> tuple[str, int, int]:
    values = identity.to_dict() if isinstance(identity, ExecutionLease) else identity
    if not isinstance(values, Mapping):
        raise TypeError("identity must be an ExecutionLease or identity mapping")
    if "identity" in values:
        values = values["identity"]
    execution_id = _identifier(values["execution_id"], "execution_id")
    attempt, fence = values["attempt"], values["fence"]
    minimum = 0 if allow_unclaimed else 1
    if any(type(value) is not int or value < minimum for value in (attempt, fence)):
        raise ValueError("attempt and fence must be nonnegative integers" if allow_unclaimed
                         else "attempt and fence must be positive integers")
    return execution_id, attempt, fence


def _record(row: sqlite3.Row, *, strict: bool = False) -> dict[str, Any]:
    def load(value: str) -> Any:
        return _load_json(value, 'settlement receipt') if strict else json.loads(value)
    payload = load(row["payload_json"])
    return {"identity": {"execution_id": row["execution_id"], "attempt": row["attempt"], "fence": row["fence"]},
        "lease": load(row["lease_json"]), "result": payload if row["payload_kind"] == "result" else None,
        "deferred": payload if row["payload_kind"] == "deferred" else None, "state": row["state"],
        "evidence": load(row["evidence_json"]), "revision": row["revision"],
        "created_at": row["created_at"], "updated_at": row["updated_at"]}


def _note(row: sqlite3.Row) -> dict[str, Any]:
    return {"note_id": row["note_id"], "sequence": row["sequence"],
        "identity": {"execution_id": row["execution_id"], "attempt": row["attempt"], "fence": row["fence"]},
        "phase": row["phase"], "evidence": json.loads(row["evidence_json"]), "created_at": row["created_at"]}


def _validate_split(lease: ExecutionLease, fact: ExecutionResultV2,
                    decision: ExecutionResultV2, budget: BudgetEnvelope) -> None:
    if type(lease) is not ExecutionLease or type(fact) is not ExecutionResultV2 or type(decision) is not ExecutionResultV2:
        raise TypeError('split receipt requires a lease and two execution results')
    if type(budget) is not BudgetEnvelope:
        raise TypeError('split receipt requires a budget envelope')
    key = _key(lease)
    if any((item.execution_id, item.attempt, item.fence) != key for item in (fact, decision)):
        raise SettlementConflictError('split result identity differs from its lease')
    if (fact.status not in ('succeeded', 'failed') or decision.status != 'timed_out'
            or decision.error is None or decision.error.code not in ('handler_timeout', 'execution_deadline_exhausted')
            or fact.result_id == decision.result_id
            or (fact.started_at, fact.correlation_id, fact.causation_id) !=
               (decision.started_at, decision.correlation_id, decision.causation_id)):
        raise ValueError('split receipt must pair a handler fact with its distinct timeout decision')


def _read_split(connection: sqlite3.Connection, key: tuple[str, int, int],
                max_bytes: int) -> tuple[sqlite3.Row, dict[str, Any]] | None:
    """Validate bounded metadata and content in the caller's SQLite snapshot."""
    info = connection.execute(
        "SELECT CASE WHEN typeof(r.execution_id)='text' "
        "AND typeof(r.attempt)='integer' AND r.attempt>0 "
        "AND typeof(r.fence)='integer' AND r.fence>0 "
        "AND typeof(r.lease_json)='text' AND typeof(r.payload_json)='text' "
        "AND typeof(r.evidence_json)='text' AND typeof(s.decision_json)='text' "
        "AND typeof(s.budget_json)='text' AND r.payload_kind='result' "
        "AND r.split_kind='split_v1' "
        "AND r.state IN ('pending','recorded','superseded','recovery_required','error') "
        "AND typeof(r.revision)='integer' AND r.revision>0 "
        "AND typeof(r.created_at) IN ('integer','real') "
        "AND r.created_at BETWEEN -1.7976931348623157e308 AND 1.7976931348623157e308 "
        "AND typeof(r.updated_at) IN ('integer','real') "
        "AND r.updated_at BETWEEN -1.7976931348623157e308 AND 1.7976931348623157e308 "
        "THEN 1 ELSE 0 END AS valid_metadata, "
        "length(CAST(r.execution_id AS BLOB))+length(CAST(r.lease_json AS BLOB))+length(CAST(r.payload_json AS BLOB))+"
        "length(CAST(r.evidence_json AS BLOB))+length(CAST(s.decision_json AS BLOB))+"
        "length(CAST(s.budget_json AS BLOB)) AS total_bytes "
        "FROM settlement_records r JOIN settlement_split_receipts s USING(execution_id,attempt,fence) "
        "WHERE r.execution_id=? AND r.attempt=? AND r.fence=?", key).fetchone()
    if info is None:
        orphan = connection.execute('SELECT 1 FROM settlement_split_receipts '
            'WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
        if orphan is not None:
            raise SettlementConflictError('split receipt has no corresponding original result')
        parent = connection.execute("SELECT CASE WHEN split_kind='legacy' THEN 1 ELSE 0 END AS is_legacy "
            'FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
        if parent is not None and not parent['is_legacy']:
            raise SettlementConflictError('split receipt decision is missing')
        return None
    if not info['valid_metadata']:
        raise SettlementConflictError('split receipt metadata is malformed')
    if info['total_bytes'] > max_bytes:
        raise ValueError('split receipt exceeds inspection byte limit')
    row = connection.execute('SELECT r.*,s.decision_json,s.budget_json FROM settlement_records r '
        'JOIN settlement_split_receipts s USING(execution_id,attempt,fence) '
        'WHERE r.execution_id=? AND r.attempt=? AND r.fence=?', key).fetchone()
    receipt = _record(row, strict=True)
    if type(receipt['evidence']) is not dict:
        raise SettlementConflictError('split receipt evidence is malformed')
    _json_value(receipt['evidence'])
    decision = ExecutionResultV2.from_dict(_load_json(row['decision_json'], 'split decision'))
    budget = BudgetEnvelope.from_dict(_load_json(row['budget_json'], 'split budget'))
    if receipt['result'] is None or _key(receipt['lease']) != key:
        raise SettlementConflictError('split receipt identity or payload differs')
    _validate_split(ExecutionLease.from_dict(receipt['lease']),
                    ExecutionResultV2.from_dict(receipt['result']), decision, budget)
    receipt['split'] = {'decision': decision.to_dict(), 'budget': budget.to_dict()}
    return row, receipt


# Unknown acquisition/close outcomes retain the exact owner and its lock.
_UNKNOWN_INTENT_STORAGE_OWNERS = []

# Activations are retained until a confirmed close; losing a caller reference
# must not release participation while another operation can still be running.
_INTENT_ACTIVATIONS = set()


@contextmanager
def _legacy_public_exclusion(path: str):
    """Hold the stable-path OS lock even before the destination exists."""
    database, lock_path, _ = _coordination_paths(path)
    _assert_not_retired(database)
    descriptor = _open_lock_file(lock_path)
    state = {'publication_attempted': False, 'confirmed': False}
    try:
        try:
            _acquire(descriptor, exclusive=True, timeout=0, path=lock_path)
        except MaintenanceBusyError:
            try:
                os.close(descriptor)
            except BaseException:
                _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, descriptor))
                raise
            raise
        except BaseException as error:
            # Acquisition may have succeeded before the interruption.
            _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, descriptor))
            try:
                error.settlement_destination_path = path
                error.settlement_public_lock_owner_retained = True
            except Exception:
                pass
            raise
        try:
            _validate_lock_descriptor(descriptor, lock_path)
            _assert_not_retired(database)
            yield state
        finally:
            primary = sys.exc_info()[1]
            if primary is not None and state['publication_attempted'] and not state['confirmed']:
                _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, descriptor))
                try:
                    primary.settlement_destination_path = path
                    primary.settlement_public_lock_retained = True
                except Exception:
                    pass
                raise primary.with_traceback(primary.__traceback__)
            try:
                _unlock(descriptor)
            except BaseException as cleanup:
                _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, descriptor))
                if primary is not None:
                    try:
                        primary.settlement_public_lock_error = cleanup
                        primary.settlement_destination_path = path
                    except Exception:
                        pass
                    if isinstance(cleanup, Exception) or not isinstance(primary, Exception):
                        raise primary.with_traceback(primary.__traceback__) from cleanup
                raise
            try:
                os.close(descriptor)
            except BaseException as cleanup:
                _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, descriptor))
                if primary is not None:
                    try:
                        primary.settlement_public_lock_error = cleanup
                        primary.settlement_destination_path = path
                    except Exception:
                        pass
                    if isinstance(cleanup, Exception) or not isinstance(primary, Exception):
                        raise primary.with_traceback(primary.__traceback__) from cleanup
                raise
    except BaseException:
        raise


def _has_coordination_storage(path: str) -> bool:
    target = Path(path)
    candidates = (
        Path(path + _LOCK_SUFFIX),
        Path(path + _LOCK_ANCHOR_SUFFIX),
        Path(path + _METADATA_SUFFIX),
        Path(path + _RETIRED_SUFFIX),
        target.parent / _SNAPSHOT_READ_ONLY_MARKER,
    )
    for candidate in candidates:
        try:
            candidate.lstat()
            return True
        except FileNotFoundError:
            continue
        except OSError:
            return True
    return False


def _open_intent_connection(path: str, mode: str, deadline: float, *, maintenance_owner=None,
                            expected_identity=None, evidence=None) -> sqlite3.Connection:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise SettlementBusyError('settlement journal operation budget elapsed')
    cleanup = _ParticipationCleanupReceipt()
    participant = storage_participant(path, timeout=remaining, lease=maintenance_owner,
                                      _cleanup_receipt=cleanup)
    if evidence is not None:
        evidence.clean = False
    try:
        participant.__enter__()
    except MaintenanceBusyError as error:
        if cleanup.refusal is error:
            if evidence is not None:
                evidence.clean = True
        else:
            _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, participant))
        raise
    except BaseException:
        # Entry may have acquired the OS lock before an interruption. Keep the
        # exact owner even when the context manager cannot confirm its state.
        _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, participant))
        raise
    if mode != 'rwc' and not os.path.exists(path):
        try:
            participant.__exit__(None, None, None)
        except BaseException:
            _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, participant))
            raise
        if evidence is not None:
            evidence.clean = True
        raise sqlite3.OperationalError('settlement journal does not exist')
    try:
        if expected_identity is not None:
            stat = os.lstat(path)
            if (stat.st_dev, stat.st_ino) != expected_identity:
                raise SettlementBusyError('settlement destination identity changed before opening')
        connection = sqlite3.connect(Path(path).as_uri() + '?mode=' + mode, uri=True,
            factory=_ParticipatingConnection, timeout=0, isolation_level=None)
        connection._participation = participant
        connection._intent_owner_path = path
        return connection
    except BaseException:
        # SQLite acquisition or its handoff may have succeeded before an
        # interrupt. Keep the exact participant rather than guessing cleanup.
        _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, participant))
        raise


def _close_intent_connection(connection: sqlite3.Connection) -> None:
    try:
        connection.close()
    except BaseException:
        _UNKNOWN_INTENT_STORAGE_OWNERS.append((getattr(connection, '_intent_owner_path', None), connection))
        raise


def _close_intent_preserving_interrupt(connection: sqlite3.Connection) -> None:
    primary = sys.exc_info()[1]
    try:
        _close_intent_connection(connection)
    except BaseException as cleanup:
        if primary is not None and not isinstance(primary, Exception):
            raise primary.with_traceback(primary.__traceback__) from cleanup
        raise


def _close_legacy_source(connection: sqlite3.Connection) -> None:
    primary = sys.exc_info()[1]
    try:
        _close_intent_connection(connection)
    except BaseException as cleanup:
        if primary is not None:
            try:
                primary.settlement_source_close_error = cleanup
            except Exception:
                pass
            if isinstance(cleanup, Exception) or not isinstance(primary, Exception):
                raise primary.with_traceback(primary.__traceback__) from cleanup
        raise


def _create_legacy_destination(path: str) -> tuple[int, int]:
    try:
        with open(path, 'xb') as artifact:
            stat = os.fstat(artifact.fileno())
            return stat.st_dev, stat.st_ino
    except BaseException as error:
        try:
            error.settlement_destination_path = path
            error.settlement_cleanup_error = SettlementBusyError('destination creation ownership requires reconciliation')
        except Exception:
            pass
        raise


def _cleanup_legacy_copy(path: str, identity: tuple[int, int], owner_start: int,
                         primary: BaseException, maintenance_owner=None) -> None:
    """Remove only our closed, unchanged destination; retain uncertain owners."""
    exclusion = None
    try:
        if any(owner_path == path for owner_path, _ in _UNKNOWN_INTENT_STORAGE_OWNERS[owner_start:]):
            raise SettlementBusyError('settlement destination connection close or acquisition is unknown')
        if not os.path.lexists(path):
            return
        if maintenance_owner is None:
            exclusion = maintenance_lease(path, 'settlement-copy-cleanup', 'remove failed copy', timeout=0)
            try:
                maintenance_owner = exclusion.__enter__()
            except MaintenanceBusyError:
                raise
            except BaseException:
                _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, exclusion))
                raise
        maintenance_owner.check(path)
        try:
            if any(owner_path == path for owner_path, _ in _UNKNOWN_INTENT_STORAGE_OWNERS[owner_start:]):
                raise SettlementBusyError('settlement destination connection close or acquisition is unknown')
            if any(os.path.lexists(path + suffix) for suffix in ('-wal', '-shm', '-journal')):
                raise SettlementBusyError('settlement destination sidecar ownership is unknown')
            try:
                stat = os.lstat(path)
            except FileNotFoundError:
                return
            if (stat.st_dev, stat.st_ino) != identity:
                raise SettlementBusyError('settlement destination identity changed')
            os.unlink(path)
        finally:
            if exclusion is not None:
                try:
                    exclusion.__exit__(None, None, None)
                except BaseException:
                    _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, exclusion))
                    raise
    except BaseException as cleanup:
        try:
            primary.settlement_cleanup_error = cleanup
            primary.settlement_destination_path = path
        except Exception:
            pass
        if not isinstance(cleanup, Exception) and isinstance(primary, Exception):
            raise cleanup.with_traceback(cleanup.__traceback__) from primary


@contextmanager
def _legacy_target_owner(path: str, identity: tuple[int, int], owner_start: int):
    context = maintenance_lease(path, 'settlement-copy', 'legacy copy', lease_seconds=86400, timeout=0)
    try:
        lease = context.__enter__()
    except BaseException as error:
        if not isinstance(error, MaintenanceBusyError):
            _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, context))
        try:
            error.settlement_destination_path = path
        except Exception:
            pass
        raise
    try:
        current = os.lstat(path)
        if (current.st_dev, current.st_ino) != identity:
            raise SettlementBusyError('settlement destination identity changed before copy')
        yield lease
    finally:
        primary = sys.exc_info()[1]
        if any(owner_path == path for owner_path, _ in _UNKNOWN_INTENT_STORAGE_OWNERS[owner_start:]):
            _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, context))
        else:
            try:
                context.__exit__(None, None, None)
            except BaseException as cleanup:
                _UNKNOWN_INTENT_STORAGE_OWNERS.append((path, context))
                if primary is not None:
                    try:
                        primary.settlement_maintenance_exit_error = cleanup
                    except Exception:
                        pass
                    if isinstance(cleanup, Exception) or not isinstance(primary, Exception):
                        raise primary.with_traceback(primary.__traceback__) from cleanup
                raise


def _finish_legacy_staging(staging: Path, path: str, lock_identity: tuple[int, int]) -> None:
    """Keep coordination names: participants can hold them after DB removal.

    The maintenance protocol permits participants on a missing database, so
    releasing the exclusive lock cannot establish that its names are unused.
    The small private directory is deliberately retained.
    """


@contextmanager
def _legacy_staging_lifetime(staging: Path, path: str, identity: tuple[int, int], destination: str):
    """Clean confirmed pre-publication failures; retain uncertain ownership."""
    owner_start = len(_UNKNOWN_INTENT_STORAGE_OWNERS)
    state = None
    try:
        with _legacy_public_exclusion(destination) as state:
            yield state
    except BaseException as primary:
        try:
            primary.settlement_staging_path = str(staging)
            primary.settlement_destination_path = destination
        except Exception:
            pass
        unknown = any(owner_path in (path, destination)
                      for owner_path, _ in _UNKNOWN_INTENT_STORAGE_OWNERS[owner_start:])
        if not unknown and not (state and state['publication_attempted']):
            _cleanup_legacy_copy(path, identity, owner_start, primary)
            if not os.path.lexists(path):
                try:
                    lock_path = _coordination_paths(path)[1]
                    stat = os.lstat(lock_path)
                    _finish_legacy_staging(staging, path, (stat.st_dev, stat.st_ino))
                except BaseException as cleanup:
                    try:
                        primary.settlement_cleanup_error = cleanup
                    except Exception:
                        pass
                    if not isinstance(cleanup, Exception) and isinstance(primary, Exception):
                        raise cleanup.with_traceback(cleanup.__traceback__) from primary
        raise


def _settlement_single_file(path: Path, deadline: float, *, intent: bool = False,
                            maintenance_owner=None, expected_identity=None) -> None:
    """Checkpoint and leave DELETE mode before publishing a main file alone."""
    if time.monotonic() >= deadline:
        raise SettlementBusyError('settlement upgrade budget elapsed')
    connection = (_open_intent_connection(str(path), 'rw', deadline, maintenance_owner=maintenance_owner,
                                          expected_identity=expected_identity) if intent else
                  sqlite3.connect(path, timeout=0, isolation_level=None))
    try:
        mode = connection.execute('PRAGMA journal_mode').fetchone()[0]
        if mode == 'wal':
            status = connection.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
            if status is None or status[0] != 0 or status[1] != status[2]:
                raise SettlementBusyError('settlement staging WAL checkpoint remains busy')
        if mode != 'delete':
            mode = connection.execute('PRAGMA journal_mode=DELETE').fetchone()[0]
        if mode.lower() != 'delete':
            raise SettlementBusyError('settlement staging could not enter single-file mode')
    except sqlite3.OperationalError as exc:
        raise SettlementBusyError('settlement staging single-file conversion failed') from exc
    finally:
        if intent:
            _close_intent_preserving_interrupt(connection)
        else:
            connection.close()
    if time.monotonic() >= deadline:
        raise SettlementBusyError('settlement upgrade budget elapsed')
    if any(os.path.lexists(str(path) + suffix) for suffix in ('-wal', '-shm', '-journal')):
        raise SettlementBusyError('settlement staging sidecar ownership remains unknown')


def _authorize_copy_preflight(verify_host: Callable[[Any, dict[str, Any]], bool], credential: Any,
                              claim: dict[str, Any], deadline: float) -> None:
    if time.monotonic() >= deadline:
        raise SettlementBusyError('settlement upgrade budget elapsed')
    try:
        accepted = verify_host(credential, dict(claim)) is True
    except Exception as exc:
        raise SettlementBindingError('host authorization unavailable') from exc
    if not accepted:
        raise SettlementBindingError('host authorization denied')
    if time.monotonic() >= deadline:
        raise SettlementBusyError('settlement upgrade budget elapsed')


def _check_copy_destination(destination_path: Path) -> None:
    if any(os.path.lexists(str(destination_path) + suffix) for suffix in ('', '-wal', '-shm', '-journal')):
        raise FileExistsError('settlement destination or sidecar exists; outcome requires host reconciliation')


def _stream_sha256(handle: Any) -> bytes:
    """Compute SHA-256 over the full contents of an open binary file handle."""
    handle.seek(0)
    digest = hashlib.sha256()
    while True:
        chunk = handle.read(65536)
        if not chunk:
            break
        digest.update(chunk)
    return digest.digest()


def _sync_and_fingerprint_stage(path: Path, identity: tuple[int, int], mismatch_message: str) -> tuple[int, bytes]:
    """Fsync a staging journal, confirm its identity, and return its size and SHA-256 digest."""
    with open(path, 'r+b') as artifact:
        os.fsync(artifact.fileno())
        stat_result = os.fstat(artifact.fileno())
        if (stat_result.st_dev, stat_result.st_ino) != identity:
            raise SettlementBusyError(mismatch_message)
        return stat_result.st_size, _stream_sha256(artifact)


def _verify_stage_fingerprint(path: Path, identity: tuple[int, int], expected_size: int,
                              expected_digest: bytes, mismatch_message: str) -> None:
    """Verify path still matches the exact synced identity, byte length, and SHA-256 digest."""
    stat_result = os.lstat(path)
    if (stat_result.st_dev, stat_result.st_ino) != identity or stat_result.st_size != expected_size:
        raise SettlementBusyError(mismatch_message)
    with open(path, 'rb') as artifact:
        stat_open = os.fstat(artifact.fileno())
        if (stat_open.st_dev, stat_open.st_ino) != identity or stat_open.st_size != expected_size:
            raise SettlementBusyError(mismatch_message)
        if _stream_sha256(artifact) != expected_digest:
            raise SettlementBusyError(mismatch_message)


_DEFAULT_TIMEOUT: float = .5 if os.name == "nt" else .1


class SettlementJournal:
    """Full-sync SQLite facts bound to ``source_id`` and resolved Kernel path.

    Connections are operation-local and hold shared maintenance participation
    until close. No Kernel, telemetry, or shared Python lock is acquired.
    BUSY/LOCKED and read-budget expiry raise visibly. Transient
    ``:memory:`` Kernels cannot offer this independent durable obligation store.
    """

    def __init__(self, path: str | Path, *, source_id: str, kernel_path: str | Path,
                 timeout_seconds: float = _DEFAULT_TIMEOUT) -> None:
        self._bind(path, source_id=source_id, kernel_path=kernel_path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        cold_uncontended = (
            timeout_seconds == _DEFAULT_TIMEOUT
            and not any(
                os.path.lexists(self.path + suffix)
                for suffix in (
                    "", "-wal", "-shm", "-journal",
                    ".sdk-lock", ".sdk-lock-anchor",
                    ".sdk-retired.json", ".sdk-snapshot-readonly",
                )
            )
        )
        effective_timeout = max(timeout_seconds, 1.0) if cold_uncontended else timeout_seconds
        try:
            existing_size = os.path.getsize(self.path) if (not cold_uncontended and os.path.isfile(self.path)) else 0
        except OSError:
            existing_size = 0
        if existing_size > 0:
            with self._connection(effective_timeout) as connection:
                version = self._validate(connection)
                if version == 2:
                    raise SettlementBindingError("settlement journal v2 requires explicit copy upgrade")
                if version in (5, 6, 7, 8):
                    raise SettlementBindingError("settlement journal requires an explicit version-aware opener")
            return
        with self._connection(effective_timeout, write=True, initialize=True) as connection:
            existing = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()
            if existing is None:
                for statement in _SCHEMA:
                    connection.execute(statement.replace("CHECK(version=2)", "CHECK(version=4)"))
                connection.execute(_LIFECYCLE_RECEIPTS)
                connection.execute("INSERT INTO settlement_meta VALUES(1,4,?,?)", (self.source_id, self.kernel_path))
                connection.execute("INSERT INTO settlement_recovery_cursor VALUES(1,NULL)")
            version = self._validate(connection)
            if version == 2:
                raise SettlementBindingError("settlement journal v2 requires explicit copy upgrade")
            if version in (5, 6, 7, 8):
                raise SettlementBindingError("settlement journal requires an explicit version-aware opener")

    def _bind(self, path: str | Path, *, source_id: str, kernel_path: str | Path) -> None:
        self._readonly = False
        self._split_enabled = False
        self._intent_binding = None
        self._delivery_enabled = False
        self._maintenance_owner = None
        self._legacy_identity = None
        self._validated_schema_key = None
        self._write_seq = 0
        # Every opener must participate before it can discover a journal's
        # version; otherwise legacy openers can race v6 maintenance.
        self._intent_connection = True
        if str(path) == ":memory:" or str(kernel_path) == ":memory:":
            raise ValueError("settlement journal requires persistent filesystem paths")
        self.path = str(Path(path).expanduser().resolve())
        self.kernel_path = str(Path(kernel_path).expanduser().resolve())
        self.source_id = _identifier(source_id, "source_id")
        if self.path == self.kernel_path:
            raise SettlementBindingError("settlement journal must be separate from the Kernel")

    @classmethod
    def open_readonly(cls, path: str | Path, *, source_id: str, kernel_path: str | Path,
                      timeout_seconds: float = _DEFAULT_TIMEOUT) -> SettlementJournal:
        """Validate existing receipts without creating or changing storage."""
        journal = cls.__new__(cls)
        journal._bind(path, source_id=source_id, kernel_path=kernel_path)
        journal._readonly = True
        with journal._connection(timeout_seconds) as connection:
            if journal._validate(connection) in (5, 6):
                raise SettlementBindingError('settlement journal requires an explicit version-aware opener')
        return journal

    @classmethod
    def open_existing(cls, path: str | Path, *, source_id: str, kernel_path: str | Path,
                      timeout_seconds: float = _DEFAULT_TIMEOUT) -> SettlementJournal:
        """Open an existing v3 or v4 journal without upgrading storage."""
        journal = cls.__new__(cls)
        journal._bind(path, source_id=source_id, kernel_path=kernel_path)
        with journal._connection(timeout_seconds, write=True) as connection:
            version = journal._validate(connection)
            if version not in (3, 4):
                raise SettlementBindingError('settlement journal version requires explicit compatible support')
        return journal

    @classmethod
    def open_split(cls, path: str | Path, *, source_id: str, kernel_path: str | Path,
                   timeout_seconds: float = _DEFAULT_TIMEOUT) -> SettlementJournal:
        """Open a v5 journal for split-aware maintenance; not a runtime activation."""
        journal = cls.__new__(cls)
        journal._bind(path, source_id=source_id, kernel_path=kernel_path)
        journal._split_enabled = True
        with journal._connection(timeout_seconds, split=True) as connection:
            if journal._validate(connection) != 5:
                raise SettlementBindingError('split receipts require a v5 journal')
        return journal

    @classmethod
    def open_intents(cls, path: str | Path, *, source_id: str, kernel_path: str | Path,
                     kernel_store_id: str, journal_incarnation_id: str,
                     timeout_seconds: float = _DEFAULT_TIMEOUT) -> SettlementJournal:
        """Open an explicitly activated v6 journal; never create or relocate it."""
        journal = cls.__new__(cls)
        journal._bind(path, source_id=source_id, kernel_path=kernel_path)
        journal._bounded_intent_id(journal.path, 'journal_path')
        journal._intent_connection = True
        journal._intent_binding = (journal._bounded_intent_id(kernel_store_id, 'kernel_store_id'),
            journal._bounded_intent_id(source_id, 'runtime_source_id'), journal.path,
            journal._bounded_intent_id(journal_incarnation_id, 'journal_incarnation_id'))
        with journal._connection(timeout_seconds) as connection:
            if journal._validate(connection) != 6:
                raise SettlementBindingError('pre-entry intents require a v6 journal')
        return journal

    @classmethod
    def create_or_open_provenance(cls, path: str | Path, *, source_id: str,
                                  kernel_path: str | Path, kernel_store_id: str,
                                  timeout_seconds: float = 5.0) -> Mapping[str, str]:
        """Create a fresh v8 journal, or validate and reuse its exact binding.

        Creation requires an empty Kernel execution history and holds its SQLite
        writer admission until the journal is published. This is not an upgrade
        or authorization to discard a previous journal. Cooperative storage
        participation is required; external file replacement is unsupported.
        """
        deadline = time.monotonic() + _positive(timeout_seconds, 'timeout_seconds')
        requested = Path(path).expanduser()
        destination = requested.parent.resolve() / requested.name
        journal = cls.__new__(cls)
        journal._bind(destination, source_id=source_id, kernel_path=kernel_path)
        # Do not silently follow an existing destination symlink.
        if journal.path != str(destination):
            raise SettlementBindingError('settlement journal destination is a symlink')
        cls._bounded_intent_id(journal.path, 'journal_path')
        cls._bounded_intent_id(journal.kernel_path, 'kernel_path')
        cls._bounded_intent_id(source_id, 'runtime_source_id')
        cls._bounded_intent_id(kernel_store_id, 'kernel_store_id')
        destination.parent.mkdir(parents=True, exist_ok=True)

        def remaining():
            value = deadline - time.monotonic()
            if value <= 0:
                raise SettlementBusyError('settlement creation budget elapsed')
            return value

        # The Kernel lock closes the empty-history check/publication race with
        # cooperating SQLite writers. Never create the Kernel as a side effect.
        kernel = _open_intent_connection(journal.kernel_path, 'rw', deadline)
        try:
            from ._sqlite_schema import existing_table_names, validate_schema

            kernel.row_factory = sqlite3.Row
            retry_sqlite_admission(lambda: kernel.execute('BEGIN IMMEDIATE'), deadline=deadline,
                expired=SettlementBusyError('Kernel admission budget elapsed'))
            validate_schema(kernel, {name for name in existing_table_names(kernel)
                                     if name.startswith('kernel_')})
            rows = kernel.execute("SELECT store_id FROM kernel_store_identity WHERE singleton=1").fetchall()
            if len(rows) != 1 or rows[0][0] != kernel_store_id:
                raise SettlementBindingError('Kernel store identity differs')

            if os.path.lexists(journal.path):
                info = os.lstat(journal.path)
                if not stat.S_ISREG(info.st_mode) or not info.st_ino:
                    raise SettlementBindingError('settlement journal physical identity is unavailable')
                # SQLite may need to roll back an interrupted write before its
                # first read. Keep the validation SQL query-only.
                connection = _open_intent_connection(journal.path, 'rw', deadline,
                    expected_identity=(info.st_dev, info.st_ino))
                try:
                    connection.row_factory = sqlite3.Row
                    connection.execute('PRAGMA query_only=ON')
                    connection.execute('BEGIN')
                    version = retry_sqlite_admission(lambda: journal._validate(connection),
                        deadline=deadline, expired=SettlementBusyError('settlement creation budget elapsed'))
                    if version != 8:
                        raise SettlementBindingError('settlement journal requires v8')
                    rows = connection.execute(
                        "SELECT CASE WHEN typeof(kernel_store_id)='text' AND length(CAST(kernel_store_id AS BLOB))<=4096 THEN kernel_store_id END,"
                        "CASE WHEN typeof(runtime_source_id)='text' AND length(CAST(runtime_source_id AS BLOB))<=4096 THEN runtime_source_id END,"
                        "CASE WHEN typeof(journal_path)='text' AND length(CAST(journal_path AS BLOB))<=4096 THEN journal_path END,"
                        "CASE WHEN typeof(journal_incarnation_id)='text' AND length(CAST(journal_incarnation_id AS BLOB))<=4096 THEN journal_incarnation_id END "
                        "FROM settlement_intent_binding LIMIT 2").fetchall()
                    if len(rows) != 1 or tuple(rows[0])[:3] != (kernel_store_id, source_id, journal.path):
                        raise SettlementBindingError('settlement intent binding differs')
                    incarnation = cls._bounded_intent_id(rows[0][3], 'journal_incarnation_id')
                    current = os.lstat(journal.path)
                    if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
                        raise SettlementBindingError('settlement journal identity changed')
                    remaining()
                    # A previous creator may have linked this inode and been
                    # interrupted before syncing its directory entry. Reopen
                    # must complete that durability step before success.
                    if os.name == 'posix':
                        directory = os.open(destination.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                        try:
                            os.fsync(directory)
                        finally:
                            os.close(directory)
                    remaining()
                finally:
                    _close_intent_preserving_interrupt(connection)
            else:
                if kernel.execute('SELECT 1 FROM kernel_executions LIMIT 1').fetchone() is not None:
                    raise SettlementBindingError('fresh settlement journal requires an empty Kernel execution history')
                if any(os.path.lexists(journal.path + suffix) for suffix in ('-wal', '-shm', '-journal')):
                    raise SettlementBindingError('settlement destination sidecar exists')
                incarnation = uuid4().hex
                staging = Path(tempfile.mkdtemp(prefix='.settlement-fresh-v8-', dir=destination.parent))
                temporary = staging / 'journal.sqlite3'
                identity = _create_legacy_destination(str(temporary))
                target = cls.__new__(cls)
                target._bind(temporary, source_id=source_id, kernel_path=journal.kernel_path)
                with _legacy_staging_lifetime(staging, str(temporary), identity, journal.path) as state:
                    db = sqlite3.connect(str(temporary), timeout=remaining(), isolation_level=None)
                    try:
                        db.row_factory = sqlite3.Row
                        db.execute("PRAGMA trusted_schema=OFF")
                        mode = db.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
                        if str(mode).lower() != "delete":
                            raise SettlementBindingError("settlement staging requires DELETE journal mode")
                        db.execute("PRAGMA synchronous=OFF")
                        db.execute("BEGIN IMMEDIATE")
                        for statement in _SCHEMA:
                            db.execute(statement.replace('CHECK(version=2)', 'CHECK(version=8)'))
                        for statement in (_LIFECYCLE_RECEIPTS, _INTENT_BINDING, _INTENT_TABLE,
                                          _DELIVERY_PROOF, *_DELIVERY_TRIGGERS,
                                          _LEGACY_PROVENANCE, *_LEGACY_PROVENANCE_TRIGGERS):
                            db.execute(statement)
                        db.execute('INSERT INTO settlement_meta VALUES(1,8,?,?)', (source_id, journal.kernel_path))
                        db.execute('INSERT INTO settlement_recovery_cursor VALUES(1,NULL)')
                        db.execute('INSERT INTO settlement_intent_binding VALUES(1,?,?,?,?)',
                                   (kernel_store_id, source_id, journal.path, incarnation))
                        if target._validate(db) != 8:
                            raise SettlementBindingError('fresh settlement schema differs')
                        db.commit()
                    except BaseException:
                        if db.in_transaction:
                            try:
                                db.rollback()
                            except Exception:
                                pass
                        raise
                    finally:
                        db.close()
                    if time.monotonic() >= deadline:
                        raise SettlementBusyError('settlement creation budget elapsed')
                    if any(os.path.lexists(str(temporary) + suffix) for suffix in ('-wal', '-shm', '-journal')):
                        raise SettlementBusyError('settlement staging sidecar exists')
                    expected_size, expected_digest = _sync_and_fingerprint_stage(
                        temporary, identity, 'settlement staging identity changed')
                    remaining()
                    if any(os.path.lexists(journal.path + suffix) for suffix in ('', '-wal', '-shm', '-journal')):
                        raise FileExistsError('settlement destination or sidecar exists')
                    state['publication_attempted'] = True
                    os.link(temporary, destination)
                    _verify_stage_fingerprint(
                        destination, identity, expected_size, expected_digest,
                        'settlement publication identity differs')
                    if any(os.path.lexists(journal.path + suffix) for suffix in ('-wal', '-shm', '-journal')):
                        raise SettlementBusyError('settlement destination sidecar appeared')
                    if os.name == 'posix':
                        directory = os.open(destination.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                        try:
                            os.fsync(directory)
                        finally:
                            os.close(directory)
                    os.unlink(temporary)
                    try:
                        os.rmdir(staging)
                    except OSError:
                        pass
        finally:
            _close_intent_preserving_interrupt(kernel)
        return MappingProxyType({'path': journal.path, 'source_id': source_id,
            'kernel_path': journal.kernel_path, 'kernel_store_id': kernel_store_id,
            'journal_incarnation_id': incarnation})

    @classmethod
    def upgrade_v4_copy(cls, source: str | Path, destination: str | Path, *, source_id: str,
                        kernel_path: str | Path, operation_id: str, credential: Any,
                        verify_host: Callable[[Any, dict[str, Any]], bool],
                        timeout_seconds: float = 5.0) -> SettlementJournal:
        """Copy isolated v4 to v5 under continuous host-verified exclusion.

        The verifier must establish exclusion of source writers and of all
        destination main/sidecar names and connections through later cutover.
        This function neither fences writers nor activates the destination.
        """
        deadline = time.monotonic() + _positive(timeout_seconds, 'timeout_seconds')
        _identifier(operation_id, 'operation_id')
        if not callable(verify_host):
            raise TypeError('a trusted host verifier is required')
        reader = cls.__new__(cls)
        reader._bind(source, source_id=source_id, kernel_path=kernel_path)
        reader._readonly = True
        requested = Path(destination).expanduser()
        destination_path = requested.parent.resolve() / requested.name
        if str(destination_path) == reader.path:
            raise SettlementBindingError('settlement upgrade requires a separate destination')
        if str(destination_path) == reader.kernel_path:
            raise SettlementBindingError('settlement destination must differ from the Kernel path')
        claim = {'operation_id': operation_id, 'source': reader.path,
                 'destination': str(destination_path), 'kernel_path': reader.kernel_path,
                 'source_id': source_id, 'source_version': 4, 'target_version': 5,
                 'exclusion': 'source_writers_and_destination_namespace_through_cutover'}
        _authorize_copy_preflight(verify_host, credential, claim, deadline)
        # Host-verified exclusion authorizes the upgrade's own source reads.
        reader._intent_connection = False
        with reader._connection(max(.001, deadline - time.monotonic())) as connection:
            if reader._validate(connection) != 4:
                raise SettlementBindingError('settlement upgrade requires schema v4')
        _check_copy_destination(destination_path)
        staging = Path(tempfile.mkdtemp(prefix='.settlement-v5-', dir=destination_path.parent))
        temporary = staging / 'journal.sqlite3'
        temporary_identity = None
        target = cls.__new__(cls)
        target._bind(temporary, source_id=source_id, kernel_path=kernel_path)
        target._intent_connection = False  # private staging under host exclusion
        try:
            src = sqlite3.connect(Path(reader.path).as_uri() + '?mode=ro', uri=True, timeout=0)
            try:
                dst = sqlite3.connect(target.path, timeout=0)
                try:
                    stat = os.lstat(temporary)
                    temporary_identity = (stat.st_dev, stat.st_ino)
                    def progress(_status, _remaining, _total):
                        if time.monotonic() >= deadline:
                            raise SettlementBusyError('settlement upgrade budget elapsed')
                    src.backup(dst, pages=64, progress=progress, sleep=.01)
                finally:
                    dst.close()
            finally:
                src.close()
            with target._connection(max(.001, deadline - time.monotonic()), write=True, initialize=True) as connection:
                if target._validate(connection) != 4:
                    raise SettlementBindingError('settlement copy is not schema v4')
                connection.execute('ALTER TABLE settlement_meta RENAME TO settlement_meta_v4')
                connection.execute(_SCHEMA[0].replace('CHECK(version=2)', 'CHECK(version=5)'))
                connection.execute('INSERT INTO settlement_meta SELECT singleton,5,source_id,kernel_path FROM settlement_meta_v4')
                connection.execute('DROP TABLE settlement_meta_v4')
                connection.execute("ALTER TABLE settlement_records ADD COLUMN split_kind TEXT NOT NULL DEFAULT 'legacy' CHECK(split_kind IN ('legacy','split_v1'))")
                connection.execute(_SPLIT_RECEIPTS)
                target._validate(connection)
                if time.monotonic() >= deadline:
                    raise SettlementBusyError('settlement upgrade budget elapsed')
            _settlement_single_file(temporary, deadline)
            with open(temporary, 'r+b') as artifact:
                os.fsync(artifact.fileno())
            if time.monotonic() >= deadline:
                raise SettlementBusyError('settlement upgrade budget elapsed')
            # No replacement: after publication failure or interruption the
            # caller must inspect the destination before retrying.
            _authorize_copy_preflight(verify_host, credential, claim, deadline)
            _check_copy_destination(destination_path)
            os.link(temporary, destination_path)
            if os.name == 'posix':
                directory = os.open(destination_path.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            published = cls.__new__(cls)
            published._bind(destination_path, source_id=source_id, kernel_path=kernel_path)
            published._split_enabled = True
            published._intent_connection = False  # host still owns cutover exclusion
            with published._connection(max(.001, deadline - time.monotonic()), split=True) as connection:
                if published._validate(connection) != 5:
                    raise SettlementBindingError('split receipts require a v5 journal')
            published._intent_connection = True
            return published
        finally:
            primary = sys.exc_info()[1]
            # A live or uncertain sidecar owner retains the entire staging
            # directory for host inspection. Never delete sidecars here.
            try:
                if any(os.path.lexists(str(temporary) + suffix) for suffix in ('-wal', '-shm', '-journal')):
                    raise SettlementBusyError(f'settlement staging sidecars retained at {staging}')
                if os.path.lexists(temporary):
                    stat = os.lstat(temporary)
                    if temporary_identity is None or (stat.st_dev, stat.st_ino) != temporary_identity:
                        raise SettlementBusyError(f'settlement staging identity unknown at {staging}')
                    temporary.unlink()
                staging.rmdir()
            except BaseException as cleanup:
                if not isinstance(cleanup, Exception) and (primary is None or isinstance(primary, Exception)):
                    try:
                        cleanup.settlement_primary_error = primary
                        cleanup.settlement_staging_path = str(staging)
                    except Exception:
                        pass
                    raise cleanup.with_traceback(cleanup.__traceback__)
                if primary is None:
                    raise SettlementBusyError(
                        f'settlement staging cleanup unknown at {staging}; destination requires reconciliation') from cleanup
                # Preserve the original exception, including interrupts. Attach
                # cleanup uncertainty when the exception type permits it.
                try:
                    primary.settlement_cleanup_error = cleanup
                    primary.settlement_staging_path = str(staging)
                except Exception:
                    pass

    @classmethod
    def upgrade_v4_intent_copy(cls, source: str | Path, destination: str | Path, *, source_id: str,
                        kernel_path: str | Path, kernel_store_id: str, journal_incarnation_id: str,
                        operation_id: str, credential: Any,
                        verify_host: Callable[[Any, dict[str, Any]], bool],
                        timeout_seconds: float = 5.0, _delivery_schema: bool = False,
                        _provenance_schema: bool = False) -> Mapping[str, str]:
        """Copy isolated v4 to v6 under continuous host-verified exclusion.

        The verifier must establish exclusion of source writers and of all
        destination main/sidecar names and connections through later cutover.
        This function neither fences writers nor activates the destination.
        It returns an immutable binding; open only after host exclusion ends.
        """
        deadline = time.monotonic() + _positive(timeout_seconds, 'timeout_seconds')
        _identifier(operation_id, 'operation_id')
        cls._bounded_intent_id(kernel_store_id, 'kernel_store_id')
        cls._bounded_intent_id(source_id, 'runtime_source_id')
        cls._bounded_intent_id(journal_incarnation_id, 'journal_incarnation_id')
        if not callable(verify_host):
            raise TypeError('a trusted host verifier is required')
        reader = cls.__new__(cls)
        reader._bind(source, source_id=source_id, kernel_path=kernel_path)
        reader._readonly = True
        requested = Path(destination).expanduser()
        destination_path = requested.parent.resolve() / requested.name
        cls._bounded_intent_id(str(destination_path), 'journal_path')
        if str(destination_path) == reader.path:
            raise SettlementBindingError('settlement upgrade requires a separate destination')
        if str(destination_path) == reader.kernel_path:
            raise SettlementBindingError('settlement destination must differ from the Kernel path')
        claim = {'operation_id': operation_id, 'source': reader.path,
                 'destination': str(destination_path), 'kernel_path': reader.kernel_path,
                 'source_id': source_id, 'source_version': 4, 'target_version': 8 if _provenance_schema else 7 if _delivery_schema else 6, 'kernel_store_id': kernel_store_id,
                 'journal_incarnation_id': journal_incarnation_id,
                 'exclusion': 'source_writers_and_destination_namespace_through_cutover'}
        _authorize_copy_preflight(verify_host, credential, claim, deadline)
        # Only the host-authorized upgrade may read under its exclusion.
        reader._intent_connection = False
        with reader._connection(max(.001, deadline - time.monotonic())) as connection:
            if reader._validate(connection) != 4:
                raise SettlementBindingError('settlement upgrade requires schema v4')
        _check_copy_destination(destination_path)
        staging = Path(tempfile.mkdtemp(prefix='.settlement-v6-', dir=destination_path.parent))
        temporary = staging / 'journal.sqlite3'
        identity = _create_legacy_destination(str(temporary))
        target = cls.__new__(cls)
        target._bind(temporary, source_id=source_id, kernel_path=kernel_path)
        target._intent_connection = True
        with _legacy_staging_lifetime(staging, str(temporary), identity, str(destination_path)) as public_state:
            owner_start = len(_UNKNOWN_INTENT_STORAGE_OWNERS)
            with _legacy_target_owner(str(temporary), identity, owner_start) as owner:
                target._maintenance_owner = owner
                target._legacy_identity = identity
                src = sqlite3.connect(Path(reader.path).as_uri() + '?mode=ro', uri=True, timeout=0)
                try:
                    dst = _open_intent_connection(target.path, 'rw', deadline,
                                                  maintenance_owner=owner, expected_identity=identity)
                    try:
                        def progress(_status, _remaining, _total):
                            if time.monotonic() >= deadline:
                                raise SettlementBusyError('settlement upgrade budget elapsed')
                        src.backup(dst, pages=64, progress=progress, sleep=.01)
                    finally:
                        _close_intent_preserving_interrupt(dst)
                finally:
                    primary = sys.exc_info()[1]
                    try:
                        src.close()
                    except BaseException as cleanup:
                        _UNKNOWN_INTENT_STORAGE_OWNERS.append((target.path, src))
                        if primary is not None and not isinstance(primary, Exception):
                            raise primary.with_traceback(primary.__traceback__) from cleanup
                        raise
                with target._connection(max(.001, deadline - time.monotonic()), write=True, initialize=True, deadline_at=deadline) as connection:
                    if target._validate(connection) != 4:
                        raise SettlementBindingError('settlement copy is not schema v4')
                    connection.execute('ALTER TABLE settlement_meta RENAME TO settlement_meta_v4')
                    target_version = 8 if _provenance_schema else 7 if _delivery_schema else 6
                    connection.execute(_SCHEMA[0].replace('CHECK(version=2)', f'CHECK(version={target_version})'))
                    connection.execute(f'INSERT INTO settlement_meta SELECT singleton,{target_version},source_id,kernel_path FROM settlement_meta_v4')
                    connection.execute('DROP TABLE settlement_meta_v4')
                    connection.execute(_INTENT_BINDING)
                    connection.execute(_INTENT_TABLE)
                    if _delivery_schema or _provenance_schema:
                        connection.execute(_DELIVERY_PROOF)
                        for statement in _DELIVERY_TRIGGERS:
                            connection.execute(statement)
                    if _provenance_schema:
                        connection.execute(_LEGACY_PROVENANCE)
                        connection.execute('INSERT INTO settlement_legacy_provenance SELECT * FROM settlement_records')
                        for statement in _LEGACY_PROVENANCE_TRIGGERS:
                            connection.execute(statement)
                    connection.execute('INSERT INTO settlement_intent_binding VALUES(1,?,?,?,?)',
                        (kernel_store_id, source_id, str(destination_path), journal_incarnation_id))
                    target._validate(connection)
                _settlement_single_file(temporary, deadline, intent=True, maintenance_owner=owner, expected_identity=identity)
                expected_size, expected_digest = _sync_and_fingerprint_stage(
                    temporary, identity, 'settlement staging identity differs before publication')
                if time.monotonic() >= deadline:
                    raise SettlementBusyError('settlement upgrade budget elapsed')
                _authorize_copy_preflight(verify_host, credential, claim, deadline)
                _check_copy_destination(destination_path)
                _verify_stage_fingerprint(
                    temporary, identity, expected_size, expected_digest,
                    'settlement staging identity changed before publication')
                public_state['publication_attempted'] = True
                os.link(temporary, destination_path)
                _verify_stage_fingerprint(
                    destination_path, identity, expected_size, expected_digest,
                    'settlement published identity differs; outcome requires reconciliation')
                if any(os.path.lexists(str(destination_path) + suffix) for suffix in ('-wal', '-shm', '-journal')):
                    raise SettlementBusyError('settlement destination sidecar appeared after publication; outcome requires reconciliation')
                if os.name == 'posix':
                    directory = os.open(destination_path.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                    try:
                        os.fsync(directory)
                    finally:
                        os.close(directory)
                _verify_stage_fingerprint(
                    temporary, identity, expected_size, expected_digest,
                    'settlement staging identity changed after publication; outcome requires reconciliation')
                os.unlink(temporary)
        return MappingProxyType({'path': str(destination_path), 'source_id': source_id,
                'kernel_path': reader.kernel_path, 'kernel_store_id': kernel_store_id,
                'journal_incarnation_id': journal_incarnation_id})

    @classmethod
    def upgrade_v2_copy(cls, source: str | Path, destination: str | Path, *, source_id: str,
                        kernel_path: str | Path, timeout_seconds: float = 5.0) -> SettlementJournal:
        """Copy an exact v2 journal to a new, validated v3 journal.

        The host must isolate source writers throughout copying and subsequent
        activation, preserve the source, and explicitly switch consumers to the
        destination. The copy does not retire or fence the source. The source's
        original Kernel path and source identity remain binding on the copy.
        Recovery reports oversized obligations as pending diagnostics; it does
        not decode them, infer their outcome, or remove them.
        """
        duration = _positive(timeout_seconds, "timeout_seconds")
        deadline = time.monotonic() + duration
        reader = cls.open_readonly(source, source_id=source_id, kernel_path=kernel_path,
                                   timeout_seconds=duration)
        target = cls.__new__(cls)
        target._bind(destination, source_id=source_id, kernel_path=kernel_path)
        if target.path == reader.path:
            raise SettlementBindingError("settlement upgrade requires a separate destination")
        with reader._connection(max(.001, deadline - time.monotonic())) as connection:
            if reader._validate(connection) != 2:
                raise SettlementBindingError("settlement upgrade requires schema v2")
        # Exclusive creation avoids overwriting an existing destination.
        destination_path = target.path
        if any(os.path.lexists(destination_path + suffix) for suffix in ('', '-wal', '-shm', '-journal')):
            raise FileExistsError('settlement destination or sidecar exists')
        staging = Path(tempfile.mkdtemp(prefix='.settlement-legacy-', dir=Path(destination_path).parent))
        target._bind(staging / 'journal.sqlite3', source_id=source_id, kernel_path=kernel_path)
        try:
            identity = _create_legacy_destination(target.path)
        except BaseException as error:
            error.settlement_staging_path = str(staging)
            raise
        with _legacy_staging_lifetime(staging, target.path, identity, destination_path) as public_state:
            owner_start = len(_UNKNOWN_INTENT_STORAGE_OWNERS)
            with _legacy_target_owner(target.path, identity, owner_start) as owner:
                lock_stat = os.lstat(_coordination_paths(target.path)[1])
                lock_identity = (lock_stat.st_dev, lock_stat.st_ino)
                target._maintenance_owner = owner
                target._legacy_identity = identity
                try:
                    src = _open_intent_connection(reader.path, 'ro', deadline)
                    try:
                        dst = _open_intent_connection(target.path, 'rw', deadline, maintenance_owner=owner, expected_identity=identity)
                        try:
                            def progress(_status, _remaining, _total):
                                if time.monotonic() >= deadline:
                                    raise SettlementBusyError('settlement upgrade budget elapsed')
                            src.backup(dst, pages=64, progress=progress, sleep=.01)
                        finally:
                            _close_intent_preserving_interrupt(dst)
                    finally:
                        _close_legacy_source(src)
                    with target._connection(max(.001, deadline - time.monotonic()), write=True, initialize=True) as connection:
                        if target._validate(connection) != 2:
                            raise SettlementBindingError('settlement copy is not schema v2')
                        connection.execute('ALTER TABLE settlement_meta RENAME TO settlement_meta_v2')
                        connection.execute(_SCHEMA[0].replace('CHECK(version=2)', 'CHECK(version=3)'))
                        connection.execute('INSERT INTO settlement_meta SELECT singleton,3,source_id,kernel_path FROM settlement_meta_v2')
                        connection.execute('DROP TABLE settlement_meta_v2')
                        connection.execute(_SCHEMA[-1])
                        connection.execute('INSERT INTO settlement_recovery_cursor VALUES(1,NULL)')
                        target._validate(connection)
                        if time.monotonic() >= deadline:
                            raise SettlementBusyError('settlement upgrade budget elapsed')
                    _settlement_single_file(Path(target.path), deadline, intent=True,
                                            maintenance_owner=owner, expected_identity=identity)
                    with open(target.path, 'r+b') as artifact:
                        os.fsync(artifact.fileno())
                    if time.monotonic() >= deadline:
                        raise SettlementBusyError('settlement upgrade budget elapsed')
                    if any(os.path.lexists(destination_path + suffix) for suffix in ('', '-wal', '-shm', '-journal')):
                        raise FileExistsError('settlement destination or sidecar exists')
                    # Hard-link creation is atomic and fails if the public name
                    # already exists; unsupported filesystems fail closed.
                    public_state['publication_attempted'] = True
                    os.link(target.path, destination_path)
                    if any(os.path.lexists(destination_path + suffix) for suffix in ('-wal', '-shm', '-journal')):
                        raise SettlementBusyError('settlement destination sidecar appeared after publication; outcome requires reconciliation')
                    if os.name == 'posix':
                        descriptor = os.open(Path(destination_path).parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                        try:
                            os.fsync(descriptor)
                        finally:
                            os.close(descriptor)
                    cleanup_probe = SettlementBusyError('settlement staging cleanup unknown')
                    _cleanup_legacy_copy(target.path, identity, owner_start, cleanup_probe, owner)
                    if hasattr(cleanup_probe, 'settlement_cleanup_error'):
                        raise cleanup_probe
                except BaseException as primary:
                    try:
                        primary.settlement_staging_path = str(staging)
                        primary.settlement_destination_path = destination_path
                        if any(path == target.path for path, _ in _UNKNOWN_INTENT_STORAGE_OWNERS[owner_start:]):
                            primary.settlement_cleanup_error = SettlementBusyError('settlement staging owner remains unconfirmed')
                    except Exception:
                        pass
                    raise
            try:
                _finish_legacy_staging(staging, target.path, lock_identity)
            except BaseException as error:
                try:
                    error.settlement_staging_path = str(staging)
                    error.settlement_destination_path = destination_path
                except Exception:
                    pass
                raise
            result = cls.__new__(cls)
            result._bind(destination_path, source_id=source_id, kernel_path=kernel_path)
            public_state['confirmed'] = True
            return result

    @classmethod
    def upgrade_v3_copy(cls, source: str | Path, destination: str | Path, *, source_id: str,
                        kernel_path: str | Path, timeout_seconds: float = 5.0) -> SettlementJournal:
        """Copy an isolated v3 journal into a new v4 journal; preserve source."""
        duration = _positive(timeout_seconds, "timeout_seconds")
        deadline = time.monotonic() + duration
        reader = cls.open_readonly(source, source_id=source_id, kernel_path=kernel_path, timeout_seconds=duration)
        target = cls.__new__(cls)
        target._bind(destination, source_id=source_id, kernel_path=kernel_path)
        if target.path == reader.path:
            raise SettlementBindingError("settlement upgrade requires a separate destination")
        with reader._connection(max(.001, deadline - time.monotonic())) as connection:
            if reader._validate(connection) != 3:
                raise SettlementBindingError("settlement upgrade requires schema v3")
        destination_path = target.path
        if any(os.path.lexists(destination_path + suffix) for suffix in ('', '-wal', '-shm', '-journal')):
            raise FileExistsError('settlement destination or sidecar exists')
        staging = Path(tempfile.mkdtemp(prefix='.settlement-legacy-', dir=Path(destination_path).parent))
        target._bind(staging / 'journal.sqlite3', source_id=source_id, kernel_path=kernel_path)
        try:
            identity = _create_legacy_destination(target.path)
        except BaseException as error:
            error.settlement_staging_path = str(staging)
            raise
        with _legacy_staging_lifetime(staging, target.path, identity, destination_path) as public_state:
            owner_start = len(_UNKNOWN_INTENT_STORAGE_OWNERS)
            with _legacy_target_owner(target.path, identity, owner_start) as owner:
                lock_stat = os.lstat(_coordination_paths(target.path)[1])
                lock_identity = (lock_stat.st_dev, lock_stat.st_ino)
                target._maintenance_owner = owner
                target._legacy_identity = identity
                try:
                    src = _open_intent_connection(reader.path, 'ro', deadline)
                    try:
                        dst = _open_intent_connection(target.path, 'rw', deadline, maintenance_owner=owner, expected_identity=identity)
                        try:
                            def progress(_status, _remaining, _total):
                                if time.monotonic() >= deadline:
                                    raise SettlementBusyError('settlement upgrade budget elapsed')
                            src.backup(dst, pages=64, progress=progress, sleep=.01)
                        finally:
                            _close_intent_preserving_interrupt(dst)
                    finally:
                        _close_legacy_source(src)
                    with target._connection(max(.001, deadline - time.monotonic()), write=True, initialize=True) as connection:
                        if target._validate(connection) != 3:
                            raise SettlementBindingError('settlement copy is not schema v3')
                        connection.execute('ALTER TABLE settlement_meta RENAME TO settlement_meta_v3')
                        connection.execute(_SCHEMA[0].replace('CHECK(version=2)', 'CHECK(version=4)'))
                        connection.execute('INSERT INTO settlement_meta SELECT singleton,4,source_id,kernel_path FROM settlement_meta_v3')
                        connection.execute('DROP TABLE settlement_meta_v3')
                        connection.execute(_LIFECYCLE_RECEIPTS)
                        target._validate(connection)
                        if time.monotonic() >= deadline:
                            raise SettlementBusyError('settlement upgrade budget elapsed')
                    _settlement_single_file(Path(target.path), deadline, intent=True,
                                            maintenance_owner=owner, expected_identity=identity)
                    with open(target.path, 'r+b') as artifact:
                        os.fsync(artifact.fileno())
                    if time.monotonic() >= deadline:
                        raise SettlementBusyError('settlement upgrade budget elapsed')
                    if any(os.path.lexists(destination_path + suffix) for suffix in ('', '-wal', '-shm', '-journal')):
                        raise FileExistsError('settlement destination or sidecar exists')
                    # Hard-link creation is atomic and fails if the public name
                    # already exists; unsupported filesystems fail closed.
                    public_state['publication_attempted'] = True
                    os.link(target.path, destination_path)
                    if any(os.path.lexists(destination_path + suffix) for suffix in ('-wal', '-shm', '-journal')):
                        raise SettlementBusyError('settlement destination sidecar appeared after publication; outcome requires reconciliation')
                    if os.name == 'posix':
                        descriptor = os.open(Path(destination_path).parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                        try:
                            os.fsync(descriptor)
                        finally:
                            os.close(descriptor)
                    cleanup_probe = SettlementBusyError('settlement staging cleanup unknown')
                    _cleanup_legacy_copy(target.path, identity, owner_start, cleanup_probe, owner)
                    if hasattr(cleanup_probe, 'settlement_cleanup_error'):
                        raise cleanup_probe
                except BaseException as primary:
                    try:
                        primary.settlement_staging_path = str(staging)
                        primary.settlement_destination_path = destination_path
                        if any(path == target.path for path, _ in _UNKNOWN_INTENT_STORAGE_OWNERS[owner_start:]):
                            primary.settlement_cleanup_error = SettlementBusyError('settlement staging owner remains unconfirmed')
                    except Exception:
                        pass
                    raise
            try:
                _finish_legacy_staging(staging, target.path, lock_identity)
            except BaseException as error:
                try:
                    error.settlement_staging_path = str(staging)
                    error.settlement_destination_path = destination_path
                except Exception:
                    pass
                raise
            result = cls.__new__(cls)
            result._bind(destination_path, source_id=source_id, kernel_path=kernel_path)
            public_state['confirmed'] = True
            return result

    @classmethod
    def upgrade_v4_delivery_copy(cls, source: str | Path, destination: str | Path, **kwargs) -> Mapping[str, str]:
        """Create a v7 copy from v4; it does not rebind existing Kernel registrations."""
        return cls.upgrade_v4_intent_copy(source, destination, _delivery_schema=True, **kwargs)

    @classmethod
    def upgrade_v4_provenance_copy(cls, source: str | Path, destination: str | Path, **kwargs) -> Mapping[str, str]:
        """Copy v4 to v8 with immutable provenance, under the same host exclusion."""
        return cls.upgrade_v4_intent_copy(source, destination, _provenance_schema=True, **kwargs)

    def _validate(self, connection: sqlite3.Connection) -> int:
        objects = connection.execute(
            "SELECT CASE WHEN typeof(name)='text' AND length(CAST(name AS BLOB))<=256 THEN name END,"
            "CASE WHEN typeof(type)='text' AND length(CAST(type AS BLOB))<=16 THEN type END,"
            "CASE WHEN typeof(sql)='text' AND length(CAST(sql AS BLOB))<=32768 THEN sql END "
            "FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' LIMIT 24").fetchall()
        actual = frozenset((row[0], row[1]) for row in objects)
        version = _VERSION_BY_OBJECTS.get(actual)
        if version is None:
            raise SettlementBindingError("unsupported settlement journal schema")
        schema_row = connection.execute("PRAGMA schema_version").fetchone()
        schema_version = None if schema_row is None else schema_row[0]
        schema_key = (tuple(sorted((row[0] or "", row[1] or "", row[2] or "") for row in objects)), schema_version)
        if self._validated_schema_key != schema_key:
            for table, expected_columns in _COLUMNS.items():
                if (table, "table") not in actual:
                    continue
                columns = [tuple(row) for row in connection.execute(
                    "SELECT CASE WHEN length(CAST(name AS BLOB))<=256 THEN name END,"
                    "CASE WHEN length(CAST(type AS BLOB))<=256 THEN type END,\"notnull\",pk "
                    "FROM pragma_table_info(?) LIMIT ?", (table, len(expected_columns) + 2))]
                if table == 'settlement_records' and version == 5:
                    expected_columns = expected_columns + [('split_kind', 'TEXT', 1, 0)]
                if columns != expected_columns:
                    raise SettlementBindingError("unsupported settlement journal columns")
            sql_by_obj = {(row[0], row[1]): row[2] for row in objects}
            if version >= 4 and sql_by_obj.get(("settlement_lifecycle_receipts", "table")) != _LIFECYCLE_RECEIPTS:
                raise SettlementBindingError("settlement lifecycle receipt schema differs")
            if version == 5 and sql_by_obj.get(("settlement_split_receipts", "table")) != _SPLIT_RECEIPTS:
                raise SettlementBindingError('settlement split receipt schema differs')
            if version in (6, 7, 8):
                if (sql_by_obj.get(("settlement_intent_binding", "table")) != _INTENT_BINDING
                        or sql_by_obj.get(("settlement_preentry_intents", "table")) != _INTENT_TABLE):
                    raise SettlementBindingError('settlement intent schema differs')
            if version in (7, 8):
                for name, typ, expected_sql in _DELIVERY_SQL_CHECKS:
                    if sql_by_obj.get((name, typ)) != expected_sql:
                        raise SettlementBindingError('settlement delivery proof schema differs')
            if version == 8:
                for name, typ, expected_sql in _PROVENANCE_SQL_CHECKS:
                    if sql_by_obj.get((name, typ)) != expected_sql:
                        raise SettlementBindingError('settlement legacy provenance schema differs')
            self._validated_schema_key = schema_key
        if version in (6, 7, 8):
            # SQLite affinity does not prevent corrupted scalar values from
            # being large blobs or text. Project bounded values before Python
            # decodes them, including metadata read on every intent access.
            rows = connection.execute(
                "SELECT CASE WHEN typeof(singleton)='integer' THEN singleton END,"
                "CASE WHEN typeof(version)='integer' THEN version END,"
                "CASE WHEN typeof(source_id)='text' AND length(CAST(source_id AS BLOB))<=4096 THEN source_id END,"
                "CASE WHEN typeof(kernel_path)='text' AND length(CAST(kernel_path AS BLOB))<=4096 THEN kernel_path END "
                "FROM settlement_meta LIMIT 2").fetchall()
        else:
            rows = connection.execute("SELECT singleton,version,source_id,kernel_path FROM settlement_meta").fetchall()
        if len(rows) != 1 or tuple(rows[0]) != (1, version, self.source_id, self.kernel_path):
            raise SettlementBindingError("settlement journal store/path binding differs")
        if version >= 3:
            if version in (6, 7, 8):
                rows = connection.execute(
                    "SELECT CASE WHEN typeof(singleton)='integer' THEN singleton END,"
                    "CASE WHEN typeof(last_rowid) IN ('integer','null') THEN last_rowid ELSE 'invalid' END "
                    "FROM settlement_recovery_cursor LIMIT 2").fetchall()
            else:
                rows = connection.execute("SELECT singleton,last_rowid FROM settlement_recovery_cursor").fetchall()
            if len(rows) != 1 or rows[0][0] != 1:
                raise SettlementBindingError("settlement recovery cursor differs")
            if rows[0][1] is not None and type(rows[0][1]) is not int:
                raise SettlementBindingError("settlement recovery cursor is invalid")
        return version

    @contextmanager
    def _connection(self, timeout_seconds: float, *, write: bool = False,
                    initialize: bool = False, deadline_at: float | None = None,
                    split: bool = False, _evidence=None, _write_profile: bool = False) -> Iterator[sqlite3.Connection]:
        if self._readonly and (write or initialize or _write_profile):
            raise SettlementBindingError("settlement inspector is read-only")
        deadline = min(time.monotonic() + _positive(timeout_seconds, "timeout_seconds"), deadline_at) if deadline_at is not None else time.monotonic() + _positive(timeout_seconds, "timeout_seconds")
        use_intent = self._intent_connection
        if (
            use_intent
            and self._readonly
            and not write
            and not initialize
            and not _write_profile
            and not split
            and not self._split_enabled
            and not self._delivery_enabled
            and self._intent_binding is None
            and not _has_coordination_storage(self.path)
        ):
            use_intent = False
        # Never os.open()+os.close() self.path here: on POSIX, closing any fd
        # to the same inode releases all fcntl SQLite locks held in this process.
        try_rw_for_read = not write and not initialize and not self._readonly
        if try_rw_for_read and os.path.exists(self.path) and not os.access(self.path, os.W_OK):
            try_rw_for_read = False
        mode = "rwc" if initialize else ("rw" if (write or try_rw_for_read) else "ro")
        gate = (
            inprocess_write_gate(
                self.path,
                deadline=deadline,
                expired_factory=lambda: SettlementBusyError("settlement journal operation budget elapsed"),
            )
            if write
            else nullcontext()
        )
        with gate:
            def _open_mode(target_mode: str) -> sqlite3.Connection:
                if use_intent:
                    return _open_intent_connection(
                        self.path,
                        target_mode,
                        deadline,
                        maintenance_owner=self._maintenance_owner,
                        expected_identity=self._legacy_identity,
                        evidence=_evidence,
                    )
                return sqlite3.connect(
                    Path(self.path).as_uri() + "?mode=" + target_mode,
                    uri=True,
                    timeout=0,
                    isolation_level=None,
                )

            def _is_readonly_fallback_error(exc: BaseException) -> bool:
                if isinstance(exc, PermissionError):
                    return True
                if not isinstance(exc, sqlite3.OperationalError):
                    return False
                code = getattr(exc, "sqlite_errorcode", None)
                msg = str(exc).lower()
                return (
                    code in (8, 1032, 14)
                    or "readonly" in msg
                    or "read-only" in msg
                    or "permission" in msg
                    or "unable to open" in msg
                )

            if try_rw_for_read and mode == "rw" and not use_intent:
                try:
                    connection = _open_mode("rw")
                except (sqlite3.OperationalError, PermissionError) as exc:
                    if not _is_readonly_fallback_error(exc):
                        raise
                    mode = "ro"
                    connection = _open_mode("ro")
            else:
                connection = _open_mode(mode)

            def admit(operation, *, commit=False):
                try:
                    return retry_sqlite_admission(operation, deadline=deadline,
                        expired=SettlementBusyError("settlement journal operation budget elapsed"),
                        transaction_retained=(lambda: connection.in_transaction) if commit else None)
                except sqlite3.OperationalError as exc:
                    if not commit and time.monotonic() >= deadline and "interrupted" in str(exc).lower():
                        raise SettlementBusyError("settlement journal operation budget elapsed") from exc
                    raise
            try:
                connection.row_factory = sqlite3.Row
                admit(lambda: connection.execute("PRAGMA trusted_schema=OFF"))
                if write or _write_profile:
                    mode = admit(lambda: connection.execute("PRAGMA journal_mode").fetchone()[0])
                    if mode not in {"delete", "wal", "truncate", "persist"}:
                        raise SettlementBindingError("settlement journal requires persistent SQLite journaling")
                    cold_schema_init = (
                        initialize
                        and admit(
                            lambda: connection.execute(
                                "SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1"
                            ).fetchone()
                        ) is None
                    )
                    if cold_schema_init:
                        admit(lambda: connection.execute("PRAGMA synchronous=OFF"))
                    else:
                        admit(lambda: connection.execute("PRAGMA synchronous=FULL"))
                        if admit(lambda: connection.execute("PRAGMA synchronous").fetchone()[0]) != 2:
                            raise SettlementBindingError("SQLite refused full settlement durability")
                else:
                    admit(lambda: connection.execute("PRAGMA query_only=ON"))
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                admit(lambda: connection.execute("BEGIN IMMEDIATE" if write else "BEGIN"))
                if not initialize:
                    version = admit(lambda: self._validate(connection))
                    if version in (6, 7, 8):
                        if version in (7, 8) and not self._delivery_enabled:
                            raise SettlementBindingError('settlement journal v7 requires delivery-aware activation')
                        lengths = connection.execute('SELECT length(CAST(kernel_store_id AS BLOB)),length(CAST(runtime_source_id AS BLOB)),length(CAST(journal_path AS BLOB)),length(CAST(journal_incarnation_id AS BLOB)) FROM settlement_intent_binding WHERE singleton=1').fetchall()
                        if (len(lengths) != 1 or any(type(value) is not int or value < 1 or value > _MAX_RECOVERY_ID_BYTES for value in lengths[0])):
                            raise SettlementBindingError('settlement intent binding exceeds its limit')
                        binding = connection.execute('SELECT kernel_store_id,runtime_source_id,journal_path,journal_incarnation_id FROM settlement_intent_binding WHERE singleton=1').fetchall()
                        if self._intent_binding is None or len(binding) != 1 or tuple(binding[0]) != self._intent_binding:
                            raise SettlementBindingError('settlement intent binding differs')
                    if version == 5 and not (split and self._split_enabled):
                        raise SettlementBindingError('settlement journal v5 requires split-aware support')
                    if split and (version != 5 or not self._split_enabled):
                        raise SettlementBindingError('split receipts require an explicitly opened v5 journal')
                if time.monotonic() >= deadline:
                    raise SettlementBusyError("settlement journal operation budget elapsed")
                yield connection
                if time.monotonic() >= deadline:
                    raise SettlementBusyError("settlement journal operation budget elapsed")
                connection.set_progress_handler(None, 0)
                if write:
                    def commit():
                        # Admission can expire without calling SQLite at all. Mark
                        # uncertainty only once a native commit is actually attempted;
                        # failed/interrupted attempts retain it until proven success.
                        if _evidence is not None:
                            _evidence.commit_uncertain = True
                        try:
                            return connection.commit()
                        except sqlite3.OperationalError as exc:
                            if is_sqlite_contention(exc) and connection.in_transaction:
                                if _evidence is not None:
                                    _evidence.commit_uncertain = False
                            raise
                    try:
                        admit(commit, commit=True)
                    except BaseException:
                        if _evidence is not None and not _evidence.commit_uncertain and connection.in_transaction:
                            try:
                                connection.rollback()
                            except BaseException:
                                _evidence.commit_uncertain = True
                                raise
                        raise
                elif connection.in_transaction:
                    connection.rollback()
                if _evidence is not None:
                    _evidence.commit_uncertain = False
                if write:
                    self._write_seq += 1
            except sqlite3.OperationalError as exc:
                code = getattr(exc, "sqlite_errorcode", None)
                busy = (isinstance(code, int) and code & 255 in {5, 6, 9}) or (
                    code is None and any(token in str(exc).lower() for token in ("locked", "busy", "interrupted")))
                if busy:
                    raise SettlementBusyError(str(exc)) from exc
                raise
            finally:
                try:
                    connection.set_progress_handler(None, 0)
                except Exception:
                    pass
                # Closing rolls back an uncommitted write even after a failed COMMIT.
                if use_intent:
                    _close_intent_preserving_interrupt(connection)
                else:
                    connection.close()
                if _evidence is not None:
                    _evidence.clean = True

    @staticmethod
    def _bounded_intent_id(value: str, name: str) -> str:
        _identifier(value, name)
        if len(value) > _MAX_RECOVERY_ID_BYTES or len(value.encode('utf-8')) > _MAX_RECOVERY_ID_BYTES:
            raise ValueError(name + ' exceeds the intent identity limit')
        return value

    def record_preentry_intent(self, intent_id: str, lease: ExecutionLease, *,
                               timeout_seconds: float = _DEFAULT_TIMEOUT,
                               _deadline_at: float | None = None, _evidence=None) -> dict[str, Any]:
        """Durably retain an immutable intent, without granting execution authority."""
        deadline = time.monotonic() + _positive(timeout_seconds, "timeout_seconds")
        if _deadline_at is not None:
            deadline = min(deadline, _deadline_at)
        intent_id = self._bounded_intent_id(intent_id, 'intent_id')
        if type(lease) is not ExecutionLease:
            raise TypeError('lease must be an ExecutionLease')
        if self._intent_binding is None:
            raise SettlementBindingError('pre-entry intents require an explicitly opened v6 journal')
        key = _key(lease)
        for item in (key[0], lease.lease_id, lease.owner):
            self._bounded_intent_id(item, 'lease identity')
        lease_json = _json(lease.to_dict())
        if len(lease_json.encode('utf-8')) > _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('intent lease exceeds the byte limit')
        expected = (intent_id, *key, lease_json, *self._intent_binding)
        if sum(len(str(item).encode('utf-8')) for item in expected) > _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('intent exceeds the recovery byte limit')
        with self._connection(timeout_seconds, write=True, deadline_at=deadline, _evidence=_evidence) as connection:
            found = connection.execute('SELECT CASE WHEN intent_id=? THEN 1 ELSE 0 END FROM settlement_preentry_intents WHERE intent_id=? OR (execution_id=? AND attempt=? AND fence=?)',
                (intent_id, intent_id, *key)).fetchall()
            if not found:
                connection.execute('INSERT INTO settlement_preentry_intents VALUES(?,?,?,?,?,?,?,?,?,?)', (*expected, time.time()))
            elif len(found) != 1 or found[0][0] != 1:
                raise SettlementConflictError('pre-entry intent identity differs')
            row = self._read_preentry_intent(connection, intent_id, _MAX_RECOVERY_RECORD_BYTES)
            if row is None or row['oversized']:
                raise SettlementConflictError('pre-entry intent contents unavailable')
            actual = (row['intent_id'], row['execution_id'], row['attempt'], row['fence'],
                      _json(row['lease']), row['kernel_store_id'], row['runtime_source_id'],
                      row['journal_path'], row['journal_incarnation_id'])
            if actual != expected:
                raise SettlementConflictError('pre-entry intent contents differ')
            return row

    def _inspect_legacy_provenance(self, identity, *, timeout_seconds: float,
                                   _deadline_at: float, _evidence, max_bytes: int):
        """Inspect copied evidence; this is not authority to complete a claim."""
        key = _key(identity)
        self._bounded_intent_id(key[0], 'execution_id')
        if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('invalid provenance byte limit')
        with self._connection(timeout_seconds, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            if self._validate(connection) != 8:
                raise SettlementBindingError('legacy provenance requires a v8 activation')
            return self._read_legacy_provenance(connection, key, _deadline_at, max_bytes)

    def _read_legacy_provenance(self, connection, key, deadline_at, max_bytes):
        total = connection.execute("SELECT length(CAST(execution_id AS BLOB))+length(CAST(lease_json AS BLOB))+"
            "length(CAST(payload_kind AS BLOB))+length(CAST(payload_json AS BLOB))+"
            "length(CAST(state AS BLOB))+length(CAST(evidence_json AS BLOB)) "
            "FROM settlement_legacy_provenance WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
        if total is None:
            return None
        if type(total[0]) is not int or total[0] > max_bytes:
            raise SettlementBindingError('legacy provenance exceeds its bound or is malformed')
        original = connection.execute('SELECT * FROM settlement_legacy_provenance WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
        current = connection.execute("SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=? "
            "AND length(CAST(execution_id AS BLOB))+length(CAST(lease_json AS BLOB))+length(CAST(payload_kind AS BLOB))+"
            "length(CAST(payload_json AS BLOB))+length(CAST(state AS BLOB))+length(CAST(evidence_json AS BLOB))<=?", (*key, max_bytes)).fetchone()
        if current is None or tuple(original[k] for k in ('lease_json', 'payload_kind', 'payload_json')) != tuple(current[k] for k in ('lease_json', 'payload_kind', 'payload_json')):
            raise SettlementConflictError('copied legacy obligation differs or is unavailable')
        try:
            parsed = _record(original, strict=True)
            current_parsed = _record(current, strict=True)
            lease = ExecutionLease.from_dict(parsed['lease'])
            if _key(lease) != key or type(parsed['evidence']) is not dict or type(current_parsed['evidence']) is not dict:
                raise ValueError('legacy identity or evidence differs')
            for raw, decoded in ((original, parsed), (current, current_parsed)):
                if (raw['state'] not in _STATES or type(raw['revision']) is not int or raw['revision'] < 1
                        or any(type(raw[field]) not in (int, float) or not math.isfinite(raw[field])
                               for field in ('created_at', 'updated_at'))
                        or _json(decoded['lease']) != raw['lease_json']
                        or _json(decoded['evidence']) != raw['evidence_json']):
                    raise ValueError('legacy receipt metadata is invalid')
            if original['payload_kind'] == 'result':
                result = ExecutionResultV2.from_dict(parsed['result'])
                if ((result.execution_id, result.attempt, result.fence) != key
                        or _json(result.to_dict()) != original['payload_json']):
                    raise ValueError('legacy result identity differs')
            elif (original['payload_kind'] != 'deferred' or type(parsed['deferred']) is not dict
                    or set(parsed['deferred']) != {'kind', 'outcome'}
                    or type(parsed['deferred']['kind']) is not str or not parsed['deferred']['kind'].strip()
                    or _json(parsed['deferred']) != original['payload_json']):
                raise ValueError('legacy payload kind differs')
        except (TypeError, ValueError, KeyError, RecursionError) as error:
            raise SettlementBindingError('legacy provenance is malformed') from error
        if time.monotonic() >= deadline_at:
            raise SettlementBusyError('legacy provenance inspection budget elapsed')
        return {'original': parsed, 'current': current_parsed}

    def _next_copied_legacy(self, *, after_rowid, max_bytes, timeout_seconds, _deadline_at, _evidence):
        if after_rowid is not None and (type(after_rowid) is not int or not -(1 << 63) <= after_rowid < (1 << 63)):
            raise ValueError('invalid copied legacy cursor')
        if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('invalid provenance byte limit')
        with self._connection(timeout_seconds, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            if self._validate(connection) != 8:
                raise SettlementBindingError('legacy provenance requires a v8 activation')
            query = ("SELECT p.rowid AS cursor, CASE WHEN typeof(p.execution_id)='text' AND "
                     "length(CAST(p.execution_id AS BLOB))<=4096 THEN p.execution_id END AS execution_id, "
                     "p.attempt, p.fence FROM settlement_legacy_provenance p WHERE 1=1 ")
            row = None
            if after_rowid is not None:
                row = connection.execute(query + 'AND p.rowid>? ORDER BY p.rowid LIMIT 1', (after_rowid,)).fetchone()
            if row is None:
                row = connection.execute(query + 'ORDER BY p.rowid LIMIT 1').fetchone()
            if row is None:
                return None
            cursor = row['cursor']
            try:
                key = (row['execution_id'], row['attempt'], row['fence'])
                self._bounded_intent_id(key[0], 'execution_id')
                if any(type(value) is not int or value < 1 for value in key[1:]):
                    raise ValueError('invalid copied legacy identity')
                value = self._read_legacy_provenance(connection, key, _deadline_at, max_bytes)
                if value is None:
                    raise SettlementConflictError('copied legacy obligation unavailable')
                result = {'cursor': cursor, **value}
                if (value['original']['state'] not in ('pending', 'error') or
                        value['current']['state'] not in ('pending', 'error')):
                    result['handoff'] = 'independent_verification_required'
                return result
            except (SettlementBindingError, SettlementConflictError, ValueError, TypeError):
                # Advance past corrupt or oversized candidates without exposing
                # their contents as recovery authority.
                return {'cursor': cursor, 'error': 'invalid_or_oversized'}

    def _settle_copied_legacy(self, original, state, evidence, *, expected_revision,
                              timeout_seconds, _deadline_at, _evidence):
        if type(original) is not dict or type(evidence) is not dict:
            raise TypeError('copied legacy original and evidence must be objects')
        if state not in _STATES or type(expected_revision) is not int or expected_revision < 1:
            raise ValueError('invalid settlement state or revision')
        original_json = _activated_json(original, _deadline_at)
        evidence_json = _activated_json(evidence, _deadline_at)
        key = _key(original['identity'])
        self._bounded_intent_id(key[0], 'execution_id')
        with self._connection(timeout_seconds, write=True, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            if self._validate(connection) != 8:
                raise SettlementBindingError('legacy provenance requires a v8 activation')
            value = self._read_legacy_provenance(connection, key, _deadline_at, _MAX_RECOVERY_RECORD_BYTES)
            if value is None or _activated_json(value['original'], _deadline_at) != original_json:
                raise SettlementConflictError('copied legacy original differs')
            if value['original']['state'] not in ('pending', 'error'):
                raise SettlementConflictError('copied legacy obligation was already settled')
            current = value['current']
            if current['revision'] != expected_revision:
                raise SettlementConflictError('settlement revision differs')
            if current['state'] == state and _activated_json(current['evidence'], _deadline_at) == evidence_json:
                return current
            if current['state'] in _TERMINAL:
                raise SettlementConflictError('settlement state is terminal')
            changed = connection.execute('UPDATE settlement_records SET state=?,evidence_json=?,revision=revision+1,updated_at=? '
                'WHERE execution_id=? AND attempt=? AND fence=? AND revision=?',
                (state, evidence_json, time.time(), *key, expected_revision))
            if changed.rowcount != 1:
                raise SettlementConflictError('settlement revision CAS failed')
            return _record(connection.execute('SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone(), strict=True)

    @staticmethod
    def _read_preentry_intent(connection: sqlite3.Connection, intent_id: str, max_bytes: int) -> dict[str, Any] | None:
        row = connection.execute("SELECT "
            "length(CAST(intent_id AS BLOB))+length(CAST(execution_id AS BLOB))+"
            "length(CAST(attempt AS BLOB))+length(CAST(fence AS BLOB))+"
            "length(CAST(lease_json AS BLOB))+length(CAST(kernel_store_id AS BLOB))+"
            "length(CAST(runtime_source_id AS BLOB))+length(CAST(journal_path AS BLOB))+"
            "length(CAST(journal_incarnation_id AS BLOB))+length(CAST(created_at AS BLOB)) AS bytes, "
            "typeof(intent_id) AS intent_type, typeof(execution_id) AS execution_type, "
            "typeof(attempt) AS attempt_type, typeof(fence) AS fence_type, "
            "typeof(lease_json) AS lease_type, typeof(kernel_store_id) AS kernel_type, "
            "typeof(runtime_source_id) AS source_type, typeof(journal_path) AS path_type, "
            "typeof(journal_incarnation_id) AS incarnation_type, typeof(created_at) AS created_type "
            "FROM settlement_preentry_intents WHERE intent_id=?", (intent_id,)).fetchone()
        if row is None:
            return None
        if type(row['bytes']) is not int or row['bytes'] < 0:
            raise SettlementConflictError('pre-entry intent size is invalid')
        if row['bytes'] > max_bytes:
            return {'intent_id': intent_id, 'oversized': True, 'required_bytes': row['bytes']}
        if (any(row[name] != 'text' for name in ('intent_type', 'execution_type', 'lease_type',
                'kernel_type', 'source_type', 'path_type', 'incarnation_type')) or
                row['attempt_type'] != 'integer' or row['fence_type'] != 'integer' or
                row['created_type'] not in ('integer', 'real')):
            raise SettlementConflictError('pre-entry intent scalar types differ')
        row = connection.execute('SELECT * FROM settlement_preentry_intents WHERE intent_id=?', (intent_id,)).fetchone()
        result = dict(row)
        if (type(result['attempt']) is not int or result['attempt'] <= 0 or
                type(result['fence']) is not int or result['fence'] <= 0 or
                type(result['created_at']) not in (int, float) or
                not math.isfinite(result['created_at']) or result['created_at'] < 0):
            raise SettlementConflictError('pre-entry intent scalar values differ')
        result['lease'] = _load_json(result.pop('lease_json'), 'intent lease')
        result['oversized'] = False
        return result

    def inspect_preentry_intent(self, intent_id: str, *, timeout_seconds: float = _DEFAULT_TIMEOUT,
                                max_bytes: int = _MAX_RECOVERY_RECORD_BYTES,
                                _deadline_at: float | None = None, _evidence=None) -> dict[str, Any] | None:
        """Read a bounded exact intent; absence is not proof of no handler entry."""
        deadline = time.monotonic() + _positive(timeout_seconds, "timeout_seconds")
        if _deadline_at is not None:
            deadline = min(deadline, _deadline_at)
        intent_id = self._bounded_intent_id(intent_id, 'intent_id')
        if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('invalid intent byte limit')
        if self._intent_binding is None:
            raise SettlementBindingError('pre-entry intents require an explicitly opened v6 journal')
        with self._connection(timeout_seconds, deadline_at=deadline, _evidence=_evidence) as connection:
            result = self._read_preentry_intent(connection, intent_id, max_bytes)
            if result is not None and not result['oversized']:
                lease = ExecutionLease.from_dict(result['lease'])
                if ((result['execution_id'], result['attempt'], result['fence']) != _key(lease)
                        or (result['kernel_store_id'], result['runtime_source_id'], result['journal_path'],
                            result['journal_incarnation_id']) != self._intent_binding):
                    raise SettlementConflictError('pre-entry intent binding differs')
            return result

    def _committed_delivery_proof(self, kernel, intent_id: str, *, write: bool,
                                  timeout_seconds: float, _deadline_at: float, _evidence,
                                  _authority: dict[str, Any] | None = None):
        """Re-read committed SDK Kernel authority; never accept authority data from a caller."""
        from ._sqlite_execution import SQLiteKernel
        if type(kernel) is not SQLiteKernel or kernel._completion_clock_connection_path is None:
            raise SettlementBindingError('delivery requires a persistent SDK SQLiteKernel')
        if getattr(kernel, '_delivery_connection_pid', None) != os.getpid():
            raise SettlementBindingError('delivery Kernel connection belongs to another process')
        if getattr(kernel, '_delivery_connection_owner', None) is not kernel._connection:
            raise SettlementBindingError('delivery Kernel connection identity differs')
        if str(kernel._completion_clock_connection_path) != self.kernel_path:
            raise SettlementBindingError('delivery Kernel path differs')
        intent_id = self._bounded_intent_id(intent_id, 'intent_id')
        remaining = _deadline_at - time.monotonic()
        if remaining <= 0:
            raise SettlementBusyError('settlement journal operation budget elapsed')
        authority = (
            SQLiteKernel._get_completion_delivery_authority(kernel, intent_id, timeout_seconds=remaining)
            if _authority is None else _authority
        )
        if authority is None:
            raise SettlementBindingError('committed Kernel delivery authority is unavailable')
        registration = authority['registration']
        if (registration['kernel_store_id'], registration['runtime_source_id'], registration['journal_path'],
                registration['journal_incarnation_id']) != self._intent_binding:
            raise SettlementBindingError('committed Kernel journal binding differs')
        authority_json = _json(authority)
        if len(authority_json.encode('utf-8')) > _MAX_RECOVERY_RECORD_BYTES:
            raise SettlementBindingError('delivery authority exceeds the receipt bound')
        lease = ExecutionLease.from_dict(authority['return']['lease'])
        decision = ExecutionResultV2.from_dict(authority['decision'])
        key = _key(lease)
        lease_json = _json(lease.to_dict())
        payload_json = _json(decision.to_dict())
        with self._connection(timeout_seconds, write=write, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            intent = self._read_preentry_intent(connection, intent_id, _MAX_RECOVERY_RECORD_BYTES)
            if intent is None or intent['oversized']:
                raise SettlementConflictError('journal intent is absent or oversized')
            actual = (intent['intent_id'], intent['execution_id'], intent['attempt'], intent['fence'],
                _json(intent['lease']), intent['kernel_store_id'], intent['runtime_source_id'],
                intent['journal_path'], intent['journal_incarnation_id'])
            expected = tuple(registration[name] for name in ('intent_id', 'execution_id', 'attempt', 'fence',
                'lease_json', 'kernel_store_id', 'runtime_source_id', 'journal_path', 'journal_incarnation_id'))
            if actual != expected:
                raise SettlementConflictError('journal intent differs from committed registration')
            proof = connection.execute("SELECT CASE WHEN typeof(intent_id)='text' AND length(CAST(intent_id AS BLOB))<=4096 THEN intent_id END,"
                "CASE WHEN typeof(execution_id)='text' AND length(CAST(execution_id AS BLOB))<=4096 THEN execution_id END,"
                "CASE WHEN typeof(attempt)='integer' AND attempt>0 THEN attempt END,"
                "CASE WHEN typeof(fence)='integer' AND fence>0 THEN fence END,CASE WHEN typeof(authority_json)='text' AND length(CAST(authority_json AS BLOB))<=262144 THEN authority_json END "
                "FROM settlement_delivery_proofs WHERE intent_id=? OR (execution_id=? AND attempt=? AND fence=?) LIMIT 2", (intent_id, *key)).fetchall()
            if proof and (len(proof) != 1 or tuple(proof[0]) != (intent_id, *key, authority_json)):
                raise SettlementConflictError('immutable delivery proof differs')
            receipt = connection.execute("SELECT CASE WHEN typeof(lease_json)='text' AND length(CAST(lease_json AS BLOB))<=262144 THEN lease_json END,"
                "CASE WHEN typeof(payload_kind)='text' AND length(CAST(payload_kind AS BLOB))<=16 THEN payload_kind END,CASE WHEN typeof(payload_json)='text' AND length(CAST(payload_json AS BLOB))<=262144 THEN payload_json END,"
                "CASE WHEN typeof(state)='text' AND length(CAST(state AS BLOB))<=32 THEN state END,CASE WHEN typeof(evidence_json)='text' AND length(CAST(evidence_json AS BLOB))<=262144 THEN evidence_json END "
                "FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            expected_receipt = (lease_json, 'result', payload_json)
            if receipt is None:
                if proof:
                    raise SettlementConflictError('immutable delivery proof has no compatible receipt')
                if not write:
                    return None
                now = time.time()
                connection.execute("INSERT INTO settlement_records VALUES(?,?,?,?,?,?,'pending','{}',1,?,?)",
                    (*key, lease_json, 'result', payload_json, now, now))
            else:
                # Mutable settlement evidence is diagnostic, never completion
                # authority. Accept only bounded, canonical strict objects, and
                # independently require the exact lease, result and proof.
                try:
                    evidence = _load_json(receipt[4], 'settlement evidence')
                    valid_evidence = type(evidence) is dict and _json(evidence) == receipt[4]
                except (TypeError, ValueError, RecursionError):
                    valid_evidence = False
                if (tuple(receipt[:3]) != expected_receipt or receipt[3] not in ('pending', 'recorded')
                        or not valid_evidence):
                    raise SettlementConflictError('compatible settlement receipt differs')
            if not proof:
                if not write:
                    return None
                connection.execute('INSERT INTO settlement_delivery_proofs VALUES(?,?,?,?,?)', (intent_id, *key, authority_json))
            return json.loads(authority_json)

    def _batch_scan_borrowed(self, kernel, registrations: Sequence[Mapping[str, Any]], *,
                             timeout_seconds: float, _deadline_at: float, _evidence) -> list[dict[str, Any]]:
        """Verify pre-entry intents and already-committed delivery proofs in one read snapshot."""
        from ._sqlite_execution import SQLiteKernel
        if type(kernel) is not SQLiteKernel or kernel._completion_clock_connection_path is None:
            raise SettlementBindingError('delivery requires a persistent SDK SQLiteKernel')
        if getattr(kernel, '_delivery_connection_pid', None) != os.getpid():
            raise SettlementBindingError('delivery Kernel connection belongs to another process')
        if getattr(kernel, '_delivery_connection_owner', None) is not kernel._connection:
            raise SettlementBindingError('delivery Kernel connection identity differs')
        if str(kernel._completion_clock_connection_path) != self.kernel_path:
            raise SettlementBindingError('delivery Kernel path differs')
        names = ('intent_id', 'execution_id', 'attempt', 'fence', 'lease_json', 'kernel_store_id',
                 'runtime_source_id', 'journal_path', 'journal_incarnation_id')
        outcomes: list[dict[str, Any]] = []
        with self._connection(timeout_seconds, write=False, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            if not self._delivery_enabled:
                raise SettlementBindingError('delivery proofs require a v7 activation')
            prepared = []
            lookup_ids = []
            for index, registration in enumerate(registrations):
                remaining = _deadline_at - time.monotonic()
                if remaining <= 0:
                    if index == 0:
                        raise SettlementBusyError('settlement journal operation budget elapsed')
                    break
                intent_id = self._bounded_intent_id(registration['intent_id'], 'intent_id')
                try:
                    intent = self._read_preentry_intent(connection, intent_id, _MAX_RECOVERY_RECORD_BYTES)
                except Exception:
                    prepared.append(('outcome', {'status': 'individual', 'authority': None}))
                    continue
                if intent is None or intent.get('oversized'):
                    prepared.append(('outcome', {'status': 'intent_unavailable'}))
                    continue
                actual = (intent['intent_id'], intent['execution_id'], intent['attempt'], intent['fence'],
                          _json(intent['lease']), intent['kernel_store_id'], intent['runtime_source_id'],
                          intent['journal_path'], intent['journal_incarnation_id'])
                if actual != tuple(registration[name] for name in names):
                    prepared.append(('outcome', {'status': 'intent_differs'}))
                    continue
                prepared.append(('lookup', intent_id))
                lookup_ids.append(intent_id)
            authorities: dict[str, Any] = {}
            if lookup_ids:
                remaining = _deadline_at - time.monotonic()
                if remaining <= 0:
                    if not prepared or prepared[0][0] == 'lookup':
                        raise SettlementBusyError('settlement journal operation budget elapsed')
                else:
                    try:
                        authorities = SQLiteKernel._get_completion_delivery_authorities(
                            kernel, lookup_ids, timeout_seconds=remaining)
                    except Exception as error:
                        authorities = {intent_id: error for intent_id in lookup_ids}
            for kind, value in prepared:
                if kind == 'outcome':
                    outcomes.append(value)
                    continue
                intent_id = value
                if intent_id not in authorities:
                    break
                authority = authorities[intent_id]
                if isinstance(authority, Exception):
                    outcomes.append({'status': 'individual', 'authority': None})
                    continue
                if authority is None:
                    outcomes.append({'status': 'pending'})
                    continue
                try:
                    reg = authority['registration']
                    if (reg['kernel_store_id'], reg['runtime_source_id'], reg['journal_path'],
                            reg['journal_incarnation_id']) != self._intent_binding:
                        outcomes.append({'status': 'individual', 'authority': authority})
                        continue
                    authority_json = _json(authority)
                    if len(authority_json.encode('utf-8')) > _MAX_RECOVERY_RECORD_BYTES:
                        outcomes.append({'status': 'individual', 'authority': authority})
                        continue
                    lease = ExecutionLease.from_dict(authority['return']['lease'])
                    decision = ExecutionResultV2.from_dict(authority['decision'])
                    key = _key(lease)
                    lease_json = _json(lease.to_dict())
                    payload_json = _json(decision.to_dict())
                    proof = connection.execute(
                        "SELECT CASE WHEN typeof(intent_id)='text' AND length(CAST(intent_id AS BLOB))<=4096 THEN intent_id END,"
                        "CASE WHEN typeof(execution_id)='text' AND length(CAST(execution_id AS BLOB))<=4096 THEN execution_id END,"
                        "CASE WHEN typeof(attempt)='integer' AND attempt>0 THEN attempt END,"
                        "CASE WHEN typeof(fence)='integer' AND fence>0 THEN fence END,"
                        "CASE WHEN typeof(authority_json)='text' AND length(CAST(authority_json AS BLOB))<=262144 THEN authority_json END "
                        "FROM settlement_delivery_proofs WHERE intent_id=? OR (execution_id=? AND attempt=? AND fence=?) LIMIT 2",
                        (intent_id, *key)).fetchall()
                    if not proof or len(proof) != 1 or tuple(proof[0]) != (intent_id, *key, authority_json):
                        outcomes.append({'status': 'individual', 'authority': authority})
                        continue
                    receipt = connection.execute(
                        "SELECT CASE WHEN typeof(lease_json)='text' AND length(CAST(lease_json AS BLOB))<=262144 THEN lease_json END,"
                        "CASE WHEN typeof(payload_kind)='text' AND length(CAST(payload_kind AS BLOB))<=16 THEN payload_kind END,"
                        "CASE WHEN typeof(payload_json)='text' AND length(CAST(payload_json AS BLOB))<=262144 THEN payload_json END,"
                        "CASE WHEN typeof(state)='text' AND length(CAST(state AS BLOB))<=32 THEN state END,"
                        "CASE WHEN typeof(evidence_json)='text' AND length(CAST(evidence_json AS BLOB))<=262144 THEN evidence_json END "
                        "FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
                    if receipt is None:
                        outcomes.append({'status': 'individual', 'authority': authority})
                        continue
                    evidence = _load_json(receipt[4], 'settlement evidence')
                    valid_evidence = type(evidence) is dict and _json(evidence) == receipt[4]
                    if (tuple(receipt[:3]) != (lease_json, 'result', payload_json)
                            or receipt[3] not in ('pending', 'recorded')
                            or not valid_evidence):
                        outcomes.append({'status': 'individual', 'authority': authority})
                        continue
                    outcomes.append({'status': 'reconciled'})
                except Exception:
                    outcomes.append({'status': 'individual', 'authority': authority})
        return outcomes

    def record_split(self, lease: ExecutionLease, fact: ExecutionResultV2,
                     decision: ExecutionResultV2, budget: BudgetEnvelope, *,
                     timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Atomically retain a handler fact and a distinct timeout decision.

        A returned receipt confirms exact durable replay. This API records
        facts; it does not authorize Kernel completion. v5 is deliberately
        unavailable to the current runtime until split-aware recovery exists.
        """
        _validate_split(lease, fact, decision, budget)
        key = _key(lease)
        lease_json, fact_json = _json(lease.to_dict()), _json(fact.to_dict())
        decision_json, budget_json = _json(decision.to_dict()), _json(budget.to_dict())
        if len(key[0].encode('utf-8')) + 2 + sum(len(value.encode('utf-8')) for value in (lease_json, fact_json, decision_json, budget_json)) > _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('split receipt exceeds recovery record byte limit')
        with self._connection(timeout_seconds, write=True, split=True) as connection:
            if self._validate(connection) != 5:
                raise SettlementBindingError('split receipts require a v5 journal')
            existing = _read_split(connection, key, _MAX_RECOVERY_RECORD_BYTES)
            parent = connection.execute('SELECT 1 FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
            if existing is None and parent is None:
                now = time.time()
                connection.execute("INSERT INTO settlement_records(execution_id,attempt,fence,lease_json,payload_kind,payload_json,state,evidence_json,revision,created_at,updated_at,split_kind) "
                    "VALUES(?,?,?,?,?,?,'pending',?,1,?,?,'split_v1')",
                    (*key, lease_json, 'result', fact_json, '{}', now, now))
                connection.execute('INSERT INTO settlement_split_receipts VALUES(?,?,?,?,?)',
                                   (*key, decision_json, budget_json))
                existing = _read_split(connection, key, _MAX_RECOVERY_RECORD_BYTES)
            if existing is None:
                raise SettlementConflictError('split settlement contents differ')
            row, receipt = existing
            if (row['lease_json'], row['payload_kind'], row['payload_json'], row['decision_json'], row['budget_json']) != (
                    lease_json, 'result', fact_json, decision_json, budget_json):
                raise SettlementConflictError('split settlement contents differ')
            return receipt

    def inspect_split(self, identity: ExecutionLease | Mapping[str, Any], *,
                      timeout_seconds: float = _DEFAULT_TIMEOUT, max_bytes: int = _MAX_RECOVERY_RECORD_BYTES) -> dict[str, Any] | None:
        """Read a bounded v5 split receipt, or None when no split receipt exists.

        A stored decision is a caller-supplied fact, not proof of budget
        authority or the order of clock observations.
        """
        key = _key(identity)
        if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('invalid split receipt byte limit')
        with self._connection(timeout_seconds, split=True) as connection:
            if self._validate(connection) != 5:
                raise SettlementBindingError('split receipts require a v5 journal')
            existing = _read_split(connection, key, max_bytes)
            return None if existing is None else existing[1]

    def next_split_pending(self, *, after_rowid: int = 0, timeout_seconds: float = _DEFAULT_TIMEOUT,
                           max_bytes: int = _MAX_RECOVERY_RECORD_BYTES) -> dict[str, Any] | None:
        """Read one v5 pending row in a single snapshot, without claiming it.

        Continue with the returned ``cursor``; start a new scan at zero to
        revisit unresolved work. Rowids are scan hints, not durable identities
        or claims, and can change after maintenance such as VACUUM. Legacy
        evidence is returned untouched and never interpreted as a split
        decision. Split decisions and budgets are stored facts, not authority.
        Oversized rows return only bounded identity and size information.
        This parent-driven scan does not detect orphan split rows without a
        corresponding settlement record; it is not an integrity check.
        """
        if type(after_rowid) is not int or not 0 <= after_rowid < (1 << 63):
            raise ValueError('after_rowid must be a nonnegative SQLite rowid')
        if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_RECOVERY_RECORD_BYTES:
            raise ValueError('invalid split recovery byte limit')
        with self._connection(timeout_seconds, split=True) as connection:
            row = connection.execute(
                "SELECT r.rowid AS scan_rowid, "
                "CASE WHEN r.split_kind IN ('legacy','split_v1') THEN r.split_kind END AS split_kind, "
                "CASE WHEN typeof(r.execution_id)='text' AND length(CAST(r.execution_id AS BLOB))<=4096 "
                "THEN r.execution_id END AS bounded_id, "
                "CASE WHEN typeof(r.attempt)='integer' AND r.attempt>0 THEN r.attempt END AS safe_attempt, "
                "CASE WHEN typeof(r.fence)='integer' AND r.fence>0 THEN r.fence END AS safe_fence, "
                "CASE WHEN typeof(r.execution_id)='text' AND typeof(r.lease_json)='text' "
                "AND typeof(r.payload_json)='text' AND typeof(r.evidence_json)='text' "
                "AND r.payload_kind IN ('result','deferred') "
                "AND typeof(r.revision)='integer' AND r.revision>0 "
                "AND typeof(r.created_at) IN ('integer','real') AND r.created_at BETWEEN -1.7976931348623157e308 AND 1.7976931348623157e308 "
                "AND typeof(r.updated_at) IN ('integer','real') AND r.updated_at BETWEEN -1.7976931348623157e308 AND 1.7976931348623157e308 "
                "AND (s.execution_id IS NULL OR (typeof(s.decision_json)='text' AND typeof(s.budget_json)='text')) "
                "THEN 1 ELSE 0 END AS valid_metadata, "
                "length(CAST(r.execution_id AS BLOB)) AS id_bytes, "
                "length(CAST(r.execution_id AS BLOB))+length(CAST(r.lease_json AS BLOB))+"
                "length(CAST(r.payload_json AS BLOB))+length(CAST(r.evidence_json AS BLOB))+"
                "COALESCE(length(CAST(s.decision_json AS BLOB)),0)+"
                "COALESCE(length(CAST(s.budget_json AS BLOB)),0) AS total_bytes, "
                "s.execution_id IS NOT NULL AS has_split "
                "FROM settlement_records r LEFT JOIN settlement_split_receipts s "
                "USING(execution_id,attempt,fence) "
                "WHERE r.state IN ('pending','error') AND r.rowid>? "
                "ORDER BY r.rowid LIMIT 1", (after_rowid,)).fetchone()
            if row is None:
                return None
            cursor, kind = row['scan_rowid'], row['split_kind']
            if not row['valid_metadata'] or row['safe_attempt'] is None or row['safe_fence'] is None:
                raise SettlementConflictError('settlement recovery metadata is malformed')
            if (kind == 'legacy' and row['has_split']) or (kind == 'split_v1' and not row['has_split']) or kind not in ('legacy', 'split_v1'):
                raise SettlementConflictError('split receipt discriminator or decision differs')
            if row['total_bytes'] > max_bytes:
                identity = None
                if row['id_bytes'] <= _MAX_RECOVERY_ID_BYTES:
                    _identifier(row['bounded_id'], 'execution_id')
                    identity = {'execution_id': row['bounded_id'], 'attempt': row['safe_attempt'], 'fence': row['safe_fence']}
                return {'cursor': cursor, 'kind': kind, 'oversized': True,
                        'identity': identity, 'required_bytes': row['total_bytes']}
            full = connection.execute(
                'SELECT r.*,s.decision_json,s.budget_json FROM settlement_records r '
                'LEFT JOIN settlement_split_receipts s USING(execution_id,attempt,fence) WHERE r.rowid=?',
                (cursor,)).fetchone()
            receipt = _record(full, strict=True)
            _json_value(receipt['evidence'])
            lease = ExecutionLease.from_dict(receipt['lease'])
            if _key(lease) != _key(receipt) or type(receipt['evidence']) is not dict:
                raise SettlementConflictError('settlement receipt identity or evidence differs')
            if receipt['result'] is not None:
                fact = ExecutionResultV2.from_dict(receipt['result'])
                if (fact.execution_id, fact.attempt, fact.fence) != _key(lease):
                    raise SettlementConflictError('settlement result identity differs')
            else:
                deferred = receipt['deferred']
                if type(deferred) is not dict or set(deferred) != {'kind', 'outcome'}:
                    raise SettlementConflictError('settlement deferred payload is malformed')
                _identifier(deferred['kind'], 'deferred kind')
                _json_value(deferred)
            if kind == 'split_v1':
                if receipt['result'] is None:
                    raise SettlementConflictError('split receipt identity or payload differs')
                decision = ExecutionResultV2.from_dict(_load_json(full['decision_json'], 'split decision'))
                budget = BudgetEnvelope.from_dict(_load_json(full['budget_json'], 'split budget'))
                _validate_split(lease, fact, decision, budget)
                receipt['split'] = {'decision': decision.to_dict(), 'budget': budget.to_dict()}
            return {'cursor': cursor, 'kind': kind, 'oversized': False, 'receipt': receipt}

    def record(self, lease: ExecutionLease, result: ExecutionResultV2 | Mapping[str, Any], *,
               evidence: dict[str, Any] | None = None, timeout_seconds: float = _DEFAULT_TIMEOUT,
               _kernel_committed: bool = False) -> dict[str, Any]:
        """Commit original facts and initial diagnostics atomically.

        Replay checks the original lease/payload and retains the first receipt,
        including its initial evidence or subsequent settlement evidence.
        """
        if type(lease) is not ExecutionLease:
            raise TypeError("lease must be an ExecutionLease")
        key = _key(lease)
        lease_json = _json(lease.to_dict())
        if type(result) is ExecutionResultV2:
            if (result.execution_id, result.attempt, result.fence) != key:
                raise SettlementConflictError("result identity differs from its lease")
            payload_kind, payload = "result", result.to_dict()
        elif type(result) is dict and set(result) == {"kind", "outcome"}:
            _identifier(result["kind"], "deferred kind")
            payload_kind, payload = "deferred", result
        else:
            raise TypeError("result must be ExecutionResultV2 or exact deferred kind/outcome mapping")
        payload_json = _json(payload)
        if evidence is not None and type(evidence) is not dict:
            raise TypeError("evidence must be a strict JSON object or None")
        if _kernel_committed and (payload_kind != "result" or evidence is None
                or not _KERNEL_DECISION_EVIDENCE_FIELDS <= evidence.keys()):
            raise ValueError("committed settlement requires an exact result and decision evidence")
        evidence_json = _json({} if evidence is None else evidence)
        with self._connection(timeout_seconds, write=True) as connection:
            row = connection.execute("SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            if row is not None:
                if (row["lease_json"], row["payload_kind"], row["payload_json"]) != (lease_json, payload_kind, payload_json):
                    raise SettlementConflictError("settlement obligation contents differ")
                if _kernel_committed:
                    saved = json.loads(row["evidence_json"])
                    original = evidence if row["state"] == "recorded" else {
                        field: value for field, value in evidence.items()
                        if field not in _KERNEL_DECISION_EVIDENCE_FIELDS}
                    if not _includes_evidence(saved, original):
                        raise SettlementConflictError("committed settlement evidence differs")
                    if row["state"] != "recorded":
                        if row["state"] in _TERMINAL:
                            raise SettlementConflictError("committed settlement conflicts with terminal receipt")
                        connection.execute("UPDATE settlement_records SET state='recorded',evidence_json=?,"
                            "revision=revision+1,updated_at=? WHERE execution_id=? AND attempt=? AND fence=?",
                            (_json({**saved, **evidence}), time.time(), *key))
                        row = connection.execute("SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            else:
                now = time.time()
                connection.execute("INSERT INTO settlement_records VALUES(?,?,?,?,?,?,?,?,1,?,?)",
                    (*key, lease_json, payload_kind, payload_json,
                     "recorded" if _kernel_committed else "pending", evidence_json, now, now))
                row = connection.execute("SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            receipt = _record(row)
        return receipt

    def note(self, identity: ExecutionLease | Mapping[str, Any], phase: str, evidence: dict[str, Any], *,
             timeout_seconds: float = _DEFAULT_TIMEOUT, note_id: str | None = None,
             _deadline_at: float | None = None, _evidence=None) -> dict[str, Any]:
        """Append a diagnostic receipt without changing result or execution authority.

        By default each call creates a distinct note ID. A supplied ID permits
        retry after an uncertain acknowledgement without duplicating a note.
        The returned ID/sequence identify
        that exact durable receipt after restart. Unclaimed identity zero is
        valid for diagnostic notes, while result obligations remain positive.
        """
        if _evidence is not None:
            _activated_identity(identity)
            _activated_identifier(phase, 'phase', max_chars=256)
        key = _key(identity, allow_unclaimed=True)
        _identifier(phase, "phase")
        if phase == _POSIX_SUPERVISOR_IDENTITY_PHASE:
            raise ValueError("POSIX supervisor identity requires the containment producer")
        if len(phase.encode("utf-8")) > 128:
            raise ValueError("phase must be at most 128 bytes")
        if type(evidence) is not dict:
            raise TypeError("evidence must be a strict JSON object")
        encoded = (_activated_json(evidence, _deadline_at) if _evidence is not None else _json(evidence))
        note_id = str(uuid4()) if note_id is None else _identifier(note_id, "note_id")
        now = time.time()
        with self._connection(timeout_seconds, write=True, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            row = connection.execute("SELECT * FROM settlement_notes WHERE note_id=?", (note_id,)).fetchone()
            if row is None:
                cursor = connection.execute("INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) "
                    "VALUES(?,?,?,?,?,?,?)", (note_id, *key, phase, encoded, now))
                row = connection.execute("SELECT * FROM settlement_notes WHERE sequence=?", (cursor.lastrowid,)).fetchone()
            elif (row["execution_id"], row["attempt"], row["fence"], row["phase"], row["evidence_json"]) != (*key, phase, encoded):
                raise SettlementConflictError("diagnostic note contents differ")
            receipt = _note(row)
        return receipt

    def lifecycle_note(self, identity: ExecutionLease | Mapping[str, Any], phase: str, evidence: dict[str, Any], *,
                       store_id: str, outbox_sequence: int, legacy_note_id: str | None = None,
                       timeout_seconds: float = _DEFAULT_TIMEOUT, _deadline_at: float | None = None, _evidence=None) -> dict[str, Any]:
        """Record a Kernel outbox receipt in a namespace separate from note IDs."""
        deadline = time.monotonic() + _positive(timeout_seconds, 'timeout_seconds')
        if _deadline_at is not None:
            deadline = min(deadline, _deadline_at)
        if _evidence is not None:
            _activated_identity(identity)
            _activated_identifier(phase, 'phase', max_chars=256)
            _activated_identifier(store_id, 'store_id')
        key = _key(identity, allow_unclaimed=True)
        _identifier(store_id, "store_id")
        if _evidence is not None and (self._intent_binding is None or store_id != self._intent_binding[0]):
            raise SettlementBindingError("lifecycle Kernel store identity differs")
        if legacy_note_id is not None:
            if _evidence is not None:
                _activated_identifier(legacy_note_id, 'legacy_note_id')
            _identifier(legacy_note_id, "legacy_note_id")
        _identifier(phase, "phase")
        if phase == _POSIX_SUPERVISOR_IDENTITY_PHASE:
            raise ValueError("POSIX supervisor identity requires the containment producer")
        if len(phase) > 256:
            raise ValueError("phase must be at most 256 characters")
        if type(outbox_sequence) is not int or outbox_sequence <= 0:
            raise ValueError("outbox_sequence must be a positive integer")
        if type(evidence) is not dict:
            raise TypeError("evidence must be a strict JSON object")
        encoded = (_activated_json(evidence, deadline, max_bytes=1024 * 1024) if _evidence is not None else _json(evidence))
        with self._kernel_lifecycle_guard(deadline, _evidence=_evidence), self._connection(max(.000001, deadline - time.monotonic()), write=True, deadline_at=deadline, _evidence=_evidence) as connection:
            if self._validate(connection) not in ((4, 6, 7, 8) if _evidence is not None else (4, 6)):
                raise SettlementBindingError("lifecycle receipts require explicit settlement v3 to v4 copy upgrade")
            retired = self._kernel_retired_watermark(store_id, key[0], deadline,
                event=(outbox_sequence, key, phase, encoded, legacy_note_id), _evidence=_evidence)
            if retired is not None and key[1:] <= retired:
                raise SettlementConflictError("lifecycle generation has been retired")
            existing = connection.execute("SELECT note_sequence FROM settlement_lifecycle_receipts WHERE store_id=? AND outbox_sequence=?", (store_id, outbox_sequence)).fetchone()
            if existing is None:
                for _ in range(16):
                    note_id = legacy_note_id if legacy_note_id is not None else str(uuid4())
                    cursor = connection.execute("INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?) ON CONFLICT(note_id) DO NOTHING", (note_id, *key, phase, encoded, time.time()))
                    if cursor.rowcount:
                        note_sequence = cursor.lastrowid
                        break
                    if legacy_note_id is not None:
                        raise SettlementConflictError("legacy lifecycle note ID already exists without a matching lifecycle receipt")
                else:
                    raise SettlementConflictError("could not allocate a unique lifecycle note ID")
                connection.execute("INSERT INTO settlement_lifecycle_receipts VALUES(?,?,?)", (store_id, outbox_sequence, note_sequence))
            else:
                note_sequence = existing['note_sequence']
            row = connection.execute("SELECT * FROM settlement_notes WHERE sequence=?", (note_sequence,)).fetchone()
            if row is None or (row['execution_id'], row['attempt'], row['fence'], row['phase'], row['evidence_json']) != (*key, phase, encoded):
                raise SettlementConflictError("lifecycle receipt contents differ or note is missing")
            return _note(row)

    def lifecycle_note_batch(self, events, *, timeout_seconds: float = _DEFAULT_TIMEOUT, _deadline_at=None, _evidence=None):
        """Record an execution prefix with at most 64 nested containers.

        The JSON node limit equals the encoded payload byte limit (256 KiB,
        or 1 MiB for one oversized head). Unsupported graphs are rejected before
        opening either writer; callers retain their outbox facts for retry.
        """
        deadline = time.monotonic() + _positive(timeout_seconds, 'timeout_seconds')
        if _deadline_at is not None:
            deadline = min(deadline, _deadline_at)
        if type(events) not in (list, tuple) or not 1 <= len(events) <= 8:
            raise ValueError('invalid lifecycle receiver batch')
        prepared = []
        total_bytes = 0
        byte_limit = 1048576 if len(events) == 1 else 262144
        for event in events:
            if time.monotonic() >= deadline:
                raise SettlementBusyError('lifecycle receiver batch deadline elapsed')
            if _evidence is not None:
                _activated_identity(event)
                _activated_identifier(event['phase'], 'phase', max_chars=256)
                _activated_identifier(event['store_id'], 'store_id')
                if event.get('receiver_note_id') is not None:
                    _activated_identifier(event['receiver_note_id'], 'legacy_note_id')
            key = _key(event, allow_unclaimed=True)
            phase, evidence = event['phase'], event['payload']
            store_id, sequence = event['store_id'], event['sequence']
            legacy = event.get('receiver_note_id')
            _identifier(store_id, 'store_id')
            if _evidence is not None and (self._intent_binding is None or store_id != self._intent_binding[0]):
                raise SettlementBindingError('lifecycle Kernel store identity differs')
            _identifier(phase, 'phase')
            if phase == _POSIX_SUPERVISOR_IDENTITY_PHASE:
                raise ValueError("POSIX supervisor identity requires the containment producer")
            if len(phase) > 256 or type(sequence) is not int or sequence <= 0 or type(evidence) is not dict:
                raise ValueError('invalid lifecycle receiver event')
            if legacy is not None:
                _identifier(legacy, 'legacy_note_id')
            # Bound input before JSON encoding, including a single large string
            # (JSONEncoder can emit it as one chunk). The exact encoded bound
            # is checked again while collecting chunks below.
            stack = [(iter((evidence,)), None)]
            active = set()
            nodes = 0
            floor = 0
            while stack:
                if time.monotonic() >= deadline:
                    raise SettlementBusyError('lifecycle receiver batch deadline elapsed')
                try:
                    value = next(stack[-1][0])
                except StopIteration:
                    _, container = stack.pop()
                    if container is not None:
                        active.remove(container)
                    continue
                nodes += 1
                if nodes > byte_limit:
                    raise ValueError('lifecycle receiver batch has too many JSON values')
                if isinstance(value, str):
                    if len(value) > byte_limit - total_bytes - floor:
                        raise ValueError('lifecycle receiver batch payload exceeds limit')
                    floor += len(value.encode('utf-8')) + 2
                elif type(value) is dict:
                    floor += 2
                    container = id(value)
                    if container in active or len(stack) > 64:
                        raise ValueError('cyclic or too deeply nested lifecycle payload')
                    active.add(container)
                    stack.append((iter(item for pair in value.items() for item in pair), container))
                elif type(value) is list:
                    floor += 2
                    container = id(value)
                    if container in active or len(stack) > 64:
                        raise ValueError('cyclic or too deeply nested lifecycle payload')
                    active.add(container)
                    stack.append((iter(value), container))
                else:
                    floor += 1
                if total_bytes + floor > byte_limit:
                    raise ValueError('lifecycle receiver batch payload exceeds limit')
            _json_value(evidence)
            chunks = []
            encoder = json.JSONEncoder(ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
            for chunk in encoder.iterencode(evidence):
                if time.monotonic() >= deadline:
                    raise SettlementBusyError('lifecycle receiver batch deadline elapsed')
                total_bytes += len(chunk.encode('utf-8'))
                if total_bytes > byte_limit:
                    raise ValueError('lifecycle receiver batch payload exceeds limit')
                chunks.append(chunk)
            encoded = ''.join(chunks)
            if time.monotonic() >= deadline:
                raise SettlementBusyError('lifecycle receiver batch deadline elapsed')
            prepared.append((key, phase, encoded, store_id, sequence, legacy))
        if (any(item[0][0] != prepared[0][0][0] or item[3] != prepared[0][3] for item in prepared)
                or any(prepared[i][4] >= prepared[i+1][4] for i in range(len(prepared)-1))):
            raise ValueError('lifecycle receiver batch must be ordered within one execution and store')
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SettlementBusyError('lifecycle receiver batch deadline elapsed')
        with self._kernel_lifecycle_guard(deadline, _evidence=_evidence):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SettlementBusyError('lifecycle receiver batch deadline elapsed')
            with self._connection(remaining, write=True, deadline_at=deadline, _evidence=_evidence) as connection:
                if self._validate(connection) not in ((4, 6, 7, 8) if _evidence is not None else (4, 6)):
                    raise SettlementBindingError('lifecycle receipts require explicit settlement v3 to v4 copy upgrade')
                result = []
                use_batch_watermark = (
                    _evidence is None
                    and len(prepared) > 1
                    and type(self)._kernel_retired_watermark is _BASE_SJ_RETIRED_WATERMARK
                    and '_kernel_retired_watermark' not in getattr(self, '__dict__', {})
                )
                batch_retired = None
                if use_batch_watermark:
                    batch_retired = self._kernel_retired_watermark_batch(
                        prepared[0][3],
                        prepared[0][0][0],
                        deadline,
                        events=[(seq, key, phase, encoded, legacy)
                                for key, phase, encoded, _, seq, legacy in prepared],
                    )
                for key, phase, encoded, store_id, sequence, legacy in prepared:
                    retired = (
                        batch_retired
                        if use_batch_watermark
                        else self._kernel_retired_watermark(
                            store_id, key[0], deadline,
                            event=(sequence, key, phase, encoded, legacy), _evidence=_evidence,
                        )
                    )
                    if retired is not None and key[1:] <= retired:
                        raise SettlementConflictError('lifecycle generation has been retired')
                    existing = connection.execute('SELECT note_sequence FROM settlement_lifecycle_receipts WHERE store_id=? AND outbox_sequence=?', (store_id, sequence)).fetchone()
                    if existing is None:
                        for _ in range(16):
                            note_id = legacy if legacy is not None else str(uuid4())
                            cursor = connection.execute('INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?) ON CONFLICT(note_id) DO NOTHING',
                                (note_id, *key, phase, encoded, time.time()))
                            if cursor.rowcount:
                                note_sequence = cursor.lastrowid
                                break
                            if legacy is not None:
                                raise SettlementConflictError('legacy lifecycle note ID already exists without a matching lifecycle receipt')
                        else:
                            raise SettlementConflictError('could not allocate a unique lifecycle note ID')
                        connection.execute('INSERT INTO settlement_lifecycle_receipts VALUES(?,?,?)', (store_id, sequence, note_sequence))
                    else:
                        note_sequence = existing['note_sequence']
                    row = connection.execute('SELECT * FROM settlement_notes WHERE sequence=?', (note_sequence,)).fetchone()
                    if row is None or (row['execution_id'], row['attempt'], row['fence'], row['phase'], row['evidence_json']) != (*key, phase, encoded):
                        raise SettlementConflictError('lifecycle receipt contents differ or note is missing')
                    result.append(_note(row))
                if time.monotonic() >= deadline:
                    raise SettlementBusyError('lifecycle receiver batch deadline elapsed')
                return result

    @contextmanager
    def _activated_kernel_lifecycle_connection(self, mode: str, deadline: float, evidence):
        """Keep each exact Kernel owner until its physical close is confirmed."""
        child = _IntentOperationEvidence()
        child.clean = False
        evidence.children.append(child)
        resource = {'participant': None, 'connection': None}
        retained = (self.kernel_path, resource)
        _UNKNOWN_INTENT_STORAGE_OWNERS.append(retained)
        participant_entered = False
        cleanup_receipt = _ParticipationCleanupReceipt()
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SettlementBusyError('Kernel lifecycle proof budget elapsed')
            participant = storage_participant(self.kernel_path, timeout=remaining,
                                              _cleanup_receipt=cleanup_receipt)
            resource['participant'] = participant
            participant.__enter__()
            participant_entered = True
            path_stat = os.lstat(self.kernel_path)
            if not stat.S_ISREG(path_stat.st_mode) or not path_stat.st_ino:
                raise SettlementBindingError('Kernel physical identity unavailable')
            physical = (path_stat.st_dev, path_stat.st_ino)
            if evidence.kernel_identity is None:
                evidence.kernel_identity = physical
            elif evidence.kernel_identity != physical:
                raise SettlementBindingError('Kernel physical identity changed')
            class OwnedConnection(_ParticipatingConnection):
                def __init__(connection, *args, **kwargs):
                    resource['connection'] = connection
                    connection._participation = participant
                    super().__init__(*args, **kwargs)
            connection = sqlite3.connect(Path(self.kernel_path).as_uri() + '?mode=' + mode,
                uri=True, timeout=0, isolation_level=None, factory=OwnedConnection)
            current = os.lstat(self.kernel_path)
            if (current.st_dev, current.st_ino) != physical:
                raise SettlementBindingError('Kernel physical identity changed during open')
            if time.monotonic() >= deadline:
                raise SettlementBusyError('Kernel lifecycle proof budget elapsed')
            yield connection
        finally:
            primary = sys.exc_info()[1]
            try:
                connection = resource['connection']
                if connection is not None:
                    # Close rolls back any outstanding guard/read transaction.
                    connection.close()
                elif participant_entered:
                    resource['participant'].__exit__(None, None, None)
                else:
                    # Entry may have acquired a lock before interruption.
                    return_cleanup = False
                    if resource['participant'] is None:
                        return_cleanup = True
                    elif primary is not None and cleanup_receipt.refusal is primary:
                        return_cleanup = True
                    if not return_cleanup:
                        raise SettlementBusyError('Kernel participation acquisition remains unconfirmed')
                child.clean = True
                _UNKNOWN_INTENT_STORAGE_OWNERS.remove(retained)
            except BaseException as cleanup:
                if primary is not None:
                    try:
                        primary.settlement_kernel_cleanup_error = cleanup
                    except Exception:
                        pass
                    if isinstance(cleanup, Exception) or not isinstance(primary, Exception):
                        raise primary.with_traceback(primary.__traceback__) from cleanup
                raise

    @contextmanager
    def _kernel_lifecycle_guard(self, deadline: float, *, _evidence=None) -> Iterator[None]:
        """Serialize Kernel retirement and journal receipt writes in one order.

        The connection reserves Kernel's writer slot but never changes Kernel
        data. It stays held through the separate journal commit, so a retire
        cannot pass the proof check before this receipt becomes visible.
        """
        if time.monotonic() >= deadline:
            raise SettlementBusyError('Kernel lifecycle proof budget elapsed')
        if _evidence is not None:
            with self._activated_kernel_lifecycle_connection('rw', deadline, _evidence) as connection:
                connection.execute('PRAGMA trusted_schema=OFF')
                retry_sqlite_admission(lambda: connection.execute('BEGIN IMMEDIATE'), deadline=deadline,
                    expired=SettlementBusyError('Kernel lifecycle proof budget elapsed'))
                yield
            return
        try:
            connection = sqlite3.connect(Path(self.kernel_path).as_uri() + '?mode=rw',
                uri=True, timeout=0, isolation_level=None)
        except sqlite3.Error as exc:
            raise SettlementBusyError('Kernel lifecycle proof unavailable') from exc
        try:
            connection.execute('PRAGMA trusted_schema=OFF')
            try:
                retry_sqlite_admission(lambda: connection.execute('BEGIN IMMEDIATE'),
                    deadline=deadline,
                    expired=SettlementBusyError('Kernel lifecycle proof budget elapsed'))
            except sqlite3.OperationalError as exc:
                raise SettlementBusyError('Kernel lifecycle proof unavailable') from exc
            yield
        finally:
            connection.rollback()
            connection.close()

    def _kernel_retired_watermark(self, store_id: str, execution_id: str, deadline: float, *, event=None, _evidence=None):
        """Read retirement proof from the bound Kernel while journal writer is held."""
        if time.monotonic() >= deadline:
            raise SettlementBusyError("lifecycle retirement proof budget elapsed")
        try:
            context = (self._activated_kernel_lifecycle_connection('ro', deadline, _evidence)
                       if _evidence is not None else
                       closing(sqlite3.connect(Path(self.kernel_path).as_uri() + '?mode=ro', uri=True, timeout=0)))
            with context as connection:
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                connection.execute('PRAGMA query_only=ON')
                connection.execute('BEGIN')
                meta = connection.execute("SELECT component,schema_version FROM kernel_schema_meta").fetchall()
                identity = connection.execute("SELECT store_id FROM kernel_store_identity WHERE singleton=1").fetchall()
                from ._sqlite_schema import KERNEL_STORAGE_SCHEMA_VERSION
                if meta != [('execution_kernel', KERNEL_STORAGE_SCHEMA_VERSION)] or identity != [(store_id,)]:
                    raise SettlementBindingError("Kernel lifecycle retirement proof has wrong store or schema")
                row = connection.execute("SELECT attempt,fence FROM kernel_lifecycle_retired WHERE execution_id=?", (execution_id,)).fetchone()
                if event is not None:
                    sequence, key, phase, encoded, legacy_note_id = event
                    legacy_max = connection.execute("SELECT legacy_max_sequence FROM kernel_lifecycle_metadata WHERE singleton=1").fetchone()
                    if legacy_max is None or ((sequence <= legacy_max[0]) != (legacy_note_id is not None)):
                        raise SettlementConflictError("lifecycle event requires the correct legacy receipt mode")
                    payload_column = ("CASE WHEN typeof(o.payload_json)='text' AND "
                                      "length(CAST(o.payload_json AS BLOB))<=1048576 THEN o.payload_json END"
                                      if _evidence is not None else 'o.payload_json')
                    source = connection.execute("SELECT p.execution_id,p.attempt,p.fence,o.phase," + payload_column +
                        ",o.event_id FROM kernel_lifecycle_outbox o JOIN kernel_lifecycle_producers p ON p.token=o.token WHERE o.sequence=?", (sequence,)).fetchone()
                    if source is None or tuple(source[:4]) != (*key, phase) or source[4] is None:
                        raise SettlementConflictError("lifecycle event does not match durable Kernel outbox")
                    source_value = json.loads(source[4])
                    source_encoded = (_activated_json(source_value, deadline, max_bytes=1024 * 1024)
                                      if _evidence is not None else _json(source_value))
                    if source_encoded != encoded or (legacy_note_id is not None and legacy_note_id != source[5]):
                        raise SettlementConflictError("lifecycle event does not match durable Kernel outbox")
                if time.monotonic() >= deadline:
                    raise SettlementBusyError("lifecycle retirement proof budget elapsed")
                return tuple(row) if row is not None else None
        except sqlite3.OperationalError as exc:
            raise SettlementBusyError("Kernel lifecycle retirement proof unavailable") from exc
        except sqlite3.DatabaseError as exc:
            raise SettlementBindingError("Kernel lifecycle retirement proof invalid") from exc

    def _kernel_retired_watermark_batch(self, store_id: str, execution_id: str, deadline: float, *, events):
        """Read retirement proof and verify a batch of Kernel outbox events in one read snapshot."""
        if time.monotonic() >= deadline:
            raise SettlementBusyError("lifecycle retirement proof budget elapsed")
        try:
            with closing(sqlite3.connect(Path(self.kernel_path).as_uri() + '?mode=ro', uri=True, timeout=0)) as connection:
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                connection.execute('PRAGMA query_only=ON')
                connection.execute('BEGIN')
                meta = connection.execute("SELECT component,schema_version FROM kernel_schema_meta").fetchall()
                identity = connection.execute("SELECT store_id FROM kernel_store_identity WHERE singleton=1").fetchall()
                from ._sqlite_schema import KERNEL_STORAGE_SCHEMA_VERSION
                if meta != [('execution_kernel', KERNEL_STORAGE_SCHEMA_VERSION)] or identity != [(store_id,)]:
                    raise SettlementBindingError("Kernel lifecycle retirement proof has wrong store or schema")
                row = connection.execute("SELECT attempt,fence FROM kernel_lifecycle_retired WHERE execution_id=?", (execution_id,)).fetchone()
                legacy_max = connection.execute("SELECT legacy_max_sequence FROM kernel_lifecycle_metadata WHERE singleton=1").fetchone()
                placeholders = ",".join("?" for _ in events)
                seqs = tuple(item[0] for item in events)
                rows = connection.execute(
                    "SELECT o.sequence,p.execution_id,p.attempt,p.fence,o.phase,o.payload_json,o.event_id "
                    "FROM kernel_lifecycle_outbox o JOIN kernel_lifecycle_producers p ON p.token=o.token "
                    f"WHERE o.sequence IN ({placeholders})",
                    seqs,
                ).fetchall()
                by_seq = {r[0]: r[1:] for r in rows}
                for sequence, key, phase, encoded, legacy_note_id in events:
                    if legacy_max is None or ((sequence <= legacy_max[0]) != (legacy_note_id is not None)):
                        raise SettlementConflictError("lifecycle event requires the correct legacy receipt mode")
                    source = by_seq.get(sequence)
                    if source is None or tuple(source[:4]) != (*key, phase) or source[4] is None:
                        raise SettlementConflictError("lifecycle event does not match durable Kernel outbox")
                    source_value = json.loads(source[4])
                    source_encoded = _json(source_value)
                    if source_encoded != encoded or (legacy_note_id is not None and legacy_note_id != source[5]):
                        raise SettlementConflictError("lifecycle event does not match durable Kernel outbox")
                if time.monotonic() >= deadline:
                    raise SettlementBusyError("lifecycle retirement proof budget elapsed")
                return tuple(row) if row is not None else None
        except sqlite3.OperationalError as exc:
            raise SettlementBusyError("Kernel lifecycle retirement proof unavailable") from exc
        except sqlite3.DatabaseError as exc:
            raise SettlementBindingError("Kernel lifecycle retirement proof invalid") from exc

    def prune_lifecycle_notes(self, execution_id: str, attempt: int, fence: int, *, store_id: str,
                              limit: int = 128, timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Remove only lifecycle receipts through a durably retired generation."""
        deadline = time.monotonic() + _positive(timeout_seconds, 'timeout_seconds')
        _identifier(execution_id, 'execution_id')
        _identifier(store_id, 'store_id')
        if (type(attempt) is not int or attempt < 0 or type(fence) is not int or fence < 0 or
                type(limit) is not int or not 1 <= limit <= 128):
            raise ValueError("invalid lifecycle note pruning bound")
        with self._kernel_lifecycle_guard(deadline), self._connection(max(.000001, deadline - time.monotonic()), write=True) as connection:
            if self._validate(connection) not in (4, 6):
                raise SettlementBindingError("lifecycle pruning requires settlement v4")
            retired = self._kernel_retired_watermark(store_id, execution_id, deadline)
            if retired is None or retired < (attempt, fence):
                raise SettlementConflictError("Kernel has not retired the requested generation")
            rows = connection.execute("SELECT r.outbox_sequence,r.note_sequence FROM settlement_lifecycle_receipts r JOIN settlement_notes n ON n.sequence=r.note_sequence WHERE r.store_id=? AND n.execution_id=? AND (n.attempt,n.fence)<= (?,?) ORDER BY r.outbox_sequence LIMIT ?", (store_id, execution_id, attempt, fence, limit)).fetchall()
            for row in rows:
                connection.execute('DELETE FROM settlement_lifecycle_receipts WHERE store_id=? AND outbox_sequence=?', (store_id, row['outbox_sequence']))
                connection.execute('DELETE FROM settlement_notes WHERE sequence=?', (row['note_sequence'],))
            more = connection.execute("SELECT r.outbox_sequence FROM settlement_lifecycle_receipts r JOIN settlement_notes n ON n.sequence=r.note_sequence WHERE r.store_id=? AND n.execution_id=? AND (n.attempt,n.fence)<= (?,?) LIMIT 1", (store_id, execution_id, attempt, fence)).fetchone() is not None
            return {'pruned': len(rows), 'more': more}

    def lifecycle_receipt_committed(self, identity: ExecutionLease | Mapping[str, Any], phase: str,
                                    evidence: dict[str, Any], *, store_id: str,
                                    outbox_sequence: int, timeout_seconds: float = _DEFAULT_TIMEOUT, _deadline_at=None, _evidence=None) -> bool:
        """Read the exact v4 receiver receipt for a protected Kernel ACK."""
        if _evidence is not None:
            _activated_identity(identity)
            _activated_identifier(phase, 'phase', max_chars=256)
            _activated_identifier(store_id, 'store_id')
        key = _key(identity, allow_unclaimed=True)
        _identifier(store_id, 'store_id')
        if _evidence is not None and (self._intent_binding is None or store_id != self._intent_binding[0]):
            raise SettlementBindingError('lifecycle Kernel store identity differs')
        _identifier(phase, 'phase')
        if type(outbox_sequence) is not int or outbox_sequence <= 0:
            raise ValueError('outbox_sequence must be a positive integer')
        if type(evidence) is not dict:
            raise TypeError('evidence must be a strict JSON object')
        encoded = (_activated_json(evidence, _deadline_at, max_bytes=1024 * 1024) if _evidence is not None else _json(evidence))
        with self._connection(timeout_seconds, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            if self._validate(connection) not in ((4, 6, 7, 8) if _evidence is not None else (4, 6)):
                raise SettlementBindingError('exact lifecycle receipts require settlement v4')
            evidence_column = ("CASE WHEN typeof(n.evidence_json)='text' AND "
                               "length(CAST(n.evidence_json AS BLOB))<=1048576 THEN n.evidence_json END"
                               if _evidence is not None else 'n.evidence_json')
            row = connection.execute(
                'SELECT n.execution_id,n.attempt,n.fence,n.phase,' + evidence_column + ' '
                'FROM settlement_lifecycle_receipts r JOIN settlement_notes n ON n.sequence=r.note_sequence '
                'WHERE r.store_id=? AND r.outbox_sequence=?',
                (store_id, outbox_sequence),
            ).fetchone()
            if row is None or tuple(row) != (*key, phase, encoded):
                return False
            if phase != _COMMITTED_SETTLEMENT_PHASE:
                return True
            if evidence["journal"] != {"path": self.path, "source_id": self.source_id,
                                       "kernel_path": self.kernel_path}:
                return False
            record = connection.execute(
                "SELECT lease_json,payload_kind,payload_json,state,evidence_json FROM settlement_records "
                "WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            return (record is not None
                    and tuple(record)[:4] == (_json(evidence["lease"]), "result", _json(evidence["result"]), "recorded")
                    and _includes_evidence(json.loads(record["evidence_json"]), evidence["evidence"]))

    def reconcile_legacy_lifecycle_receipt(self, identity: ExecutionLease | Mapping[str, Any],
                                           phase: str, evidence: dict[str, Any], *, store_id: str,
                                           outbox_sequence: int, legacy_note_id: str,
                                           note_sequence: int, credential: Any,
                                           verify_host: Callable[[Any, dict[str, Any]], bool],
                                           timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Bind a pre-v4 committed note only with independent host provenance.

        The host must attest that the exact note was the receiver's durable
        commit for this Kernel event. Equal content alone does not prove that.
        """
        deadline = time.monotonic() + _positive(timeout_seconds, 'timeout_seconds')
        key = _key(identity, allow_unclaimed=True)
        _identifier(store_id, 'store_id')
        _identifier(legacy_note_id, 'legacy_note_id')
        _identifier(phase, 'phase')
        if len(phase) > 256:
            raise ValueError('phase must be at most 256 characters')
        if (type(outbox_sequence) is not int or outbox_sequence <= 0 or
                type(note_sequence) is not int or note_sequence <= 0):
            raise ValueError('receipt sequences must be positive integers')
        if type(evidence) is not dict:
            raise TypeError('evidence must be a strict JSON object')
        if not callable(verify_host):
            raise TypeError('a trusted host verifier is required')
        encoded = _json(evidence)
        claim = {'kernel_path': self.kernel_path, 'settlement_path': self.path,
                 'kernel_store_id': store_id, 'kernel_outbox_sequence': outbox_sequence,
                 'event_id': legacy_note_id, 'execution_id': key[0], 'attempt': key[1],
                 'fence': key[2], 'phase': phase, 'evidence': json.loads(encoded),
                 'settlement_source_id': self.source_id, 'settlement_note_sequence': note_sequence,
                 'settlement_note_id': legacy_note_id}

        def authorize() -> None:
            if time.monotonic() >= deadline:
                raise SettlementBusyError('legacy lifecycle reconciliation budget elapsed')
            try:
                accepted = verify_host(credential, json.loads(_json(claim))) is True
            except Exception as exc:
                raise SettlementBindingError('host legacy receipt attestation unavailable') from exc
            if not accepted:
                raise SettlementBindingError('host legacy receipt attestation denied')
            if time.monotonic() >= deadline:
                raise SettlementBusyError('legacy lifecycle reconciliation budget elapsed')

        authorize()
        with self._kernel_lifecycle_guard(deadline), self._connection(max(.000001, deadline - time.monotonic()), write=True) as connection:
            if self._validate(connection) not in (4, 6):
                raise SettlementBindingError('legacy reconciliation requires settlement v4')
            retired = self._kernel_retired_watermark(store_id, key[0], deadline,
                event=(outbox_sequence, key, phase, encoded, legacy_note_id))
            if retired is not None and key[1:] <= retired:
                raise SettlementConflictError('lifecycle generation has been retired')
            note = connection.execute('SELECT * FROM settlement_notes WHERE sequence=?',
                                      (note_sequence,)).fetchone()
            if note is None or (note['note_id'], note['execution_id'], note['attempt'],
                                note['fence'], note['phase'], note['evidence_json']) != (
                                    legacy_note_id, *key, phase, encoded):
                raise SettlementConflictError('legacy lifecycle note does not match claim')
            existing = connection.execute(
                'SELECT note_sequence FROM settlement_lifecycle_receipts WHERE store_id=? AND outbox_sequence=?',
                (store_id, outbox_sequence)).fetchone()
            if existing is not None and existing['note_sequence'] != note_sequence:
                raise SettlementConflictError('lifecycle event already maps to another note')
            bound = connection.execute('SELECT store_id,outbox_sequence FROM settlement_lifecycle_receipts '
                'WHERE note_sequence=?', (note_sequence,)).fetchone()
            if bound is not None and tuple(bound) != (store_id, outbox_sequence):
                raise SettlementConflictError('legacy note already maps to another lifecycle event')
            authorize()
            if existing is None:
                connection.execute('INSERT INTO settlement_lifecycle_receipts VALUES(?,?,?)',
                                   (store_id, outbox_sequence, note_sequence))
            return _note(note)

    def record_supervisor_outcome(self, identity: ExecutionLease | Mapping[str, Any], outcome_json: str, *,
                                  timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Record an observed POSIX worker packet, not settlement or cleanup.

        An exact pre-spawn intent must already exist. An oversized, invalid or
        unavailable write remains unknown; replay preserves the first packet.
        """
        return self._record_supervisor_facts(identity, outcome_json, None, timeout_seconds=timeout_seconds)

    def _record_supervisor_disposition(self, lease: ExecutionLease, outcome_json: str,
                                       disposition: dict[str, Any], *,
                                       timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Store supervisor facts with the observation; grants no completion authority."""
        if type(lease) is not ExecutionLease:
            raise TypeError('supervisor disposition requires the original lease')
        if (type(disposition) is not dict or 'lease' in disposition or 'source' in disposition
                or disposition.get('worker_return') not in ('timely', 'indeterminate')):
            raise ValueError('invalid supervisor disposition')
        evidence = {'source': 'posix_supervisor', 'lease': lease.to_dict(), **disposition}
        if len(_json(evidence).encode('utf-8')) > 256 * 1024:
            raise ValueError('supervisor disposition exceeds its bounded limit')
        return self._record_supervisor_facts(lease, outcome_json, evidence, timeout_seconds=timeout_seconds)

    def _record_supervisor_facts(self, identity: ExecutionLease | Mapping[str, Any], outcome_json: str,
                                 disposition: dict[str, Any] | None, *, timeout_seconds: float) -> dict[str, Any]:
        key = _key(identity)
        if len(key[0].encode('utf-8')) > 4096 or type(outcome_json) is not str or len(outcome_json.encode('utf-8')) > 128 * 1024:
            raise ValueError('supervisor outcome exceeds its bounded limit')
        try:
            parsed = json.loads(outcome_json, parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
            if type(parsed) is not dict:
                raise ValueError()
        except (ValueError, RecursionError):
            raise ValueError('supervisor outcome is invalid JSON') from None
        evidence = {'source': 'posix_supervisor_worker_packet', 'outcome_json': outcome_json}
        encoded = _json(evidence)
        if len(encoded.encode('utf-8')) > 256 * 1024:
            raise ValueError('supervisor outcome evidence exceeds its bounded limit')
        note_id = _json(['supervisor_outcome_observed', *key])
        with self._connection(timeout_seconds, write=True) as connection:
            if connection.execute("SELECT 1 FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? AND phase='supervisor_spawn_intent' LIMIT 1", key).fetchone() is None:
                raise SettlementBindingError('exact supervisor spawn intent is unavailable')
            row = connection.execute('SELECT * FROM settlement_notes WHERE note_id=?', (note_id,)).fetchone()
            if row is None:
                cursor = connection.execute('INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                    (note_id, *key, 'supervisor_outcome_observed', encoded, time.time()))
                row = connection.execute('SELECT * FROM settlement_notes WHERE sequence=?', (cursor.lastrowid,)).fetchone()
            elif (row['execution_id'], row['attempt'], row['fence'], row['phase'], row['evidence_json']) != (*key, 'supervisor_outcome_observed', encoded):
                raise SettlementConflictError('supervisor outcome differs from its original packet')
            if disposition is not None:
                phase = 'supervisor_disposition_observed'
                disposition_id = _json([phase, *key])
                disposition_json = _json(disposition)
                existing = connection.execute('SELECT * FROM settlement_notes WHERE note_id=?', (disposition_id,)).fetchone()
                if existing is None:
                    connection.execute('INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                        (disposition_id, *key, phase, disposition_json, time.time()))
                elif (existing['execution_id'], existing['attempt'], existing['fence'], existing['phase'], existing['evidence_json']) != (*key, phase, disposition_json):
                    raise SettlementConflictError('supervisor disposition differs from original facts')
            return _note(row)

    def record_worker_tree_cleanup(self, identity: ExecutionLease | Mapping[str, Any], *,
                                   timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Record the POSIX supervisor's containment observation, not its own reap."""
        return self._record_posix_worker_tree_cleanup(identity, supervisor_identity=None,
                                                     timeout_seconds=timeout_seconds)

    def _record_posix_worker_tree_cleanup(self, identity: ExecutionLease | Mapping[str, Any], *,
                                         supervisor_identity: dict[str, Any] | None,
                                         timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Record the POSIX supervisor's containment and optional identity together."""
        key = _key(identity)
        if len(key[0].encode('utf-8')) > 4096:
            raise ValueError('execution identity exceeds its bounded limit')
        phase = _WORKER_TREE_CLEANUP_PHASE
        encoded = _json({'state': 'confirmed', 'source': 'posix_supervisor_containment'})
        note_id = _json([phase, *key])
        identity_phase = _POSIX_SUPERVISOR_IDENTITY_PHASE
        identity_id = _json([identity_phase, *key])
        identity_json = None
        if supervisor_identity is not None:
            if not _valid_linux_supervisor_identity(supervisor_identity):
                raise ValueError("invalid Linux supervisor identity")
            identity_json = _json(supervisor_identity)
        with self._connection(timeout_seconds, write=True) as connection:
            if connection.execute("SELECT 1 FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? AND phase='supervisor_spawn_intent' LIMIT 1", key).fetchone() is None:
                raise SettlementBindingError('exact supervisor spawn intent is unavailable')
            row = connection.execute('SELECT * FROM settlement_notes WHERE note_id=?', (note_id,)).fetchone()
            if row is None:
                now = time.time()
                cursor = connection.execute('INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                    (note_id, *key, phase, encoded, now))
                row = connection.execute('SELECT * FROM settlement_notes WHERE sequence=?', (cursor.lastrowid,)).fetchone()
                if identity_json is not None:
                    connection.execute('INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                        (identity_id, *key, identity_phase, identity_json, now))
            elif (row['execution_id'], row['attempt'], row['fence'], row['phase'], row['evidence_json']) != (*key, phase, encoded):
                raise SettlementConflictError('worker tree cleanup receipt conflicts with existing evidence')
            elif identity_json is not None:
                # A legacy containment observation has no original process
                # identity. Replaying it cannot add one retroactively.
                previous = connection.execute(
                    'SELECT execution_id,attempt,fence,phase,evidence_json,created_at FROM settlement_notes WHERE note_id=?',
                    (identity_id,)).fetchone()
                if previous is None:
                    raise SettlementConflictError('original POSIX supervisor identity is unavailable')
                if tuple(previous) != (
                        *key, identity_phase, identity_json, row['created_at']):
                    raise SettlementConflictError('POSIX supervisor identity conflicts with existing evidence')
            return _note(row)

    @classmethod
    def _open_and_record_supervisor_bundle(
        cls,
        path: str | Path,
        *,
        source_id: str,
        kernel_path: str | Path,
        lease: ExecutionLease,
        outcome_json: str,
        disposition: dict[str, Any] | None,
        supervisor_identity: dict[str, Any] | None,
        timeout_seconds: float = .05,
    ) -> tuple[dict[str, str], dict[str, str]]:
        """Validate an existing v3/v4 journal and persist supervisor outcome + containment in one commit."""
        if type(lease) is not ExecutionLease:
            raise TypeError('supervisor bundle requires an ExecutionLease')
        key = _key(lease)
        if len(key[0].encode('utf-8')) > 4096 or type(outcome_json) is not str or len(outcome_json.encode('utf-8')) > 128 * 1024:
            raise ValueError('supervisor outcome exceeds its bounded limit')
        try:
            parsed = json.loads(outcome_json, parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
            if type(parsed) is not dict:
                raise ValueError()
        except (ValueError, RecursionError):
            raise ValueError('supervisor outcome is invalid JSON') from None
        outcome_evidence = {'source': 'posix_supervisor_worker_packet', 'outcome_json': outcome_json}
        outcome_encoded = _json(outcome_evidence)
        if len(outcome_encoded.encode('utf-8')) > 256 * 1024:
            raise ValueError('supervisor outcome evidence exceeds its bounded limit')
        disposition_evidence = None
        if disposition is not None:
            try:
                if (type(disposition) is not dict or 'lease' in disposition or 'source' in disposition
                        or disposition.get('worker_return') not in ('timely', 'indeterminate')):
                    raise ValueError('invalid supervisor disposition')
                candidate_disp = {'source': 'posix_supervisor', 'lease': lease.to_dict(), **disposition}
                if len(_json(candidate_disp).encode('utf-8')) > 256 * 1024:
                    raise ValueError('supervisor disposition exceeds its bounded limit')
                disposition_evidence = candidate_disp
            except (ValueError, TypeError):
                disposition_evidence = None
        identity_json = None
        if supervisor_identity is not None:
            if not _valid_linux_supervisor_identity(supervisor_identity):
                raise ValueError("invalid Linux supervisor identity")
            identity_json = _json(supervisor_identity)

        outcome_note_id = _json(['supervisor_outcome_observed', *key])
        cleanup_phase = _WORKER_TREE_CLEANUP_PHASE
        cleanup_encoded = _json({'state': 'confirmed', 'source': 'posix_supervisor_containment'})
        cleanup_note_id = _json([cleanup_phase, *key])
        identity_phase = _POSIX_SUPERVISOR_IDENTITY_PHASE
        identity_id = _json([identity_phase, *key])

        journal = cls.__new__(cls)
        journal._bind(path, source_id=source_id, kernel_path=kernel_path)
        with journal._connection(timeout_seconds, write=True) as connection:
            if journal._validate(connection) not in (3, 4):
                raise SettlementBindingError('settlement journal version requires explicit compatible support')
            if connection.execute(
                "SELECT 1 FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? AND phase='supervisor_spawn_intent' LIMIT 1",
                key,
            ).fetchone() is None:
                raise SettlementBindingError('exact supervisor spawn intent is unavailable')
            now = time.time()
            row = connection.execute('SELECT * FROM settlement_notes WHERE note_id=?', (outcome_note_id,)).fetchone()
            if row is None:
                connection.execute(
                    'INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                    (outcome_note_id, *key, 'supervisor_outcome_observed', outcome_encoded, now),
                )
            elif (row['execution_id'], row['attempt'], row['fence'], row['phase'], row['evidence_json']) != (
                *key, 'supervisor_outcome_observed', outcome_encoded
            ):
                raise SettlementConflictError('supervisor outcome differs from its original packet')
            if disposition_evidence is not None:
                disp_phase = 'supervisor_disposition_observed'
                disp_id = _json([disp_phase, *key])
                disp_json = _json(disposition_evidence)
                existing = connection.execute('SELECT * FROM settlement_notes WHERE note_id=?', (disp_id,)).fetchone()
                if existing is None:
                    connection.execute(
                        'INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                        (disp_id, *key, disp_phase, disp_json, now),
                    )
                elif (existing['execution_id'], existing['attempt'], existing['fence'], existing['phase'], existing['evidence_json']) != (
                    *key, disp_phase, disp_json
                ):
                    raise SettlementConflictError('supervisor disposition differs from original facts')
            crow = connection.execute('SELECT * FROM settlement_notes WHERE note_id=?', (cleanup_note_id,)).fetchone()
            if crow is None:
                connection.execute(
                    'INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                    (cleanup_note_id, *key, cleanup_phase, cleanup_encoded, now),
                )
                if identity_json is not None:
                    connection.execute(
                        'INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) VALUES(?,?,?,?,?,?,?)',
                        (identity_id, *key, identity_phase, identity_json, now),
                    )
            elif (crow['execution_id'], crow['attempt'], crow['fence'], crow['phase'], crow['evidence_json']) != (
                *key, cleanup_phase, cleanup_encoded
            ):
                raise SettlementConflictError('worker tree cleanup receipt conflicts with existing evidence')
            elif identity_json is not None:
                previous = connection.execute(
                    'SELECT execution_id,attempt,fence,phase,evidence_json,created_at FROM settlement_notes WHERE note_id=?',
                    (identity_id,),
                ).fetchone()
                if previous is None:
                    raise SettlementConflictError('original POSIX supervisor identity is unavailable')
                if tuple(previous) != (*key, identity_phase, identity_json, crow['created_at']):
                    raise SettlementConflictError('POSIX supervisor identity conflicts with existing evidence')
        return {'state': 'recorded'}, {'state': 'recorded'}

    def inspect_notes(self, execution_id: str, *, after: int = 0, limit: int = 50,
                      max_bytes: int = 256 * 1024, timeout_seconds: float = _DEFAULT_TIMEOUT,
                      _deadline_at: float | None = None, _evidence=None) -> dict[str, Any]:
        """Read one bounded diagnostic page without loading oversized JSON.

        Oversized notes retain their ID, identity and cursor as explicit unknown
        markers. Notes, including historical attempts, carry no control rights.
        The single timeout covers connection admission, SQL and Python encoding.
        """
        started = time.monotonic()
        deadline = started + _positive(timeout_seconds, "timeout_seconds")
        if _deadline_at is not None:
            deadline = min(deadline, _deadline_at)
        _identifier(execution_id, "execution_id")
        if type(after) is not int or after < 0:
            raise ValueError("after must be a nonnegative integer")
        if type(limit) is not int or not 1 <= limit <= 50:
            raise ValueError("limit must be an integer between 1 and 50")
        if type(max_bytes) is not int or not 1024 <= max_bytes <= 256 * 1024:
            raise ValueError("max_bytes must be between 1024 and 262144")
        if len(execution_id) > max_bytes or len(json.dumps(execution_id, ensure_ascii=False).encode("utf-8")) + 768 > max_bytes:
            raise ValueError("execution_id exceeds the settlement inspection byte budget")
        report: dict[str, Any] = {"notes": [], "cursor": after, "has_more": False, "complete": True}
        encoded_note_bytes = 0

        def check():
            if time.monotonic() >= deadline:
                raise SettlementBusyError("settlement notes inspection budget elapsed")

        def size(value):
            length = 0
            encoder = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"))
            for chunk in encoder.iterencode(value):
                check()
                length += len(chunk.encode("utf-8"))
                if length > max_bytes:
                    break
            check()
            return length

        def report_size():
            # Only the small page metadata changes as immutable notes append.
            # Re-encoding every prior note would make a bounded page quadratic.
            metadata = {**report, "notes": []}
            return size(metadata) + encoded_note_bytes + max(0, len(report["notes"]) - 1)

        try:
            check()
            with self._connection(max(.000001, deadline-time.monotonic()), deadline_at=deadline, _evidence=_evidence) as connection:
                rows = connection.execute("SELECT sequence,note_id,execution_id,attempt,fence,phase,created_at, "
                    "length(CAST(evidence_json AS BLOB)) AS bytes FROM settlement_notes "
                    "WHERE execution_id=? AND sequence>? ORDER BY sequence LIMIT ?", (execution_id, after, limit+1))
                for index, row in enumerate(rows):
                    check()
                    if index >= limit:
                        report["has_more"] = True
                        break
                    marker = {"note_id": row["note_id"], "sequence": row["sequence"],
                        "identity": {"execution_id": execution_id, "attempt": row["attempt"], "fence": row["fence"]},
                        "phase": row["phase"], "created_at": row["created_at"], "evidence": None,
                        "truncated": True, "unknown_reason": "settlement_notes_inspection_byte_limit"}
                    used = report_size() + 256
                    marker_bytes = size(marker)
                    phase_truncated = marker_bytes + used > max_bytes
                    if phase_truncated:
                        marker["phase"] = None
                        marker_bytes = size(marker)
                    if phase_truncated or row["bytes"] + marker_bytes + used > max_bytes:
                        note = marker
                    else:
                        full = connection.execute("SELECT * FROM settlement_notes WHERE sequence=?", (row["sequence"],)).fetchone()
                        note = _note(full)
                        check()
                    report["notes"].append(note)
                    report["cursor"] = row["sequence"]
                    note_bytes = marker_bytes if note is marker else size(note)
                    encoded_note_bytes += note_bytes
                    if report_size() + 256 > max_bytes:
                        encoded_note_bytes -= note_bytes
                        report["notes"].pop()
                        report["cursor"] = report["notes"][-1]["sequence"] if report["notes"] else after
                        report.update(complete=False, truncated=True, has_more=True,
                                      unknown_reason="settlement_notes_inspection_byte_limit")
                        break
                    if note is marker:
                        report.update(complete=False, truncated=True,
                                      unknown_reason="settlement_notes_inspection_byte_limit")
        except SettlementBusyError as error:
            report.update(complete=False, has_more=True, timed_out=True,
                          unknown_reason="settlement_notes_inspection_timeout", error=str(error))
        report["elapsed_seconds"] = time.monotonic() - started
        return report

    def _inspect_process_cleanup(self, identity: Mapping[str, Any], *,
                                 timeout_seconds: float = _DEFAULT_TIMEOUT,
                                 include_posix_gone: bool = False) -> dict[str, Any] | None:
        """Read exact parent reap evidence, optionally checking Linux supervisor absence."""
        key = _key(identity, allow_unclaimed=True)
        with self._connection(timeout_seconds) as connection:
            row = connection.execute(
                "SELECT sequence,length(CAST(evidence_json AS BLOB)) AS bytes "
                "FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? "
                "AND phase='process_cleanup' ORDER BY sequence DESC LIMIT 1", key).fetchone()
            if row is not None:
                if row["bytes"] > 4096:
                    raise ValueError("process cleanup note exceeds inspection byte limit")
                try:
                    note = _note(connection.execute(
                        "SELECT * FROM settlement_notes WHERE sequence=?", (row["sequence"],)).fetchone())
                except RecursionError as exc:
                    raise ValueError("process cleanup evidence nesting exceeds decoder limit") from exc
                evidence = note["evidence"]
                if type(evidence) is not dict:
                    raise ValueError("process cleanup evidence must be an object")
                if evidence.get("source") != _POSIX_SUPERVISOR_GONE_SOURCE and (
                        not include_posix_gone or
                        (evidence.get("state"), evidence.get("source")) == ("confirmed", "runtime_supervisor_reaped")):
                    return note
            return self._check_posix_supervisor_gone(connection, key) if include_posix_gone else None

    def _has_posix_containment(self, identity: Mapping[str, Any], *, launch_id: str,
                               timeout_seconds: float = _DEFAULT_TIMEOUT) -> bool:
        """Read exact-launch containment directly or through the Runtime lifecycle receiver."""
        key = _key(identity)
        if not _canonical_uuid(launch_id) or len(key[0].encode("utf-8")) > 4096:
            return False
        deadline = time.monotonic() + _positive(timeout_seconds, "timeout_seconds")
        with self._connection(timeout_seconds, deadline_at=deadline) as connection:
            pair = self._read_posix_containment(connection, key)
            if pair is not None:
                return pair[1]["launch_id"] == launch_id
            if connection.execute("SELECT version FROM settlement_meta WHERE singleton=1").fetchone()[0] < 4:
                return False

            encoded = _json({"state": "confirmed", "source": "posix_supervisor_containment",
                             "launch_id": launch_id})
            stores = connection.execute(
                "SELECT DISTINCT r.store_id FROM settlement_notes n "
                "JOIN settlement_lifecycle_receipts r ON r.note_sequence=n.sequence "
                "WHERE n.execution_id=? AND n.attempt=? AND n.fence=? AND n.phase=? AND n.evidence_json=? "
                "AND length(CAST(r.store_id AS BLOB))<=4096 LIMIT 2",
                (*key, _POSIX_WORKER_CONTAINMENT_HANDOFF_PHASE, encoded)).fetchall()
            if len(stores) != 1:
                return False
            # Lifecycle delivery verifies the note against the durable Kernel outbox.
            # Bind the receipt to the current Kernel, even if its delivered payload was pruned.
            from ._sqlite_schema import KERNEL_STORAGE_SCHEMA_VERSION
            with closing(sqlite3.connect(Path(self.kernel_path).as_uri() + "?mode=ro", uri=True,
                                         timeout=0)) as kernel:
                kernel.execute("PRAGMA trusted_schema=OFF")
                kernel.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                store = kernel.execute(
                    "SELECT store_id FROM kernel_store_identity WHERE singleton=1 AND EXISTS("
                    "SELECT 1 FROM kernel_schema_meta WHERE component='execution_kernel' AND schema_version=?)",
                    (KERNEL_STORAGE_SCHEMA_VERSION,)).fetchone()
            return store is not None and store[0] == stores[0][0]

    @staticmethod
    def _read_posix_containment(connection: sqlite3.Connection, key: tuple[str, int, int]
                               ) -> tuple[sqlite3.Row, dict[str, Any]] | None:
        if len(key[0].encode("utf-8")) > 4096:
            return None
        phase = _WORKER_TREE_CLEANUP_PHASE
        identity_phase = _POSIX_SUPERVISOR_IDENTITY_PHASE
        row = connection.execute(
            "SELECT c.*,i.evidence_json AS supervisor_identity FROM settlement_notes c "
            "JOIN settlement_notes i ON (i.execution_id,i.attempt,i.fence,i.created_at)="
            "(c.execution_id,c.attempt,c.fence,c.created_at) "
            "WHERE c.note_id=? AND c.execution_id=? AND c.attempt=? AND c.fence=? "
            "AND c.phase=? AND c.evidence_json=? AND i.note_id=? AND i.phase=? "
            "AND length(CAST(i.evidence_json AS BLOB))<=256",
            (_json([phase, *key]), *key, phase,
             _json({"state": "confirmed", "source": "posix_supervisor_containment"}),
             _json([identity_phase, *key]), identity_phase)).fetchone()
        if row is None:
            return None
        encoded = row["supervisor_identity"]
        try:
            original = json.loads(encoded)
        except (ValueError, RecursionError):
            return None
        if not _valid_linux_supervisor_identity(original) or _json(original) != encoded:
            return None
        return row, original

    def _check_posix_supervisor_gone(self, connection: sqlite3.Connection,
                                     key: tuple[str, int, int]) -> dict[str, Any] | None:
        pidfd_open = getattr(os, "pidfd_open", None)
        if pidfd_open is None:
            return None
        pair = self._read_posix_containment(connection, key)
        if pair is None:
            return None
        row, original = pair
        current = _linux_supervisor_identity(launch_id=original["launch_id"])
        if current is None or any(original[field] != current[field] for field in ("boot_id", "pid_namespace")):
            return None
        try:
            descriptor = pidfd_open(original["pid"])
        except ProcessLookupError:
            # Same boot/namespace ESRCH proves the recorded PID is absent.
            # A successful open can name a live process, a zombie, or a reused PID.
            return {**_note(row), "evidence": {"state": "confirmed", "source": _POSIX_SUPERVISOR_GONE_SOURCE}}
        except OSError:
            return None
        os.close(descriptor)
        return None

    def scan_supervisor_cleanup(self, *, after: int = 0, limit: int = 50,
                                timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Page persisted supervisor intents/registrations and latest cleanup fact.

        The cursor scans note sequence numbers, including unrelated notes. An
        unknown entry requires host investigation; this does not recover a
        process handle or authorize signaling a PID. For each exact generation,
        handler entry is reported only when its diagnostic receipt is durable;
        outcome is durable only when its settlement record is present. Neither
        fact proves cleanup or Kernel result acceptance. Volatile facts lost in
        a crash and registrations that never committed cannot be discovered.
        """
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 50:
            raise ValueError("invalid cleanup scan cursor or limit")
        with self._connection(timeout_seconds) as connection:
            rows = connection.execute(
                "SELECT sequence,phase,attempt,fence,CASE WHEN length(CAST(execution_id AS BLOB))<=4096 "
                "THEN execution_id END AS execution_id FROM settlement_notes "
                "WHERE sequence>? ORDER BY sequence LIMIT ?", (after, limit + 1)).fetchall()
            page = rows[:limit]
            entries = []
            for row in page:
                if row["phase"] not in ("supervisor_spawn_intent", "supervisor_registered"):
                    continue
                if row["execution_id"] is None:
                    entries.append({"sequence": row["sequence"], "phase": row["phase"], "identity": None,
                                    "cleanup": "unknown", "worker_tree_cleanup": "unknown", "handler_entry": "unknown", "outcome": "unknown"})
                    continue
                identity = {"execution_id": row["execution_id"], "attempt": row["attempt"], "fence": row["fence"]}
                latest = connection.execute(
                    "SELECT CASE WHEN length(CAST(evidence_json AS BLOB))<=4096 THEN evidence_json END "
                    "FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? "
                    "AND phase='process_cleanup' ORDER BY sequence DESC LIMIT 1", tuple(identity.values())).fetchone()
                state = "unknown"
                if latest is not None and latest[0] is not None:
                    try:
                        evidence = json.loads(latest[0])
                        if (type(evidence) is dict and evidence.get("state") == "confirmed"
                                and evidence.get("source") == "runtime_supervisor_reaped"):
                            state = "confirmed"
                    except (ValueError, RecursionError):
                        pass
                key = tuple(identity.values())
                tree = connection.execute(
                    "SELECT 1 FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? "
                    "AND phase='worker_tree_cleanup_observed' AND evidence_json IN (?,?) LIMIT 1",
                    (*key, _json({'state': 'confirmed', 'source': 'posix_supervisor_containment'}),
                     _json({'state': 'confirmed', 'source': 'windows_job_containment'}))).fetchone()
                entry = connection.execute(
                    "SELECT 1 FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? "
                    "AND phase='handler_entered' LIMIT 1", key).fetchone()
                outcome = connection.execute(
                    "SELECT 1 FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
                entries.append({"sequence": row["sequence"], "phase": row["phase"], "identity": identity,
                                "cleanup": state, "worker_tree_cleanup": "confirmed" if tree else "unknown",
                                "handler_entry": "observed" if entry else "unknown",
                                "outcome": "durable" if outcome else "unknown"})
            return {"registrations": entries, "cursor": page[-1]["sequence"] if page else after,
                    "has_more": len(rows) > limit}

    def inspect_supervisor_handoff(self, identity: ExecutionLease | Mapping[str, Any], *,
                                   max_bytes: int = 256 * 1024, timeout_seconds: float = _DEFAULT_TIMEOUT, _deadline_at: float | None = None, _evidence=None) -> dict[str, Any]:
        """Read exact-generation observations within the total UTF-8 JSON byte bound.

        Missing, malformed or oversized observations are unknown, not proof that
        a process, packet, or cleanup did not exist. A raw worker packet and
        supervisor disposition do not prove acceptance, outcome or cleanup.
        The host must independently verify any reconciliation decision.
        """
        key = _key(identity)
        if len(key[0].encode('utf-8')) > 4096:
            raise ValueError('execution identity exceeds its bounded limit')
        if type(max_bytes) is not int or not 1024 <= max_bytes <= 1024 * 1024:
            raise ValueError('max_bytes must be between 1024 and 1048576')
        phases = {
            'spawn_intent': ('supervisor_spawn_intent', False),
            'worker_packet': ('supervisor_outcome_observed', True),
            'supervisor_disposition': ('supervisor_disposition_observed', True),
            'worker_tree_cleanup': ('worker_tree_cleanup_observed', True),
            'supervisor_reap': ('process_cleanup', False),
        }
        result = {'identity': dict(zip(('execution_id', 'attempt', 'fence'), key)),
                  'facts': {label: {'state': 'unknown', 'reason': 'observation_not_available'}
                            for label in phases}, 'authority': 'not_established'}
        def size() -> int:
            return len(_json(result).encode('utf-8'))
        if size() > max_bytes:
            result['identity'] = None
            result['unknown_reason'] = 'identity_exceeds_byte_budget'
            return result

        def valid(label: str, evidence: dict[str, Any]) -> bool:
            if label == 'spawn_intent':
                return evidence.get('source') == 'runtime_pre_spawn' and evidence.get('cleanup') == 'unknown'
            if label == 'worker_packet':
                if evidence.get('source') != 'posix_supervisor_worker_packet' or type(evidence.get('outcome_json')) is not str:
                    return False
                parsed = json.loads(evidence['outcome_json'], parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
                return type(parsed) is dict
            if label == 'supervisor_disposition':
                if evidence.get('source') != 'posix_supervisor' or evidence.get('worker_return') not in ('timely', 'indeterminate'):
                    return False
                lease = ExecutionLease.from_dict(evidence.get('lease'))
                return (lease.execution_id, lease.attempt, lease.fence) == key
            if label == 'worker_tree_cleanup':
                return evidence.get('state') == 'confirmed' and evidence.get('source') in {
                    'posix_supervisor_containment', 'windows_job_containment'}
            return ((evidence.get('state'), evidence.get('source')) in {
                ('confirmed', 'runtime_supervisor_reaped'), ('not_invoked', 'runtime_admission_denied')})
        with self._connection(timeout_seconds, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            for label, (phase, canonical) in phases.items():
                if canonical:
                    selector = 'note_id=? AND execution_id=? AND attempt=? AND fence=? AND phase=?'
                    parameters = (_json([phase, *key]), *key, phase)
                else:
                    selector = 'execution_id=? AND attempt=? AND fence=? AND phase=?'
                    parameters = (*key, phase)
                row = connection.execute(
                    'SELECT sequence,length(CAST(evidence_json AS BLOB)) AS bytes FROM settlement_notes WHERE '
                    + selector + ' ORDER BY sequence DESC LIMIT 1', parameters).fetchone()
                if row is None and label == 'worker_tree_cleanup':
                    # Parent lifecycle outbox observations use a distinct
                    # receipt ID on both POSIX and Windows. Accept only the
                    # two exact containment facts for this invocation.
                    row = connection.execute(
                        'SELECT sequence,length(CAST(evidence_json AS BLOB)) AS bytes FROM settlement_notes '
                        'WHERE execution_id=? AND attempt=? AND fence=? AND phase=? AND evidence_json IN (?,?) '
                        'ORDER BY sequence DESC LIMIT 1',
                        (*key, phase, _json({'state': 'confirmed', 'source': 'windows_job_containment'}),
                         _json({'state': 'confirmed', 'source': 'posix_supervisor_containment'}))).fetchone()
                fact = {'state': 'unknown', 'reason': 'observation_not_available'}
                if row is not None:
                    if row['bytes'] > max_bytes:
                        fact['reason'] = 'byte_budget_exceeded'
                    else:
                        encoded = connection.execute('SELECT evidence_json FROM settlement_notes WHERE sequence=?',
                                                     (row['sequence'],)).fetchone()[0]
                        try:
                            evidence = json.loads(encoded)
                            if type(evidence) is dict and valid(label, evidence):
                                _json(evidence)
                                fact = {'state': 'observed', 'sequence': row['sequence'], 'evidence': evidence}
                            else:
                                fact['reason'] = 'invalid_observation'
                        except (ValueError, TypeError, KeyError, RecursionError):
                            fact['reason'] = 'invalid_observation'
                result['facts'][label] = fact
                if size() > max_bytes:
                    result['facts'][label] = {'state': 'unknown', 'reason': 'byte_budget_exceeded'}
        return result

    def pending(self, limit: int = 50, *, timeout_seconds: float = _DEFAULT_TIMEOUT,
                after: tuple[float, str, int, int] | None = None) -> list[dict[str, Any]]:
        """Return at most ``limit`` obligations eligible for maintenance retry."""
        if type(limit) is not int or not 1 <= limit <= 50:
            raise ValueError("limit must be an integer between 1 and 50")
        if after is not None and (type(after) is not tuple or len(after) != 4
                or type(after[0]) not in (float, int) or not math.isfinite(after[0])
                or type(after[1]) is not str or not after[1]
                or any(type(value) is not int or value < 1 for value in after[2:])):
            raise ValueError("after must be a settlement cursor")
        with self._connection(timeout_seconds) as connection:
            where = "" if after is None else "AND (created_at,execution_id,attempt,fence) > (?,?,?,?) "
            rows = connection.execute("SELECT * FROM settlement_records WHERE state IN ('pending','error') "
                + where + "ORDER BY created_at,execution_id,attempt,fence LIMIT ?",
                (() if after is None else after) + (limit,)).fetchall()
            return [_record(row) for row in rows]

    def next_pending_round_robin(self, *, timeout_seconds: float = _DEFAULT_TIMEOUT,
                                 max_record_bytes: int = _MAX_RECOVERY_RECORD_BYTES,
                                 _exclude_keys: tuple[tuple[str, int, int], ...] = ()) -> dict[str, Any] | None:
        """Advance a durable scan position, without claiming or settling work.

        Oversized rows return a bounded diagnostic and remain unresolved. JSON
        decoding happens after the cursor transaction and is bounded by the
        caller's explicit size and time budgets. Rowids are scheduling hints;
        after VACUUM renumbers rows, subsequent scans still wrap and revisit
        every remaining row. Cursor movement never settles an obligation.
        """
        deadline = time.monotonic() + _positive(timeout_seconds, "timeout_seconds")
        if type(max_record_bytes) is not int or not 1 <= max_record_bytes < (1 << 63):
            raise ValueError('max_record_bytes must be a positive bounded integer')
        excluded = frozenset(_exclude_keys) if _exclude_keys else None
        # Empty recovery polls need no cursor update. Validate the same write
        # profile without taking writer admission; a later insertion is seen
        # by the next poll, just as after an empty write transaction commits.
        query = ("SELECT rowid, length(CAST(execution_id AS BLOB)) AS id_bytes, "
                 "length(CAST(lease_json AS BLOB))+length(CAST(payload_json AS BLOB))+"
                 "length(CAST(evidence_json AS BLOB))+length(CAST(execution_id AS BLOB)) AS total_bytes "
                 "FROM settlement_records WHERE state IN ('pending','error') ")
        order = "ORDER BY rowid LIMIT 1"

        def _pick_row(conn):
            if excluded is None:
                row = conn.execute(
                    query + "AND rowid > (SELECT last_rowid FROM settlement_recovery_cursor WHERE singleton=1) " + order
                ).fetchone()
                if row is None:
                    row = conn.execute(query + order).fetchone()
                return row
            excl_query = (
                "SELECT rowid, length(CAST(execution_id AS BLOB)) AS id_bytes, "
                "CASE WHEN length(CAST(execution_id AS BLOB))<=? THEN execution_id END AS exec_id, "
                "attempt, fence, "
                "length(CAST(lease_json AS BLOB))+length(CAST(payload_json AS BLOB))+"
                "length(CAST(evidence_json AS BLOB))+length(CAST(execution_id AS BLOB)) AS total_bytes "
                "FROM settlement_records WHERE state IN ('pending','error') "
            )
            for sql, params in (
                (excl_query + "AND rowid > (SELECT last_rowid FROM settlement_recovery_cursor WHERE singleton=1) ORDER BY rowid",
                 (_MAX_RECOVERY_ID_BYTES,)),
                (excl_query + "ORDER BY rowid", (_MAX_RECOVERY_ID_BYTES,)),
            ):
                cursor = conn.execute(sql, params)
                try:
                    for candidate in cursor:
                        if candidate['id_bytes'] <= _MAX_RECOVERY_ID_BYTES and (
                                candidate['exec_id'], candidate['attempt'], candidate['fence']) in excluded:
                            continue
                        return candidate
                finally:
                    cursor.close()
            return None

        with self._connection(timeout_seconds, deadline_at=deadline,
                              _write_profile=True) as connection:
            if excluded is not None:
                if _pick_row(connection) is None:
                    return None
            elif connection.execute("SELECT 1 FROM settlement_records WHERE state IN ('pending','error') LIMIT 1").fetchone() is None:
                return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SettlementBusyError('settlement recovery read budget elapsed')
        bounded = None
        oversized = False
        oversized_result = None
        with self._connection(remaining, write=True, deadline_at=deadline) as connection:
            row = _pick_row(connection)
            if row is None:
                return None
            rowid = row['rowid']
            prev_row = connection.execute("SELECT last_rowid FROM settlement_recovery_cursor WHERE singleton=1").fetchone()
            prev_rowid = None if prev_row is None else prev_row['last_rowid']
            if rowid != prev_rowid:
                connection.execute("UPDATE settlement_recovery_cursor SET last_rowid=? WHERE singleton=1", (rowid,))
            oversized = row['total_bytes'] > max_record_bytes
            if oversized:
                identity = None
                if row['id_bytes'] <= _MAX_RECOVERY_ID_BYTES:
                    item = connection.execute('SELECT execution_id,attempt,fence FROM settlement_records WHERE rowid=?', (rowid,)).fetchone()
                    identity = {'execution_id': item[0], 'attempt': item[1], 'fence': item[2]}
                oversized_result = {'oversized': True, 'identity': identity, 'required_bytes': row['total_bytes']}
            else:
                bounded = connection.execute("SELECT * FROM settlement_records WHERE rowid=? AND state IN ('pending','error') "
                    "AND length(CAST(lease_json AS BLOB))+length(CAST(payload_json AS BLOB))+"
                    "length(CAST(evidence_json AS BLOB))+length(CAST(execution_id AS BLOB))<=?", (rowid, max_record_bytes)).fetchone()
        if oversized:
            return oversized_result
        if bounded is None:
            return None
        record = _record(bounded)
        if time.monotonic() >= deadline:
            raise SettlementBusyError('settlement recovery decoding budget elapsed')
        return record

    def pending_script_output(self, *, timeout_seconds: float = _DEFAULT_TIMEOUT) -> list[dict[str, Any]]:
        """Find one original artifact obligation, including settled executions.

        Cleanup confirmation belongs to the original outcome receipt. A result
        state or the existence of a file cannot substitute for that fact.
        Business payloads are neither loaded nor replayed by this maintenance.
        """
        with self._connection(timeout_seconds) as connection:
            row = connection.execute(
                "SELECT r.execution_id,r.attempt,r.fence, "
                "CASE WHEN length(CAST(json_extract(r.evidence_json,'$.script_output_recovery') AS BLOB))<=16384 "
                "THEN json_extract(r.evidence_json,'$.script_output_recovery') END AS marker "
                "FROM settlement_records r "
                "WHERE json_extract(r.evidence_json,'$.script_output_recovery.cleanup_confirmed')=1 "
                "AND NOT EXISTS (SELECT 1 FROM settlement_notes n WHERE "
                "n.execution_id=r.execution_id AND n.attempt=r.attempt AND n.fence=r.fence "
                "AND n.phase='script_output_saved') "
                "ORDER BY r.created_at,r.execution_id,r.attempt,r.fence LIMIT 1").fetchone()
            if row is None:
                return []
            if row["marker"] is None:
                raise SettlementBindingError("script output identity exceeds its fact bound")
            return [{"identity": {"execution_id": row["execution_id"],
                                  "attempt": row["attempt"], "fence": row["fence"]},
                     "evidence": {"script_output_recovery": json.loads(row["marker"])}}]

    def record_script_output(self, identity: ExecutionLease | Mapping[str, Any],
                             evidence: dict[str, Any], *, timeout_seconds: float = _DEFAULT_TIMEOUT) -> dict[str, Any]:
        """Retain the first bounded post-containment artifact fact exactly once."""
        key = _key(identity)
        encoded = _json(evidence)
        if len(encoded.encode("utf-8")) > 4096:
            raise ValueError("script output fact exceeds 4096 bytes")
        with self._connection(timeout_seconds, write=True) as connection:
            previous = connection.execute(
                "SELECT * FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? "
                "AND phase='script_output_saved' ORDER BY sequence LIMIT 1", key).fetchone()
            if previous is not None:
                return _note(previous)
            marker = connection.execute(
                "SELECT json_extract(evidence_json,'$.script_output_recovery.cleanup_confirmed') "
                "FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            if marker is None or marker[0] != 1:
                raise SettlementConflictError("original script containment confirmation is unavailable")
            cursor = connection.execute(
                "INSERT INTO settlement_notes(note_id,execution_id,attempt,fence,phase,evidence_json,created_at) "
                "VALUES(?,?,?,?,?,?,?)", (str(uuid4()), *key, "script_output_saved", encoded, time.time()))
            return _note(connection.execute("SELECT * FROM settlement_notes WHERE sequence=?",
                                           (cursor.lastrowid,)).fetchone())

    def inspect_script_output(self, identity: Mapping[str, Any], *,
                              timeout_seconds: float = _DEFAULT_TIMEOUT, _deadline_at: float | None = None, _evidence=None) -> dict[str, Any] | None:
        """Read one saved-output fact independently of diagnostic pagination."""
        key = _key(identity)
        with self._connection(timeout_seconds, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            row = connection.execute(
                "SELECT sequence,note_id,execution_id,attempt,fence,phase,created_at, "
                "CASE WHEN length(CAST(evidence_json AS BLOB))<=4096 THEN evidence_json END AS evidence_json "
                "FROM settlement_notes WHERE execution_id=? AND attempt=? AND fence=? "
                "AND phase='script_output_saved' ORDER BY sequence LIMIT 1", key).fetchone()
            if row is None:
                return None
            if row["evidence_json"] is None:
                raise SettlementBindingError("saved output fact exceeds its inspection bound")
            return _note(row)

    def settle(self, identity: ExecutionLease | Mapping[str, Any], state: str, evidence: Mapping[str, Any], *,
               timeout_seconds: float = _DEFAULT_TIMEOUT, expected_revision: int | None = None) -> dict[str, Any]:
        """CAS settlement facts; resolved rows permit only exact replay.

        Passing an entire returned record uses its revision as the expected
        revision. Evidence is strict JSON and retained in full, including raw
        control errors. ``error`` remains eligible for maintenance retry.
        """
        key = _key(identity)
        if state not in _STATES:
            raise ValueError("unsupported settlement state")
        if type(evidence) is not dict:
            raise TypeError("evidence must be a strict JSON object")
        encoded = _json(evidence)
        if expected_revision is None and isinstance(identity, Mapping):
            expected_revision = identity.get("revision")
        if expected_revision is not None and (type(expected_revision) is not int or expected_revision <= 0):
            raise ValueError("expected_revision must be a positive integer")
        with self._connection(timeout_seconds, write=True) as connection:
            row = connection.execute("SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            if row is None:
                raise SettlementConflictError("settlement obligation does not exist")
            if (row["state"], row["evidence_json"]) == (state, encoded):
                return _record(row)
            if row["state"] in _TERMINAL or (expected_revision is not None and row["revision"] != expected_revision):
                raise SettlementConflictError("settlement state/revision CAS differs")
            cursor = connection.execute("UPDATE settlement_records SET state=?,evidence_json=?,revision=revision+1,updated_at=? "
                "WHERE execution_id=? AND attempt=? AND fence=? AND revision=?",
                (state, encoded, time.time(), *key, row["revision"]))
            if cursor.rowcount != 1:
                raise SettlementConflictError("settlement revision CAS failed")
            return _record(connection.execute("SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone())

    def _checkpoint_handoff_record(self, key, *, timeout_seconds: float, max_bytes: int):
        with self._connection(timeout_seconds) as connection:
            size = connection.execute(
                "SELECT length(CAST(lease_json AS BLOB))+length(CAST(payload_json AS BLOB))"
                "+length(CAST(evidence_json AS BLOB)) FROM settlement_records "
                "WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
            if size is None or size[0] > max_bytes:
                return None
            return _record(connection.execute(
                "SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?",
                key).fetchone())

    def inspect(self, execution_id: str, *, timeout_seconds: float = _DEFAULT_TIMEOUT,
                limit: int = 50, max_bytes: int = 256 * 1024,
                _deadline_at: float | None = None, _evidence=None) -> list[dict[str, Any]]:
        """Bound diagnostic loading without truncating the stored obligation.

        Oversized rows return identity/state and an explicit unknown receipt.
        ``more=True`` on the last receipt signals additional generations.
        Maintenance uses ``pending`` to obtain the exact original facts.
        """
        _identifier(execution_id, "execution_id")
        if type(limit) is not int or not 1 <= limit <= 50:
            raise ValueError("limit must be an integer between 1 and 50")
        if type(max_bytes) is not int or not 1024 <= max_bytes <= 256 * 1024:
            raise ValueError("max_bytes must be between 1024 and 262144")
        identity_bytes = len(execution_id.encode("utf-8")) + 512
        if identity_bytes > max_bytes:
            raise ValueError("execution_id exceeds the settlement inspection byte budget")
        with self._connection(timeout_seconds, deadline_at=_deadline_at, _evidence=_evidence) as connection:
            rows = connection.execute("SELECT execution_id,attempt,fence,state,revision, "
                "length(CAST(lease_json AS BLOB))+length(CAST(payload_json AS BLOB))+length(CAST(evidence_json AS BLOB)) AS bytes "
                "FROM settlement_records WHERE execution_id=? ORDER BY attempt,fence LIMIT ?", (execution_id, limit + 1)).fetchall()
            report: list[dict[str, Any]] = []
            remaining = max_bytes
            for row in rows[:limit]:
                if identity_bytes > remaining:
                    report[-1].update(more=True, unknown_reason="settlement_inspection_byte_limit")
                    break
                key = (row["execution_id"], row["attempt"], row["fence"])
                # Reserve space for receipt keys/timestamps and UTF-8 identity.
                needed = row["bytes"] + len(execution_id.encode("utf-8")) + 1024
                if needed > remaining:
                    report.append({"identity": dict(zip(("execution_id", "attempt", "fence"), key)),
                        "state": row["state"], "revision": row["revision"], "truncated": True,
                        "unknown_reason": "settlement_inspection_byte_limit"})
                    remaining -= identity_bytes
                else:
                    full = connection.execute("SELECT * FROM settlement_records WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
                    report.append(_record(full))
                    remaining -= needed
            if len(rows) > limit:
                report[-1]["more"] = True
            return report


def merge_script_output(report: dict[str, Any], fact: dict[str, Any]) -> None:
    """Merge a persisted saved-byte floor without adding duplicate counters.

    File size proves retained bytes. It does not prove when those bytes were
    emitted, that telemetry flushed, or that any material progress occurred.
    Collector timestamps continue to describe only their captured activity.
    """
    evidence = fact["evidence"]
    for stream in ("stdout", "stderr"):
        saved = evidence.get("streams", {}).get(stream, {})
        output = report.setdefault("output", {}).setdefault(stream, {})
        count = saved.get("saved_bytes")
        if type(count) is not int or count < 0:
            output["saved_output_unknown_reason"] = saved.get("unknown_reason", "artifact_fact_unavailable")
            report["complete"] = False
            continue
        metric = report.setdefault("metrics", {}).setdefault(
            stream + "_bytes", {"count": 0, "first_at": None, "last_at": None})
        collected_count = metric["count"]
        metric["count"] = max(collected_count, count)
        output.update(known=True, first_missing=metric.get("first_at") is None,
                      saved_bytes=count, saved_at=evidence.get("sampled_at"),
                      saved_path=saved.get("path"), count_basis="max_collected_and_saved_bytes")
        if count > collected_count:
            output["emission_timing_complete"] = False
            report["complete"] = False
            report.setdefault("unknown_reason", "script_output_timing_incomplete")
    report["script_output_fact"] = {"note_id": fact["note_id"],
        "identity": fact["identity"], "source": evidence.get("source"),
        "cleanup_confirmed": evidence.get("cleanup_confirmed"),
        "persisted_at": fact["created_at"]}


def merge_diagnostic_notes(report: dict[str, Any], notes: dict[str, Any], *,
                           process_freshness: float) -> None:
    """Merge persisted observation facts without changing Kernel authority."""
    report["diagnostics"] = notes
    if not notes["complete"] or notes["has_more"]:
        report.update(complete=False, unknown_reason="diagnostic_query_incomplete")
    identity = report.get("identity") or report.get("execution") or {}
    for note in notes["notes"]:
        if (note["identity"]["attempt"], note["identity"]["fence"]) != (
                identity.get("attempt"), identity.get("fence")):
            continue
        evidence = note.get("evidence") or {}
        captured_at = evidence.get("captured_at", evidence.get("observed_at", note["created_at"]))
        phases = report.setdefault("phases", [])
        if not any(item.get("phase") == note.get("phase") for item in phases):
            phases.append({**note["identity"], "phase": note["phase"],
                "captured_at": captured_at,
                "persisted_at": note["created_at"], "details": evidence,
                "diagnostic_note_id": note["note_id"]})
        if evidence.get("telemetry_incomplete") is True:
            report.update(complete=False, unknown_reason="telemetry_collection_incomplete")
        if note.get("phase") == "handler_entered" and evidence.get("worker_pid") is not None:
            processes = report.setdefault("processes", [])
            if not any(item.get("process_id") == "worker" for item in processes):
                age = time.time() - captured_at
                fresh = 0 <= age <= process_freshness
                processes.append({**note["identity"], "process_id": "worker", "role": "worker",
                    "state": "alive" if fresh else "unknown", "last_observed_state": "alive",
                    "observed_at": captured_at,
                    "persisted_at": note["created_at"], "registration": {"pid": evidence["worker_pid"],
                    "birth_identity": evidence.get("birth_identity"), "namespace": evidence.get("namespace"),
                    "source": "worker_self_report"}, "evidence": evidence.get("process_evidence", {}),
                    "unknown_reason": None if fresh else "process_observation_stale"})
        if note.get("phase") == "process_cleanup" and evidence.get("state") == "confirmed":
            for process in report.get("processes", []):
                if process.get("process_id") == "worker":
                    process.update(state="exited", last_observed_state="exited", observed_at=captured_at,
                        persisted_at=note["created_at"],
                        evidence={"source": "runtime_supervisor_reaped", "cleanup": "confirmed",
                        "diagnostic_note_id": note["note_id"]}, unknown_reason=None)


_BASE_SJ_RETIRED_WATERMARK = SettlementJournal._kernel_retired_watermark


class _IntentOperationEvidence:
    def __init__(self):
        self._clean = True
        self.commit_uncertain = False
        self.children = []
        self.kernel_identity = None

    @property
    def clean(self):
        return self._clean and all(child.clean for child in self.children)

    @clean.setter
    def clean(self, value):
        self._clean = value


class SettlementIntentActivation:
    """Continuous v6/v7 journal participation for bounded activated operations.

    Only explicitly exposed intent, proof, diagnostic, and lifecycle operations are supported.
    The path must be managed by
    cooperating SDK maintenance; arbitrary external replacement is unsupported.
    Forking while this owner or an operation exists is unsupported. A child
    must not use the inherited owner, connection, or participant.

    Deadlines are absolute values from this process's ``time.monotonic()``.
    An operation with unconfirmed cleanup or commit retains an unknown owner.
    Close waits only until its deadline for an already-started release worker,
    but Python thread startup and operating-system calls are not hard-bounded.
    Interpreter shutdown does not confirm the daemon worker's physical close.
    An asynchronous exception at a lock-acquisition boundary may leave lock
    ownership unconfirmed; arbitrary signal interruption is not fork or
    lock-acquisition safety, and can make this retained owner unavailable.
    """

    def __init__(self):
        raise TypeError('use SettlementIntentActivation.open')

    @staticmethod
    def _remaining(deadline_at: float) -> float:
        if isinstance(deadline_at, bool) or not isinstance(deadline_at, (int, float)) or not math.isfinite(deadline_at):
            raise ValueError('deadline_at must be a finite monotonic deadline')
        remaining = deadline_at - time.monotonic()
        if remaining <= 0:
            raise SettlementBusyError('settlement journal operation budget elapsed')
        return remaining

    def _check_process(self):
        if os.getpid() != self._pid:
            raise SettlementBindingError('journal activation belongs to another process')

    @classmethod
    def open(cls, path: str | Path, *, source_id: str, kernel_path: str | Path,
             kernel_store_id: str, journal_incarnation_id: str,
             deadline_at: float, _version: int = 6, _owner_observer=None) -> SettlementIntentActivation:
        cls._remaining(deadline_at)
        owner = object.__new__(cls)
        owner._pid = os.getpid()
        owner._condition = threading.Condition()
        owner._state = 'unknown'
        owner._tickets = set()
        owner._release_started = False
        owner._release_error = None
        owner._participant = None
        owner._journal = None
        # Set only after this exact activation has validated the on-disk
        # schema and physical identity. This is owner provenance, not a
        # substitute for the per-operation binding and lifecycle checks.
        owner._validated_version = None
        participant_entered = False
        evidence = _IntentOperationEvidence()
        # This registry also retains acquisition interrupted before returning.
        _INTENT_ACTIVATIONS.add(owner)
        try:
            # A coordinator must own the exact object before acquisition can
            # become ambiguous, including when __enter__ never returns.
            if _owner_observer is not None:
                _owner_observer(owner)
            journal = SettlementJournal.__new__(SettlementJournal)
            journal._bind(path, source_id=source_id, kernel_path=kernel_path)
            journal._delivery_enabled = _version in (7, 8)
            journal._bounded_intent_id(journal.path, 'journal_path')
            journal._intent_binding = (journal._bounded_intent_id(kernel_store_id, 'kernel_store_id'),
                journal._bounded_intent_id(source_id, 'runtime_source_id'), journal.path,
                journal._bounded_intent_id(journal_incarnation_id, 'journal_incarnation_id'))
            owner._journal = journal
            owner._participant = storage_participant(journal.path, timeout=cls._remaining(deadline_at))
            owner._participant.__enter__()
            participant_entered = True
            owner._check_process()
            cls._remaining(deadline_at)
            opened = os.lstat(journal.path)
            if not stat.S_ISREG(opened.st_mode) or not opened.st_ino:
                raise SettlementBindingError('journal physical identity is unavailable')
            journal._legacy_identity = (opened.st_dev, opened.st_ino)
            with journal._connection(cls._remaining(deadline_at), deadline_at=deadline_at, _evidence=evidence) as connection:
                if journal._validate(connection) != _version:
                    raise SettlementBindingError('journal version differs from activation')
            current = os.lstat(journal.path)
            if (current.st_dev, current.st_ino) != journal._legacy_identity:
                raise SettlementBindingError('journal physical identity changed during activation')
            cls._remaining(deadline_at)
            owner._check_process()
            owner._validated_version = _version
            owner._state = 'open'
            return owner
        except BaseException as error:
            if owner._participant is None:
                owner._state = 'closed'
                _INTENT_ACTIVATIONS.discard(owner)
            elif participant_entered and evidence.clean and not evidence.commit_uncertain:
                # Release only after the inner operation has confirmed its
                # physical close. Failed or interrupted release stays owned.
                try:
                    with owner._condition:
                        owner._state = 'closing'
                        owner._start_release_locked()
                    owner.close(deadline_at=deadline_at)
                except BaseException as cleanup:
                    try:
                        error.add_note('activation cleanup remains unconfirmed: ' + repr(cleanup))
                    except Exception:
                        pass
            else:
                owner._state = 'unknown'
            raise

    @classmethod
    def open_delivery(cls, path: str | Path, *, source_id: str, kernel_path: str | Path,
                      kernel_store_id: str, journal_incarnation_id: str,
                      deadline_at: float, _owner_observer=None) -> SettlementIntentActivation:
        """Activate an existing v7 proof journal without creating it."""
        return cls.open(path, source_id=source_id, kernel_path=kernel_path,
                        kernel_store_id=kernel_store_id, journal_incarnation_id=journal_incarnation_id,
                        deadline_at=deadline_at, _version=7, _owner_observer=_owner_observer)

    @classmethod
    def open_provenance_delivery(cls, path: str | Path, *, source_id: str, kernel_path: str | Path,
                                 kernel_store_id: str, journal_incarnation_id: str,
                                 deadline_at: float, _owner_observer=None) -> SettlementIntentActivation:
        """Activate an existing v8 journal; never upgrade or create it."""
        return cls.open(path, source_id=source_id, kernel_path=kernel_path,
                        kernel_store_id=kernel_store_id, journal_incarnation_id=journal_incarnation_id,
                        deadline_at=deadline_at, _version=8, _owner_observer=_owner_observer)

    @property
    def state(self) -> str:
        self._check_process()
        with self._condition:
            return self._state

    def _acquire_runtime_ticket(self, ticket, *, deadline_at: float):
        """Keep this exact activation participating while a Runtime owns it."""
        self._check_process()
        try:
            if not self._condition.acquire(timeout=self._remaining(deadline_at)):
                raise SettlementBusyError('settlement Runtime admission timed out')
            self._remaining(deadline_at)
            if self._state != 'open' or self._validated_version != 8:
                raise SettlementBusyError('v8 activation is not open')
            self._tickets.add(ticket)
        finally:
            if self._condition._is_owned():
                self._condition.release()

    def _release_runtime_ticket(self, ticket, *, deadline_at: float):
        self._check_process()
        try:
            if not self._condition.acquire(timeout=self._remaining(deadline_at)):
                raise SettlementBusyError('settlement activation release timed out')
            self._tickets.discard(ticket)
            self._condition.notify_all()
        finally:
            if self._condition._is_owned():
                self._condition.release()

    def _operation(self, operation: str, deadline_at: float, *args, **kwargs):
        self._check_process()
        evidence = _IntentOperationEvidence()
        ticket = object()
        try:
            remaining = self._remaining(deadline_at)
            acquired = False
            try:
                acquired = self._condition.acquire(timeout=remaining)
                if not acquired:
                    raise SettlementBusyError('settlement activation admission timed out')
                self._check_process()
                self._remaining(deadline_at)
                if self._state != 'open':
                    raise SettlementBusyError('settlement activation is not open')
                self._tickets.add(ticket)
            finally:
                if acquired:
                    self._condition.release()
            remaining = self._remaining(deadline_at)
            result = getattr(self._journal, operation)(*args, timeout_seconds=remaining,
                                                       _deadline_at=deadline_at, _evidence=evidence, **kwargs)
            self._check_process()
            self._remaining(deadline_at)
            return result
        finally:
            if ticket in self._tickets:
                with self._condition:
                    if not evidence.clean or evidence.commit_uncertain:
                        self._state = 'unknown'
                    self._tickets.remove(ticket)
                    self._condition.notify_all()

    def lifecycle_note(self, identity, phase: str, evidence: dict[str, Any], *, store_id: str,
                       outbox_sequence: int, deadline_at: float, legacy_note_id: str | None = None):
        return self._operation('lifecycle_note', deadline_at, identity, phase, evidence,
                               store_id=store_id, outbox_sequence=outbox_sequence,
                               legacy_note_id=legacy_note_id)

    def lifecycle_note_batch(self, events, *, deadline_at: float):
        return self._operation('lifecycle_note_batch', deadline_at, events)

    def lifecycle_receipt_committed(self, identity, phase: str, evidence: dict[str, Any], *,
                                    store_id: str, outbox_sequence: int, deadline_at: float):
        return self._operation('lifecycle_receipt_committed', deadline_at, identity, phase, evidence,
                               store_id=store_id, outbox_sequence=outbox_sequence)

    def note(self, identity, phase: str, evidence: dict[str, Any], *, deadline_at: float,
             note_id: str):
        # The caller retains the identity even if acknowledgement is lost.
        self._remaining(deadline_at)
        _activated_identifier(note_id, 'note_id')
        return self._operation('note', deadline_at, identity, phase, evidence, note_id=note_id)

    def inspect_notes(self, execution_id: str, *, deadline_at: float, after: int = 0,
                      limit: int = 50, max_bytes: int = 256 * 1024):
        return self._operation('inspect_notes', deadline_at, execution_id, after=after,
                               limit=limit, max_bytes=max_bytes)

    def inspect(self, execution_id: str, *, deadline_at: float, limit: int = 50,
                max_bytes: int = 256 * 1024):
        return self._operation('inspect', deadline_at, execution_id, limit=limit, max_bytes=max_bytes)

    def inspect_supervisor_handoff(self, identity, *, deadline_at: float, max_bytes: int = 256 * 1024):
        return self._operation('inspect_supervisor_handoff', deadline_at, identity, max_bytes=max_bytes)

    def inspect_script_output(self, identity, *, deadline_at: float):
        return self._operation('inspect_script_output', deadline_at, identity)

    def record_preentry_intent(self, intent_id: str, lease: ExecutionLease, *, deadline_at: float):
        return self._operation('record_preentry_intent', deadline_at, intent_id, lease)

    def inspect_preentry_intent(self, intent_id: str, *, deadline_at: float,
                                max_bytes: int = _MAX_RECOVERY_RECORD_BYTES):
        return self._operation('inspect_preentry_intent', deadline_at, intent_id, max_bytes=max_bytes)

    def inspect_legacy_provenance(self, identity, *, deadline_at: float,
                                  max_bytes: int = _MAX_RECOVERY_RECORD_BYTES):
        return self._operation('_inspect_legacy_provenance', deadline_at, identity, max_bytes=max_bytes)

    def next_copied_legacy(self, *, deadline_at: float, after_rowid: int | None = None,
                           max_bytes: int = _MAX_RECOVERY_RECORD_BYTES):
        """Return one copied candidate; its cursor is a transient scheduling hint.

        Only ``original`` supplies copied evidence. A handoff flag marks
        terminal and recovery-required states for independent verification;
        neither those states nor this scan proves Kernel completion.
        """
        return self._operation('_next_copied_legacy', deadline_at, after_rowid=after_rowid, max_bytes=max_bytes)

    def settle_copied_legacy(self, original, state, evidence, *, expected_revision: int, deadline_at: float):
        """CAS diagnostic state after matching the complete immutable copy.

        This method does not authenticate or authorize a Kernel completion.
        """
        return self._operation('_settle_copied_legacy', deadline_at, original, state, evidence,
                               expected_revision=expected_revision)

    def reconcile_committed_delivery(self, kernel, intent_id: str, *, deadline_at: float,
                                   _authority: dict[str, Any] | None = None):
        if not self._journal._delivery_enabled:
            raise SettlementBindingError('delivery proofs require a v7 activation')
        kwargs = {'write': True}
        if _authority is not None:
            kwargs['_authority'] = _authority
        return self._operation('_committed_delivery_proof', deadline_at, kernel, intent_id, **kwargs)

    def inspect_committed_delivery(self, kernel, intent_id: str, *, deadline_at: float,
                                 _authority: dict[str, Any] | None = None):
        if not self._journal._delivery_enabled:
            raise SettlementBindingError('delivery proofs require a v7 activation')
        kwargs = {'write': False}
        if _authority is not None:
            kwargs['_authority'] = _authority
        return self._operation('_committed_delivery_proof', deadline_at, kernel, intent_id, **kwargs)

    def _release_participant(self):
        try:
            self._participant.__exit__(None, None, None)
            with self._condition:
                if self._state == 'closing':
                    self._participant = None
                    _INTENT_ACTIVATIONS.discard(self)
                    self._state = 'closed'
                self._condition.notify_all()
        except BaseException as error:
            with self._condition:
                _INTENT_ACTIVATIONS.add(self)
                self._release_error = error
                self._state = 'unknown'
                self._condition.notify_all()

    def _start_release_locked(self):
        if self._release_started:
            return
        try:
            self._release_started = True
            worker = threading.Thread(target=self._release_participant, daemon=True)
            worker.start()
        except BaseException:
            # Thread start may have taken effect before interruption.
            self._state = 'unknown'
            raise

    def close(self, *, deadline_at: float) -> None:
        self._check_process()
        remaining = self._remaining(deadline_at)
        acquired = False
        try:
            acquired = self._condition.acquire(timeout=remaining)
            if not acquired:
                raise SettlementBusyError('settlement activation close admission timed out')
            self._check_process()
            if self._state == 'closed':
                return
            if self._state == 'unknown':
                raise SettlementBusyError('settlement activation close outcome is unknown')
            self._state = 'closing'
            while self._tickets:
                self._condition.wait(timeout=self._remaining(deadline_at))
            if self._state == 'unknown':
                raise SettlementBusyError('settlement activation operation outcome is unknown')
            self._remaining(deadline_at)
            if not self._release_started:
                # The worker keeps this exact owner alive if physical close
                # blocks beyond the caller's original deadline.
                self._start_release_locked()
            while self._state == 'closing':
                self._condition.wait(timeout=self._remaining(deadline_at))
            if self._state != 'closed':
                raise SettlementBusyError('settlement activation close outcome is unknown') from self._release_error
        finally:
            if acquired:
                self._condition.release()
