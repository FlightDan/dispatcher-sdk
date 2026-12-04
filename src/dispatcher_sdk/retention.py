"""Conservative, single-store retention planning and application.

The planner is read-only and bounded.  The applier treats its input as an
untrusted proposal: under an exclusive maintenance lease and one SQLite write
transaction it recomputes the complete plan before deleting anything.
"""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Sequence

from .content import (CONTENT_PREFIX, ContentIntegrityError, decode_value,
                      MAX_DEPTH, MAX_LOGICAL_BYTES, _Decoder, _object_digest)
from .durability import sync_wal_boundary
from .execution_kernel._sqlite_schema import existing_table_names
from .maintenance import Lease, storage_participant
from .orchestrator.store import ORCHESTRATOR_SCHEMA_VERSION, SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS


class RetentionError(RuntimeError):
    """A retention plan is invalid, unsafe, stale, or cannot be applied."""


class IncompleteRetentionPlan(RetentionError):
    """The bounded scan did not establish a complete deletion set."""


class StaleRetentionPlan(RetentionError):
    """The store changed after the plan was produced."""


DEFAULT_BYTE_LIMIT = 64 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class RetentionPolicy:
    """Count-based retention for orchestrator history, events, and receipt pins."""

    history_revisions: int | None = None
    decision_events: int | None = None
    command_receipts: int | None = None
    observation_events: int | None = None

    def __post_init__(self) -> None:
        for name, value in (
            ("history_revisions", self.history_revisions),
            ("decision_events", self.decision_events),
            ("command_receipts", self.command_receipts),
            ("observation_events", self.observation_events),
        ):
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError(f"{name} must be a nonnegative integer or None")

    def to_dict(self) -> dict[str, int | None]:
        data: dict[str, int | None] = {
            "history_revisions": self.history_revisions,
            "decision_events": self.decision_events,
        }
        if self.command_receipts is not None:
            data["command_receipts"] = self.command_receipts
        if self.observation_events is not None:
            data["observation_events"] = self.observation_events
        return data

    @classmethod
    def sliding_window(
        cls,
        *,
        history_revisions: int = 32,
        decision_events: int = 128,
        command_receipts: int = 256,
        observation_events: int = 256,
    ) -> RetentionPolicy:
        """Recommended opt-in sliding-window retention preset for long-lived runs."""
        return cls(
            history_revisions=history_revisions,
            decision_events=decision_events,
            command_receipts=command_receipts,
            observation_events=observation_events,
        )


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False)


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


class _BudgetExceeded(Exception):
    def __init__(self, table: str) -> None:
        self.table = table


class _Scanner:
    def __init__(self, connection: sqlite3.Connection, limit: int | None,
                 byte_limit: int | None = DEFAULT_BYTE_LIMIT) -> None:
        self.connection = connection
        self.limit = limit
        self.used = 0
        self.bytes_used = 0
        self.byte_limit = byte_limit

    def rows(self, sql: str, parameters: tuple[Any, ...], table: str) -> list[sqlite3.Row]:
        remaining = None if self.limit is None else (self.limit - self.used)
        description = self.connection.execute(sql + " LIMIT 0", parameters).description
        columns = ['"' + item[0].replace('"', '""') + '"' for item in description]
        size = " + ".join(
            f"CASE WHEN typeof({column}) IN ('text','blob') "
            f"THEN length(CAST({column} AS BLOB)) ELSE 8 END" for column in columns)
        if self.byte_limit is None and remaining is None:
            query = f"SELECT {','.join(columns)}, ({size}) AS _sdk_scan_bytes FROM ({sql})"
            rows = []
            for row in self.connection.execute(query, parameters):
                self.bytes_used += int(row[-1])
                self.used += 1
                rows.append(row)
            return rows
        available = (None if self.byte_limit is None else self.byte_limit - self.bytes_used)
        if available is None:
            selections = [f"{column} AS {column}" for column in columns]
        else:
            # Oversized records are measured in SQLite but their bodies are never
            # transferred to Python. Stream rows; do not materialize LIMIT rows first.
            selections = [f"CASE WHEN ({size}) <= {available} THEN {column} ELSE NULL END AS {column}"
                          for column in columns]
        limit_clause = "" if remaining is None else " LIMIT ?"
        query_params = (*parameters, remaining + 1) if remaining is not None else parameters
        query = f"SELECT {','.join(selections)}, ({size}) AS _sdk_scan_bytes FROM ({sql}){limit_clause}"
        rows = []
        for row in self.connection.execute(query, query_params):
            if remaining is not None and len(rows) >= remaining:
                raise _BudgetExceeded(table)
            if self.byte_limit is not None and row[-1] > self.byte_limit - self.bytes_used:
                raise _BudgetExceeded(f"{table} ({self.byte_limit} stored-payload byte budget)")
            self.bytes_used += row[-1]
            self.used += 1
            rows.append(row)
        return rows


_REQUIRED_COLUMNS = {
    "sdk_runs": {"run_id", "revision", "state"},
    "sdk_run_revisions": {"run_id", "revision"},
    "sdk_run_items": {"run_id", "section", "item_key", "value"},
    "sdk_run_history": {"run_id", "section", "item_key", "revision", "value"},
    "sdk_commands": {"run_id", "command_id", "digest", "response"},
    "sdk_events": {"sequence", "run_id", "revision", "kind", "payload"},
    "sdk_subscriptions": {"run_id", "name", "cursor"},
    "sdk_recoveries": {"decision", "application_state", "manifest"},
    "sdk_content_objects": {"digest", "encoded", "logical_bytes"},
    "sdk_storage_identity": {"singleton", "store_id", "incarnation"},
    "sdk_storage_clock": {"singleton", "mutation"},
    "sdk_event_watermarks": {"run_id", "high_water", "expired_through"},
    "sdk_expired_revisions": {"run_id", "revision"},
    "sdk_disposed_runs": {"run_id", "tombstone", "authentication"},
    "sdk_maintenance_receipts": {"operation_id", "plan_digest", "result"},
}


def _validate_schema(connection: sqlite3.Connection) -> int:
    from .orchestrator.engine import Orchestrator
    try:
        Orchestrator.__new__(Orchestrator)._validate_existing_store(connection)
    except (ValueError, RuntimeError, sqlite3.DatabaseError) as error:
        raise RetentionError("retention requires the exact supported schema and trigger bodies") from error
    try:
        marker = connection.execute(
            "SELECT component,version FROM sdk_schema_meta"
        ).fetchall()
    except sqlite3.DatabaseError as error:
        raise RetentionError("database is not a supported orchestrator store") from error
    if (len(marker) != 1 or marker[0][0] != "orchestrator"
            or marker[0][1] not in SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS):
        raise RetentionError(
            f"retention requires orchestrator schema version in {SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS}"
        )
    schema_version = int(marker[0][1])
    tables = {str(row[0]) for row in connection.execute(
        "SELECT name FROM sqlite_schema WHERE type='table'"
    )}
    missing = sorted(set(_REQUIRED_COLUMNS) - tables)
    if missing:
        raise RetentionError(f"retention schema is missing tables: {', '.join(missing)}")
    for table, required in _REQUIRED_COLUMNS.items():
        escaped = table.replace('"', '""')
        actual = {str(row[1]) for row in connection.execute(f'PRAGMA table_info("{escaped}")')}
        absent = required - actual
        if absent:
            raise RetentionError(
                f"retention schema table {table} is missing columns: {', '.join(sorted(absent))}"
            )
    trigger_names = {str(row[0]) for row in connection.execute(
        "SELECT name FROM sqlite_schema WHERE type='trigger'"
    )}
    for table in _REQUIRED_COLUMNS:
        if table == "sdk_storage_clock":
            continue
        for action in ("insert", "update", "delete"):
            if f"{table}_track_{action}" not in trigger_names:
                raise RetentionError(
                    f"retention requires the mutation trigger {table}_track_{action}"
                )
    return schema_version


def _token(connection: sqlite3.Connection) -> dict[str, Any]:
    identities = connection.execute(
        "SELECT store_id,incarnation FROM sdk_storage_identity WHERE singleton=1"
    ).fetchall()
    clocks = connection.execute(
        "SELECT mutation FROM sdk_storage_clock WHERE singleton=1"
    ).fetchall()
    if len(identities) != 1 or len(clocks) != 1 or type(clocks[0][0]) is not int:
        raise RetentionError("storage identity or mutation clock is invalid")
    return {
        "store_id": str(identities[0][0]),
        "incarnation": str(identities[0][1]),
        "mutation": int(clocks[0][0]),
    }


def _read_only(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)
    try:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
    except BaseException:
        connection.close()
        raise
    return connection


def _parse_receipt(response: Any) -> tuple[str, int]:
    if type(response) is not str:
        raise RetentionError("command receipt response is not stored as text")
    try:
        value = json.loads(response)
    except (TypeError, ValueError) as error:
        raise RetentionError("command receipt response is not valid JSON") from error
    if (type(value) is not dict or set(value) != {"run_id", "revision"}
            or type(value["run_id"]) is not str or not value["run_id"]
            or type(value["revision"]) is not int or value["revision"] < 0):
        raise RetentionError("command receipt response has an invalid revision reference")
    return value["run_id"], value["revision"]


def _finish_plan(plan: dict[str, Any]) -> dict[str, Any]:
    operation_seed = _digest(plan)
    plan["operation_id"] = f"retention-{operation_seed[:32]}"
    plan["plan_digest"] = _digest(plan)
    return plan


def _blocked_plan(
    path: Path,
    run_id: str,
    policy: RetentionPolicy,
    scan_limit: int | None,
    token: dict[str, Any],
    rows_scanned: int,
    message: str,
    *,
    schema_version: int = ORCHESTRATOR_SCHEMA_VERSION,
) -> dict[str, Any]:
    return _finish_plan({
        "format_version": 1,
        "path": str(path),
        "run_id": run_id,
        "schema_version": schema_version,
        "policy": policy.to_dict(),
        "policy_digest": _digest(policy.to_dict()),
        "scan": {"limit": 0 if scan_limit is None else scan_limit, "rows_scanned": rows_scanned, "complete": False},
        "token": token,
        "applicable": False,
        "blockers": [message],
        "candidates": {"history": [], "revisions": [], "events": [], "commands": [], "content_objects": []},
        "protected": {
            "revisions": [], "history": [], "events": [], "content_objects": [],
            "disposed_runs": [],
        },
        "limitations": [
            "Command receipts without command_receipts policy remain pinned until expired under explicit RetentionPolicy.",
            "This plan covers one orchestrator store only; cross-store physical pruning uses prune_storage_lifecycle.",
        ],
    })


def _node_depth(node: Any, child_refs: list[tuple[str, int]]) -> int:
    """Measure local logical depth while populating direct child references."""
    if not isinstance(node, list) or not node:
        raise ContentIntegrityError("invalid content AST")
    tag = node[0]
    if tag == "ref":
        if (
            len(node) != 3
            or type(node[1]) is not str
            or len(node[1]) != 64
            or type(node[2]) is not int
            or not 0 <= node[2] <= MAX_LOGICAL_BYTES
        ):
            raise ContentIntegrityError("invalid content reference")
        child_refs.append((node[1], node[2]))
        return 0
    if tag in {"null", "bool", "int", "float", "string"}:
        return 0
    if tag == "list":
        if not node[1]:
            return 1
        h = 1 + max(_node_depth(c, child_refs) for c in node[1])
    elif tag == "dict":
        if not node[1]:
            return 1
        h = 1 + max(_node_depth(pair[1], child_refs) for pair in node[1])
    elif tag in {"list_chunks", "dict_chunks"}:
        if len(node) != 2 or not isinstance(node[1], list) or not node[1]:
            raise ContentIntegrityError("invalid chunked content AST")
        h = max(_node_depth(c, child_refs) for c in node[1])
    else:
        raise ContentIntegrityError(f"unsupported content node tag {tag!r}")
    if h > MAX_DEPTH:
        raise ContentIntegrityError("content exceeds maximum logical depth")
    return h


def _extract_event_ast_app_refs(
    node: Any,
    validator: _Decoder,
    refs: list[tuple[str, int]],
    ref_string_digests: set[str] | None = None,
) -> None:
    """Inspect a parsed sdk-content-v1 AST of an event payload for _sdk_application_state_ref."""
    stack: list[Any] = [node]
    while stack:
        cur = stack.pop()
        if not isinstance(cur, list) or not cur:
            continue
        tag = cur[0]
        if tag == "dict":
            for entry in cur[1]:
                if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                    continue
                k, v = entry
                if k == "_sdk_application_state_ref" and isinstance(v, list) and v:
                    if v[0] == "string" and isinstance(v[1], str) and v[1].startswith(CONTENT_PREFIX):
                        sub = validator.parse(v[1][len(CONTENT_PREFIX):], "event application_state ref")
                        if validator.measure(sub) > MAX_LOGICAL_BYTES:
                            raise ContentIntegrityError("content exceeds logical byte bound")
                        _node_depth(sub, refs)
                    elif v[0] == "ref" and len(v) == 3 and type(v[1]) is str:
                        if ref_string_digests is not None:
                            ref_string_digests.add(v[1])
                stack.append(v)
        elif tag in ("list", "list_chunks", "dict_chunks"):
            stack.extend(cur[1])


def _extract_root_refs(
    connection: sqlite3.Connection,
    raw: str,
    validator: _Decoder,
    *,
    is_event_payload: bool = False,
    ref_string_digests: set[str] | None = None,
) -> list[tuple[str, int]]:
    if raw.startswith(CONTENT_PREFIX):
        node = validator.parse(raw[len(CONTENT_PREFIX):], "content root")
        if validator.measure(node) > MAX_LOGICAL_BYTES:
            raise ContentIntegrityError("content exceeds logical byte bound")
        refs: list[tuple[str, int]] = []
        _node_depth(node, refs)
        if is_event_payload and "_sdk_application_state_ref" in raw:
            _extract_event_ast_app_refs(node, validator, refs, ref_string_digests)
        return refs
    if is_event_payload and CONTENT_PREFIX in raw:
        try:
            decoded = json.loads(raw)
        except (TypeError, ValueError):
            decoded = None
        if isinstance(decoded, (dict, list)):
            refs = []
            stack: list[Any] = [decoded]
            while stack:
                cur = stack.pop()
                if isinstance(cur, dict):
                    for k, v in cur.items():
                        if k == "_sdk_application_state_ref" and isinstance(v, str) and v.startswith(CONTENT_PREFIX):
                            refs.extend(_extract_root_refs(connection, v, validator, is_event_payload=False))
                        elif isinstance(v, (dict, list)):
                            stack.append(v)
                elif isinstance(cur, list):
                    stack.extend(x for x in cur if isinstance(x, (dict, list)))
            if refs:
                return refs
    # Fallback validate legacy inline records do not hide refs
    if CONTENT_PREFIX in raw:
        decode_value(connection, raw)
    return []


def _check_text_columns(connection: sqlite3.Connection) -> bool:
    for sql in (
        "SELECT 1 FROM sdk_run_history WHERE typeof(value)!='text' LIMIT 1",
        "SELECT 1 FROM sdk_run_items WHERE typeof(value)!='text' LIMIT 1",
        "SELECT 1 FROM sdk_events WHERE typeof(payload)!='text' LIMIT 1",
        "SELECT 1 FROM sdk_recoveries WHERE typeof(decision)!='text' OR typeof(manifest)!='text' "
        "OR (application_state IS NOT NULL AND typeof(application_state)!='text') LIMIT 1",
    ):
        if connection.execute(sql).fetchone() is not None:
            return False
    return True


def _scan_content_reachability(
    connection: sqlite3.Connection,
    scanner: _Scanner,
    candidate_history_keys: set[tuple[str, str, str, int]],
    candidate_event_sequences: set[int],
) -> tuple[dict[str, tuple[int, int]], set[str]]:
    """Validate sdk_content_objects DAG and compute reachable digests excluding candidate deletions."""
    meta: dict[str, tuple[int, int]] = {}
    edges: dict[str, tuple[tuple[str, int], ...]] = {}
    local_heights: dict[str, int] = {}
    app_state_ref_digests: set[str] = set()
    app_ref_object_digests: set[str] = set()
    prefix_string_digests: set[str] = set()
    validator = _Decoder(connection, MAX_LOGICAL_BYTES, MAX_DEPTH)

    for row in connection.execute(
        "SELECT digest,encoded,logical_bytes FROM sdk_content_objects ORDER BY digest"
    ):
        digest_val, encoded, logical_bytes = row[0], row[1], row[2]
        if type(digest_val) is not str or type(encoded) is not str or type(logical_bytes) is not int:
            raise ContentIntegrityError("content object has invalid stored types")
        encoded_bytes = len(encoded.encode("utf-8"))
        if scanner.limit is not None and scanner.used >= scanner.limit:
            raise _BudgetExceeded("sdk_content_objects")
        row_cost = len(digest_val.encode("utf-8")) + encoded_bytes + 8
        if scanner.byte_limit is not None and row_cost > scanner.byte_limit - scanner.bytes_used:
            raise _BudgetExceeded(f"sdk_content_objects ({scanner.byte_limit} stored-payload byte budget)")
        scanner.used += 1
        scanner.bytes_used += row_cost
        node = validator.parse(encoded, f"content object {digest_val}")
        if _object_digest(encoded) != digest_val:
            raise ContentIntegrityError("content object digest mismatch")
        measured = validator.measure(node)
        if measured != logical_bytes or not 0 <= logical_bytes <= MAX_LOGICAL_BYTES:
            raise ContentIntegrityError("content object logical length mismatch")
        child_refs: list[tuple[str, int]] = []
        h = _node_depth(node, child_refs)
        meta[digest_val] = (encoded_bytes, logical_bytes)
        edges[digest_val] = tuple(child_refs)
        local_heights[digest_val] = h
        if isinstance(node, list) and node:
            if (
                node[0] == "string"
                and len(node) == 2
                and isinstance(node[1], str)
                and node[1].startswith(CONTENT_PREFIX)
            ):
                prefix_string_digests.add(digest_val)
            elif "_sdk_application_state_ref" in encoded:
                app_ref_object_digests.add(digest_val)

    # Validate full DAG invariants cleanly without caching encoded strings in memory
    heights: dict[str, tuple[int, int]] = {}
    for root_digest in meta:
        if root_digest in heights:
            continue
        stack: list[tuple[str, int]] = [(root_digest, 0)]
        active: set[str] = set()
        while stack:
            cid, stage = stack.pop()
            if stage == 0:
                if cid in heights:
                    continue
                if cid in active or len(active) >= MAX_DEPTH:
                    raise ContentIntegrityError("content object cycle or excessive reference depth")
                active.add(cid)
                stack.append((cid, 1))
                for child_id, expected_len in edges[cid]:
                    if child_id not in meta or meta[child_id][1] != expected_len:
                        raise ContentIntegrityError("content reference is missing or has an invalid length")
                    if child_id in active:
                        raise ContentIntegrityError("content object cycle or excessive reference depth")
                    if child_id not in heights:
                        stack.append((child_id, 0))
            else:
                active.discard(cid)
                child_hs = [heights[child_id] for child_id, _ in edges[cid]]
                max_logical_h = max(local_heights[cid], max((item[0] for item in child_hs), default=0))
                ref_h = 1 + max((item[1] for item in child_hs), default=0)
                if max_logical_h > MAX_DEPTH or ref_h > MAX_DEPTH:
                    raise ContentIntegrityError("content exceeds maximum logical or reference depth")
                heights[cid] = (max_logical_h, ref_h)

    root_refs: list[tuple[str, int]] = []
    event_root_refs: list[tuple[str, int]] = []
    for row in connection.execute(
        "SELECT value FROM sdk_run_items WHERE instr(value, ?) > 0", (CONTENT_PREFIX,)
    ):
        root_refs.extend(_extract_root_refs(connection, str(row[0]), validator))
    for row in connection.execute(
        "SELECT run_id,section,item_key,revision,value FROM sdk_run_history WHERE instr(value, ?) > 0",
        (CONTENT_PREFIX,),
    ):
        if (str(row[0]), str(row[1]), str(row[2]), int(row[3])) in candidate_history_keys:
            continue
        root_refs.extend(_extract_root_refs(connection, str(row[4]), validator))
    for row in connection.execute(
        "SELECT sequence,payload FROM sdk_events WHERE instr(payload, ?) > 0 OR instr(payload, '_sdk_application_state_ref') > 0",
        (CONTENT_PREFIX,),
    ):
        if int(row[0]) in candidate_event_sequences:
            continue
        evt_refs = _extract_root_refs(
            connection,
            str(row[1]),
            validator,
            is_event_payload=True,
            ref_string_digests=app_state_ref_digests,
        )
        root_refs.extend(evt_refs)
        event_root_refs.extend(evt_refs)
    for row in connection.execute(
        "SELECT decision,manifest,application_state FROM sdk_recoveries"
    ):
        for field_val in (row[0], row[1], row[2]):
            if field_val is not None and CONTENT_PREFIX in str(field_val):
                root_refs.extend(_extract_root_refs(connection, str(field_val), validator))

    reachable: set[str] = set()
    dfs: list[str] = []
    for ref_digest, expected_len in root_refs:
        if ref_digest not in meta or meta[ref_digest][1] != expected_len:
            raise ContentIntegrityError("content reference is missing or has an invalid length")
        if ref_digest not in reachable:
            reachable.add(ref_digest)
            dfs.append(ref_digest)

    event_reachable: set[str] = set()
    event_dfs: list[str] = []
    resolved_app_state_refs: set[str] = set()
    for ref_digest, _ in event_root_refs:
        if ref_digest not in event_reachable:
            event_reachable.add(ref_digest)
            event_dfs.append(ref_digest)

    while event_dfs:
        cur = event_dfs.pop()
        if cur in app_ref_object_digests:
            enc_row = connection.execute(
                "SELECT encoded FROM sdk_content_objects WHERE digest=?", (cur,)
            ).fetchone()
            if enc_row is not None:
                obj_node = validator.parse(str(enc_row[0]), f"content object {cur}")
                extra_refs: list[tuple[str, int]] = []
                new_ref_digests: set[str] = set()
                _extract_event_ast_app_refs(obj_node, validator, extra_refs, new_ref_digests)
                for target_digest in new_ref_digests:
                    app_state_ref_digests.add(target_digest)
                    if (
                        target_digest in event_reachable
                        and target_digest in prefix_string_digests
                        and target_digest not in resolved_app_state_refs
                    ):
                        event_dfs.append(target_digest)
                for sub_id, sub_len in extra_refs:
                    if sub_id not in meta or meta[sub_id][1] != sub_len:
                        raise ContentIntegrityError("content reference is missing or has an invalid length")
                    if sub_id not in reachable:
                        reachable.add(sub_id)
                        dfs.append(sub_id)
        if (
            cur in app_state_ref_digests
            and cur in prefix_string_digests
            and cur not in resolved_app_state_refs
        ):
            resolved_app_state_refs.add(cur)
            enc_row = connection.execute(
                "SELECT encoded FROM sdk_content_objects WHERE digest=?", (cur,)
            ).fetchone()
            if enc_row is not None:
                str_node = validator.parse(str(enc_row[0]), f"content object {cur}")
                if (
                    isinstance(str_node, list)
                    and len(str_node) == 2
                    and str_node[0] == "string"
                    and isinstance(str_node[1], str)
                ):
                    for sub_id, sub_len in _extract_root_refs(connection, str_node[1], validator):
                        if sub_id not in meta or meta[sub_id][1] != sub_len:
                            raise ContentIntegrityError("content reference is missing or has an invalid length")
                        if sub_id not in reachable:
                            reachable.add(sub_id)
                            dfs.append(sub_id)
        for child_id, _ in edges[cur]:
            if child_id not in reachable:
                reachable.add(child_id)
                dfs.append(child_id)
            if child_id not in event_reachable:
                event_reachable.add(child_id)
                event_dfs.append(child_id)

    while dfs:
        cur = dfs.pop()
        for child_id, _ in edges[cur]:
            if child_id not in reachable:
                reachable.add(child_id)
                dfs.append(child_id)

    return meta, reachable


def _build_plan(
    connection: sqlite3.Connection,
    path: Path,
    run_id: str,
    policy: RetentionPolicy,
    scan_limit: int | None,
    byte_limit: int | None = None,
    *,
    _skip_content_objects: bool = False,
) -> dict[str, Any]:
    schema_version = _validate_schema(connection)
    token = _token(connection)
    if connection.execute(
        "SELECT 1 FROM sdk_disposed_runs WHERE run_id=?", (run_id,)
    ).fetchone() is not None:
        raise RetentionError("cannot plan retention for a permanently disposed run")
    run = connection.execute(
        "SELECT revision FROM sdk_runs WHERE run_id=?", (run_id,)
    ).fetchone()
    if run is None:
        raise RetentionError("unknown run")
    current_revision = int(run[0])
    streaming = scan_limit is None and byte_limit is None
    scanner = _Scanner(connection, scan_limit, byte_limit=byte_limit)
    has_managed_commands = connection.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sdk_managed_commands'"
    ).fetchone() is not None
    try:
        revisions = scanner.rows(
            "SELECT revision FROM sdk_run_revisions WHERE run_id=?", (run_id,),
            "sdk_run_revisions",
        )
        commands = scanner.rows(
            "SELECT rowid AS _rowid, run_id, command_id, response FROM sdk_commands "
            "WHERE run_id=? OR (json_valid(response) AND json_extract(response,'$.run_id')=?) ORDER BY rowid",
            (run_id, run_id), "sdk_commands",
        )
        if connection.execute(
            "SELECT 1 FROM sdk_commands WHERE run_id=? AND (typeof(response)!='text' OR NOT json_valid(response)) LIMIT 1",
            (run_id,),
        ).fetchone() is not None:
            raise RetentionError("command receipt response is not valid JSON")
        managed_commands = (
            scanner.rows(
                "SELECT rowid AS _rowid, run_id, request_id, response FROM sdk_managed_commands "
                "WHERE run_id=? OR (json_valid(response) AND json_extract(response,'$.run_id')=?) ORDER BY rowid",
                (run_id, run_id), "sdk_managed_commands",
            )
            if has_managed_commands
            else []
        )
        histories = scanner.rows(
            "SELECT run_id,section,item_key,revision,"
            "CASE WHEN typeof(value)='text' THEN length(CAST(value AS BLOB)) ELSE 0 END AS stored_bytes, "
            "CASE WHEN typeof(value)='text' THEN typeof(value) ELSE typeof(value) END AS val_type "
            "FROM sdk_run_history WHERE run_id=?",
            (run_id,),
            "sdk_run_history",
        )
        items_count = scanner.rows(
            "SELECT run_id,section,item_key,CASE WHEN typeof(value)='text' THEN length(CAST(value AS BLOB)) ELSE 0 END AS stored_bytes "
            "FROM sdk_run_items WHERE run_id=?", (run_id,), "sdk_run_items"
        )
        events = scanner.rows(
            "SELECT sequence,run_id,revision,kind,"
            "CASE WHEN typeof(payload)='text' THEN length(CAST(payload AS BLOB)) ELSE 0 END AS stored_bytes "
            "FROM sdk_events WHERE run_id=? ORDER BY sequence", (run_id,), "sdk_events"
        )
        subscriptions = scanner.rows(
            "SELECT run_id,name,cursor FROM sdk_subscriptions WHERE run_id=?", (run_id,), "sdk_subscriptions"
        )
        disposed_rows = scanner.rows(
            "SELECT run_id,tombstone,authentication FROM sdk_disposed_runs", (),
            "sdk_disposed_runs",
        )
    except _BudgetExceeded as error:
        return _blocked_plan(
            path, run_id, policy, scan_limit, token, scanner.used,
            f"scan limit reached while reading {error.table}; no deletion set is authorized",
            schema_version=schema_version,
        )

    revision_values = {int(row[0]) for row in revisions}
    if current_revision not in revision_values:
        return _blocked_plan(path, run_id, policy, scan_limit, token, scanner.used,
                             "current revision is absent from sdk_run_revisions",
                             schema_version=schema_version)

    reasons: dict[int, set[str]] = {current_revision: {"current_revision"}}
    receipt_counts = 0
    command_candidates: list[dict[str, Any]] = []
    try:
        matched_receipts: list[tuple[int, str, str, str, str]] = []
        for command in commands:
            referenced_run, referenced_revision = _parse_receipt(command["response"])
            if referenced_run == run_id:
                matched_receipts.append((
                    referenced_revision,
                    f"command_receipt:{command['run_id']}:{command['command_id']}",
                    "sdk_commands",
                    str(command["run_id"]),
                    str(command["command_id"]),
                ))
        for mcmd in managed_commands:
            try:
                parsed_resp = json.loads(mcmd["response"])
            except (TypeError, ValueError) as error:
                raise RetentionError("managed command receipt is not valid JSON") from error
            if isinstance(parsed_resp, dict) and parsed_resp.get("run_id") == run_id:
                rev_val = parsed_resp.get("revision", parsed_resp.get("run_revision"))
                if type(rev_val) is int and rev_val >= 0:
                    matched_receipts.append((
                        rev_val,
                        f"managed_command_receipt:{mcmd['run_id']}:{mcmd['request_id']}",
                        "sdk_managed_commands",
                        str(mcmd["run_id"]),
                        str(mcmd["request_id"]),
                    ))
        if policy.command_receipts is None:
            pinned_receipts = matched_receipts
        elif policy.command_receipts == 0:
            pinned_receipts = []
        else:
            pinned_receipts = matched_receipts[-policy.command_receipts:]
        pinned_keys = {(item[2], item[3], item[4]) for item in pinned_receipts}
        if policy.command_receipts is not None:
            for _, _, tbl, r_id, c_id in matched_receipts:
                if r_id == run_id and (tbl, r_id, c_id) not in pinned_keys:
                    command_candidates.append({"table": tbl, "run_id": r_id, "command_id": c_id})
        for referenced_revision, reason_label, _, _, _ in pinned_receipts:
            if policy.command_receipts is not None and referenced_revision not in revision_values:
                continue
            receipt_counts += 1
            reasons.setdefault(referenced_revision, set()).add(reason_label)
    except RetentionError as error:
        return _blocked_plan(path, run_id, policy, scan_limit, token, scanner.used, str(error),
                             schema_version=schema_version)

    if policy.history_revisions is None:
        for revision in revision_values:
            reasons.setdefault(revision, set()).add("policy_preserves_all_history")
    elif policy.history_revisions:
        for revision in sorted(revision_values)[-policy.history_revisions:]:
            reasons.setdefault(revision, set()).add("policy_recent_revision")
    missing_roots = sorted(set(reasons) - revision_values)
    if missing_roots:
        return _blocked_plan(
            path, run_id, policy, scan_limit, token, scanner.used,
            f"protected revisions are missing: {missing_roots}",
            schema_version=schema_version,
        )

    if not _check_text_columns(connection):
        return _blocked_plan(
            path, run_id, policy, scan_limit, token, scanner.used,
            "codec-bearing fields have invalid SQLite storage types",
            schema_version=schema_version,
        )

    protected_revisions = set(reasons)
    history_roots: dict[tuple[str, str, int], set[int]] = {}
    by_field: dict[tuple[str, str], list[sqlite3.Row]] = {}
    for row in histories:
        by_field.setdefault((str(row["section"]), str(row["item_key"])), []).append(row)
    for field, rows in by_field.items():
        ordered = sorted(rows, key=lambda value: int(value["revision"]))
        for revision in protected_revisions:
            eligible = [row for row in ordered if int(row["revision"]) <= revision]
            if eligible:
                baseline = eligible[-1]
                key = (field[0], field[1], int(baseline["revision"]))
                history_roots.setdefault(key, set()).add(revision)

    history_candidates = []
    protected_history = []
    candidate_history_keys: set[tuple[str, str, str, int]] = set()
    for row in histories:
        key = (str(row["section"]), str(row["item_key"]), int(row["revision"]))
        record = {
            "run_id": run_id, "section": key[0], "item_key": key[1], "revision": key[2],
            "stored_bytes": int(row["stored_bytes"]),
        }
        required_for = history_roots.get(key)
        if required_for:
            record["reasons"] = [f"baseline_for_revision:{value}" for value in sorted(required_for)]
            protected_history.append(record)
        else:
            history_candidates.append(record)
            candidate_history_keys.add((run_id, key[0], key[1], key[2]))

    revision_candidates = [
        {"run_id": run_id, "revision": revision}
        for revision in sorted(revision_values - protected_revisions)
    ]

    target_decisions = [row for row in events if row["kind"] == "application.decided"]
    retained_event_sequences: set[int] = set()
    event_reasons: dict[int, list[str]] = {}
    if policy.decision_events is None:
        for row in target_decisions:
            sequence = int(row["sequence"])
            retained_event_sequences.add(sequence)
            event_reasons.setdefault(sequence, []).append("policy_preserves_all_decision_events")
    elif policy.decision_events:
        for row in target_decisions[-policy.decision_events:]:
            sequence = int(row["sequence"])
            retained_event_sequences.add(sequence)
            event_reasons.setdefault(sequence, []).append("policy_recent_decision_event")
    target_subscriptions = list(subscriptions)
    for row in target_decisions:
        sequence = int(row["sequence"])
        for subscription in target_subscriptions:
            if int(subscription["cursor"]) < sequence:
                retained_event_sequences.add(sequence)
                event_reasons.setdefault(sequence, []).append(
                    f"subscription:{subscription['name']}:cursor:{subscription['cursor']}"
                )
    event_candidates = []
    protected_events = []
    candidate_event_sequences: set[int] = set()
    for row in target_decisions:
        sequence = int(row["sequence"])
        record = {
            "sequence": sequence, "run_id": run_id, "revision": int(row["revision"]),
            "kind": "application.decided",
            "stored_bytes": int(row["stored_bytes"]),
        }
        if sequence in retained_event_sequences:
            record["reasons"] = sorted(event_reasons[sequence])
            protected_events.append(record)
        else:
            event_candidates.append(record)
            candidate_event_sequences.add(sequence)

    if policy.observation_events is not None:
        target_observations = [row for row in events if row["kind"] == "execution.observed"]
        retained_obs_sequences: set[int] = set()
        obs_reasons: dict[int, list[str]] = {}
        if policy.observation_events:
            for row in target_observations[-policy.observation_events:]:
                seq = int(row["sequence"])
                retained_obs_sequences.add(seq)
                obs_reasons.setdefault(seq, []).append("policy_recent_observation_event")
        for row in target_observations:
            seq = int(row["sequence"])
            for subscription in target_subscriptions:
                if int(subscription["cursor"]) < seq:
                    retained_obs_sequences.add(seq)
                    obs_reasons.setdefault(seq, []).append(
                        f"subscription:{subscription['name']}:cursor:{subscription['cursor']}"
                    )
        for row in target_observations:
            seq = int(row["sequence"])
            record = {
                "sequence": seq, "run_id": run_id, "revision": int(row["revision"]),
                "kind": "execution.observed",
                "stored_bytes": int(row["stored_bytes"]),
            }
            if seq in retained_obs_sequences:
                record["reasons"] = sorted(obs_reasons[seq])
                protected_events.append(record)
            else:
                event_candidates.append(record)
                candidate_event_sequences.add(seq)
        event_candidates.sort(key=lambda item: item["sequence"])
        protected_events.sort(key=lambda item: item["sequence"])

    del items_count
    meta: dict[str, tuple[int, int]] = {}
    reachable: set[str] = set()
    if not _skip_content_objects:
        try:
            meta, reachable = _scan_content_reachability(
                connection,
                scanner,
                candidate_history_keys,
                candidate_event_sequences,
            )
        except _BudgetExceeded as error:
            return _blocked_plan(
                path, run_id, policy, scan_limit, token, scanner.used,
                f"scan limit reached while reading {error.table}; no deletion set is authorized",
                schema_version=schema_version,
            )
        except (ContentIntegrityError, TypeError, ValueError, RecursionError) as error:
            return _blocked_plan(
                path, run_id, policy, scan_limit, token, scanner.used,
                f"content validation failed: {error}",
                schema_version=schema_version,
            )

    gc_enabled = (
        policy.history_revisions is not None
        or policy.decision_events is not None
        or policy.observation_events is not None
        or policy.command_receipts is not None
    )
    object_candidates = []
    protected_objects = []
    if gc_enabled:
        for digest_val in sorted(set(meta) - reachable):
            stored_bytes, logical_bytes = meta[digest_val]
            object_candidates.append({
                "digest": digest_val,
                "stored_bytes": stored_bytes,
                "logical_bytes": logical_bytes,
            })
    candidate_digest_set = {row["digest"] for row in object_candidates}
    for digest_val in sorted(set(meta) - candidate_digest_set):
        stored_bytes, logical_bytes = meta[digest_val]
        protected_objects.append({
            "digest": digest_val,
            "stored_bytes": stored_bytes,
            "logical_bytes": logical_bytes,
            "reasons": (["reachable_from_retained_records"] if digest_val in reachable
                        else ["object_gc_disabled_by_policy"]),
        })

    plan = {
        "format_version": 1,
        "path": str(path),
        "run_id": run_id,
        "schema_version": schema_version,
        "policy": policy.to_dict(),
        "policy_digest": _digest(policy.to_dict()),
        "scan": {
            "limit": 0 if scan_limit is None else scan_limit,
            "rows_scanned": scanner.used,
            "complete": True,
            "byte_limit": 0 if byte_limit is None else byte_limit,
            "stored_bytes_scanned": scanner.bytes_used,
            **({"streaming": True} if streaming else {}),
        },
        "token": token,
        "applicable": True,
        "blockers": [],
        "candidates": {
            "history": sorted(history_candidates,
                              key=lambda row: (row["section"], row["item_key"], row["revision"])),
            "revisions": revision_candidates,
            "events": event_candidates,
            **({"commands": command_candidates} if policy.command_receipts is not None else {}),
            "content_objects": object_candidates,
        },
        "protected": {
            "revisions": [
                {"run_id": run_id, "revision": revision, "reasons": sorted(reasons[revision])}
                for revision in sorted(protected_revisions)
            ],
            "history": sorted(protected_history,
                              key=lambda row: (row["section"], row["item_key"], row["revision"])),
            "events": protected_events,
            "content_objects": protected_objects,
            "disposed_runs": sorted([
                {
                    "run_id": str(row["run_id"]),
                    "stored_bytes": len(str(row["tombstone"]).encode("utf-8"))
                                    + len(str(row["authentication"]).encode("utf-8")),
                    "reasons": ["permanent_identity_tombstone"],
                }
                for row in disposed_rows
            ], key=lambda row: row["run_id"]),
        },
        "summary": {
            "receipt_revision_roots": receipt_counts,
            "history_candidates": len(history_candidates),
            "revision_candidates": len(revision_candidates),
            "event_candidates": len(event_candidates),
            **({"command_candidates": len(command_candidates)} if policy.command_receipts is not None else {}),
            "content_object_candidates": len(object_candidates),
        },
        "limitations": [
            "Command receipts are preserved unless policy.command_receipts explicitly windows them.",
            "Current items, active attempts, recoveries, and non-target runs are preserved.",
            "Permanent Run tombstones and their authentication metadata are always retained.",
            "This plan covers one orchestrator store only; cross-store physical compaction uses prune_storage_lifecycle.",
        ],
    }
    return _finish_plan(plan)


def plan_retention(
    path: str | os.PathLike[str],
    run_id: str,
    policy: RetentionPolicy,
    *,
    scan_limit: int | None = None,
    byte_limit: int | None = None,
) -> dict[str, Any]:
    """Build an exact, read-only retention plan for one orchestrator Run."""
    if type(policy) is not RetentionPolicy:
        raise TypeError("policy must be a RetentionPolicy")
    if type(run_id) is not str or not run_id:
        raise ValueError("run_id must be a nonempty string")
    if scan_limit is not None and (type(scan_limit) is not int or scan_limit < 0):
        raise ValueError("scan_limit must be a nonnegative integer or None")
    if byte_limit is not None and (type(byte_limit) is not int or byte_limit <= 0):
        raise ValueError("byte_limit must be a positive integer or None")
    database = Path(path).expanduser().resolve()
    if not database.is_file():
        raise FileNotFoundError(f"retention requires an existing database: {database}")
    connection = _read_only(database)
    try:
        connection.execute("BEGIN")
        return _build_plan(connection, database, run_id, policy, scan_limit, byte_limit=byte_limit)
    finally:
        connection.rollback()
        connection.close()


def _policy_from_plan(value: Any) -> RetentionPolicy:
    allowed = {"history_revisions", "decision_events", "command_receipts", "observation_events"}
    required = {"history_revisions", "decision_events"}
    if type(value) is not dict or not (required <= set(value) <= allowed):
        raise RetentionError("plan policy is invalid")
    try:
        return RetentionPolicy(
            history_revisions=value["history_revisions"],
            decision_events=value["decision_events"],
            command_receipts=value.get("command_receipts"),
            observation_events=value.get("observation_events"),
        )
    except ValueError as error:
        raise RetentionError(str(error)) from error


def _validate_plan_document(plan: Any, path: Path) -> tuple[str, RetentionPolicy, int | None, int | None]:
    if type(plan) is not dict:
        raise RetentionError("plan must be a JSON object")
    supplied_digest = plan.get("plan_digest")
    if type(supplied_digest) is not str:
        raise RetentionError("plan digest is missing")
    unsigned = dict(plan)
    del unsigned["plan_digest"]
    if _digest(unsigned) != supplied_digest:
        raise RetentionError("plan was modified after its digest was computed")
    if plan.get("path") != str(path) or type(plan.get("run_id")) is not str:
        raise RetentionError("plan belongs to another database path or has an invalid run")
    if (plan.get("format_version") != 1
            or plan.get("schema_version") not in SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS):
        raise RetentionError("unsupported retention plan format or schema")
    policy = _policy_from_plan(plan.get("policy"))
    if plan.get("policy_digest") != _digest(policy.to_dict()):
        raise RetentionError("plan policy digest is invalid")
    scan = plan.get("scan")
    if type(scan) is not dict or type(scan.get("limit")) is not int or scan["limit"] < 0:
        raise RetentionError("plan scan limit is invalid")
    is_streaming = bool(scan.get("streaming"))
    scan_limit = None if is_streaming else scan["limit"]
    raw_byte_limit = scan.get("byte_limit")
    if raw_byte_limit is None:
        byte_limit = None if is_streaming else DEFAULT_BYTE_LIMIT
    elif type(raw_byte_limit) is not int or raw_byte_limit < 0:
        raise RetentionError("plan byte limit is invalid")
    else:
        byte_limit = None if raw_byte_limit == 0 else raw_byte_limit
    if not plan.get("applicable") or not scan.get("complete"):
        raise IncompleteRetentionPlan("incomplete or blocked retention plan cannot be applied")
    operation_id = plan.get("operation_id")
    if type(operation_id) is not str or not operation_id:
        raise RetentionError("plan operation identity is invalid")
    return plan["run_id"], policy, scan_limit, byte_limit


def _execute_retention_deletions(
    connection: sqlite3.Connection,
    candidates: dict[str, Any],
    *,
    now: float,
) -> dict[str, int]:
    deleted = {"history": 0, "revisions": 0, "events": 0, "commands": 0, "content_objects": 0}
    for record in candidates.get("history", []):
        cursor = connection.execute(
            "DELETE FROM sdk_run_history WHERE run_id=? AND section=? AND item_key=? AND revision=?",
            (record["run_id"], record["section"], record["item_key"], record["revision"]),
        )
        if cursor.rowcount != 1:
            raise StaleRetentionPlan("history candidate changed during retention")
        deleted["history"] += 1
    for record in candidates.get("revisions", []):
        connection.execute(
            "INSERT INTO sdk_expired_revisions(run_id,revision) VALUES(?,?)",
            (record["run_id"], record["revision"]),
        )
        cursor = connection.execute(
            "DELETE FROM sdk_run_revisions WHERE run_id=? AND revision=?",
            (record["run_id"], record["revision"]),
        )
        if cursor.rowcount != 1:
            raise StaleRetentionPlan("revision candidate changed during retention")
        connection.execute(
            "DELETE FROM sdk_retention_times WHERE category='revision' AND record_key=?",
            (_canonical([record["run_id"], record["revision"]]),),
        )
        deleted["revisions"] += 1
    for record in candidates.get("events", []):
        cursor = connection.execute(
            "DELETE FROM sdk_events WHERE sequence=? AND run_id=? AND kind=?",
            (record["sequence"], record["run_id"], record["kind"]),
        )
        if cursor.rowcount != 1:
            raise StaleRetentionPlan("event candidate changed during retention")
        connection.execute(
            "DELETE FROM sdk_retention_times WHERE category='event' AND record_key=?",
            (str(record["sequence"]),),
        )
        deleted["events"] += 1
    if candidates.get("events"):
        expired_through = max(record["sequence"] for record in candidates["events"])
        run_id = candidates["events"][0]["run_id"]
        cursor = connection.execute(
            "UPDATE sdk_event_watermarks SET expired_through=MAX(expired_through,?) WHERE run_id=?",
            (expired_through, run_id),
        )
        if cursor.rowcount != 1:
            raise RetentionError("event watermark is missing")
    for record in candidates.get("commands", []):
        table = record["table"]
        if table == "sdk_commands":
            cursor = connection.execute(
                "DELETE FROM sdk_commands WHERE run_id=? AND command_id=?",
                (record["run_id"], record["command_id"]),
            )
        elif table == "sdk_managed_commands":
            cursor = connection.execute(
                "DELETE FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                (record["run_id"], record["command_id"]),
            )
        else:
            raise RetentionError(f"unsupported command receipt table {table!r}")
        if cursor.rowcount != 1:
            raise StaleRetentionPlan("command receipt candidate changed during retention")
        connection.execute(
            "INSERT INTO sdk_retention_times(category,record_key,created_at) VALUES('expired_command',?,?) "
            "ON CONFLICT(category,record_key) DO UPDATE SET created_at=excluded.created_at",
            (_canonical([record["run_id"], record["command_id"]]), now),
        )
        deleted["commands"] += 1
    content_candidates = candidates.get("content_objects", [])
    if content_candidates:
        connection.execute("CREATE TEMP TABLE IF NOT EXISTS temp._sdk_delete_digests (digest TEXT PRIMARY KEY)")
        connection.execute("DELETE FROM temp._sdk_delete_digests")
        for start in range(0, len(content_candidates), 256):
            chunk = [(record["digest"],) for record in content_candidates[start : start + 256]]
            connection.executemany("INSERT OR IGNORE INTO temp._sdk_delete_digests VALUES(?)", chunk)
        cur = connection.execute(
            "DELETE FROM sdk_content_objects WHERE digest IN (SELECT digest FROM temp._sdk_delete_digests)"
        )
        deleted["content_objects"] = max(0, cur.rowcount)
        connection.execute("DELETE FROM temp._sdk_delete_digests")
        if deleted["content_objects"] != len(content_candidates):
            raise StaleRetentionPlan("content object candidate changed during retention")
    return deleted


def apply_retention(
    path: str | os.PathLike[str],
    plan: dict[str, Any],
    *,
    lease: Lease,
) -> dict[str, Any]:
    """Apply an exact recomputed plan under an exclusive maintenance lease."""
    database = Path(path).expanduser().resolve()
    run_id, policy, scan_limit, byte_limit = _validate_plan_document(plan, database)
    if not isinstance(lease, Lease):
        raise TypeError("lease must be a maintenance Lease")
    lease.check(database)
    connection = sqlite3.connect(database, timeout=30)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        _validate_schema(connection)
        receipt = connection.execute(
            "SELECT plan_digest,result FROM sdk_maintenance_receipts WHERE operation_id=?",
            (plan["operation_id"],),
        ).fetchone()
        if receipt is not None:
            if receipt["plan_digest"] != plan["plan_digest"]:
                raise RetentionError("maintenance operation identity has a different plan")
            result = json.loads(receipt["result"])
            connection.rollback()
            return result

        recomputed = _build_plan(connection, database, run_id, policy, scan_limit, byte_limit=byte_limit)
        if recomputed != plan:
            raise StaleRetentionPlan("retention plan is stale or does not match authoritative candidates")
        lease.check(database)

        candidates = recomputed["candidates"]
        deleted = _execute_retention_deletions(connection, candidates, now=time.time())

        lease.check(database)
        result = {
            "operation_id": plan["operation_id"],
            "plan_digest": plan["plan_digest"],
            "run_id": run_id,
            "deleted": deleted,
            "event_expired_through": (
                max(record["sequence"] for record in candidates["events"])
                if candidates["events"] else None
            ),
            "idempotent_replay": False,
        }
        connection.execute(
            "INSERT INTO sdk_maintenance_receipts(operation_id,plan_digest,result) VALUES(?,?,?)",
            (plan["operation_id"], plan["plan_digest"], _canonical(result)),
        )
        lease.check(database)
        connection.commit()
        return result
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def apply_retention_in_process(
    connection: sqlite3.Connection,
    path: Path,
    run_id: str,
    policy: RetentionPolicy,
    *,
    now: float | None = None,
) -> dict[str, int]:
    """Apply sliding-window retention inside an active Orchestrator writer transaction."""
    if connection.execute(
        "SELECT 1 FROM sdk_disposed_runs WHERE run_id=?", (run_id,)
    ).fetchone() is not None:
        return {"history": 0, "revisions": 0, "events": 0, "commands": 0, "content_objects": 0}
    plan = _build_plan(connection, path, run_id, policy, None, byte_limit=None)
    if not plan.get("applicable"):
        return {"history": 0, "revisions": 0, "events": 0, "commands": 0, "content_objects": 0}
    candidates = plan["candidates"]
    if not any(candidates.get(k) for k in ("history", "revisions", "events", "commands", "content_objects")):
        return {"history": 0, "revisions": 0, "events": 0, "commands": 0, "content_objects": 0}
    return _execute_retention_deletions(
        connection, candidates, now=time.time() if now is None else float(now)
    )


def apply_retention_batch_in_process(
    connection: sqlite3.Connection,
    path: Path,
    run_ids: Sequence[str],
    policy: RetentionPolicy,
    *,
    now: float | None = None,
) -> dict[str, int]:
    """Apply sliding-window retention to a batch of runs with at most one global content scan."""
    totals = {"history": 0, "revisions": 0, "events": 0, "commands": 0, "content_objects": 0}
    if not run_ids:
        return totals
    applicable_plans: list[dict[str, Any]] = []
    candidate_history_keys: set[tuple[str, str, str, int]] = set()
    candidate_event_sequences: set[int] = set()
    for run_id in run_ids:
        if connection.execute(
            "SELECT 1 FROM sdk_disposed_runs WHERE run_id=?", (run_id,)
        ).fetchone() is not None:
            continue
        plan = _build_plan(
            connection,
            path,
            run_id,
            policy,
            None,
            byte_limit=None,
            _skip_content_objects=True,
        )
        if not plan.get("applicable"):
            continue
        applicable_plans.append(plan)
        cands = plan["candidates"]
        for rec in cands.get("history", ()):
            candidate_history_keys.add(
                (str(rec["run_id"]), str(rec["section"]), str(rec["item_key"]), int(rec["revision"]))
            )
        for rec in cands.get("events", ()):
            candidate_event_sequences.add(int(rec["sequence"]))
    if not applicable_plans:
        return totals

    gc_enabled = (
        policy.history_revisions is not None
        or policy.decision_events is not None
        or policy.observation_events is not None
        or policy.command_receipts is not None
    )
    object_candidates: list[dict[str, Any]] = []
    if (
        gc_enabled
        and connection.execute("SELECT 1 FROM sdk_content_objects LIMIT 1").fetchone() is not None
    ):
        scanner = _Scanner(connection, None, byte_limit=None)
        try:
            meta, reachable = _scan_content_reachability(
                connection,
                scanner,
                candidate_history_keys,
                candidate_event_sequences,
            )
        except (ContentIntegrityError, TypeError, ValueError, RecursionError):
            return totals
        for digest_val in sorted(set(meta) - reachable):
            stored_bytes, logical_bytes = meta[digest_val]
            object_candidates.append({
                "digest": digest_val,
                "stored_bytes": stored_bytes,
                "logical_bytes": logical_bytes,
            })

    now_val = time.time() if now is None else float(now)
    for plan in applicable_plans:
        cands = plan["candidates"]
        if not any(cands.get(k) for k in ("history", "revisions", "events", "commands")):
            continue
        deleted = _execute_retention_deletions(connection, cands, now=now_val)
        for key in totals:
            totals[key] += deleted[key]
    if object_candidates:
        deleted = _execute_retention_deletions(
            connection, {"content_objects": object_candidates}, now=now_val
        )
        totals["content_objects"] += deleted["content_objects"]
    return totals


def prune_internal_transport_ledgers(
    *,
    kernel: Any = None,
    orchestrator: Any = None,
    inbox: Any = None,
    batch_limit: int = 256,
    min_age_seconds: float = 0.0,
    now: float | None = None,
    prune_inbox_sources: tuple[str, ...] | None = None,
) -> dict[str, int]:
    """Tier 1 automatic bounded cleanup of internal delivered/consumed transport ledgers."""
    removed, _ = prune_internal_transport_ledgers_with_status(
        kernel=kernel,
        orchestrator=orchestrator,
        inbox=inbox,
        batch_limit=batch_limit,
        min_age_seconds=min_age_seconds,
        now=now,
        prune_inbox_sources=prune_inbox_sources,
    )
    return removed


def prune_internal_transport_ledgers_with_status(
    *,
    kernel: Any = None,
    orchestrator: Any = None,
    inbox: Any = None,
    batch_limit: int = 256,
    min_age_seconds: float = 0.0,
    now: float | None = None,
    prune_inbox_sources: tuple[str, ...] | None = None,
) -> tuple[dict[str, int], bool]:
    """Run Tier 1 transport cleanup and report ``(removed_counts, all_clean)``."""
    if type(batch_limit) is not int or not 1 <= batch_limit <= 4096:
        raise ValueError("batch_limit must be in 1..4096")
    wall_fn = getattr(kernel, "_wall_time", None) if kernel is not None else None
    current_time = (
        (float(wall_fn()) if callable(wall_fn) else time.time())
        if now is None
        else float(now)
    )
    cutoff = current_time - max(0.0, float(min_age_seconds))
    age_filter = 1 if min_age_seconds > 0 else 0
    removed = {
        "kernel_result_outbox": 0,
        "kernel_budget_sample_receipts": 0,
        "sdk_outbox": 0,
        "sdk_results": 0,
        "notification_inbox_messages": 0,
    }
    all_clean = True
    if kernel is not None and not getattr(kernel, "_connection_closed", False):
        lock = getattr(kernel, "_lock", None)
        conn = getattr(kernel, "_connection", None)
        if lock is None or conn is None or not lock.acquire(timeout=0.02):
            all_clean = False
        else:
            try:
                if not getattr(kernel, "_connection_closed", False):
                    usable = getattr(kernel, "_assert_connection_usable", None)
                    if callable(usable):
                        usable()
                    if conn.in_transaction:
                        all_clean = False
                    else:
                        unsettled_exec_ids: set[str] = set()
                        settlement_ok = True
                        k_db_path = getattr(kernel, "db_path", None)
                        if isinstance(k_db_path, (str, Path)) and str(k_db_path) != ":memory:":
                            s_path = Path(str(k_db_path) + ".settlements.sqlite3")
                            if s_path.is_file():
                                try:
                                    s_conn = sqlite3.connect(
                                        s_path.resolve().as_uri() + "?mode=ro",
                                        uri=True,
                                        timeout=0.02,
                                    )
                                    try:
                                        for s_row in s_conn.execute(
                                            "SELECT DISTINCT execution_id FROM settlement_records "
                                            "WHERE state IN ('pending','error')"
                                        ):
                                            if isinstance(s_row[0], str):
                                                unsettled_exec_ids.add(s_row[0])
                                    finally:
                                        s_conn.close()
                                except Exception:
                                    settlement_ok = False
                        receipt_excl_sql = ""
                        receipt_excl_params: tuple[Any, ...] = ()
                        if unsettled_exec_ids:
                            sorted_unsettled = tuple(sorted(unsettled_exec_ids))
                            receipt_excl_sql = (
                                "AND r.execution_id NOT IN ("
                                + ",".join("?" for _ in sorted_unsettled)
                                + ") "
                            )
                            receipt_excl_params = sorted_unsettled
                        with kernel._internal_maintenance_access(conn):
                            try:
                                has_due_outbox = conn.execute(
                                    "SELECT 1 FROM kernel_result_outbox WHERE state='delivered' "
                                    "AND (?=0 OR updated_at<=?) LIMIT 1",
                                    (age_filter, cutoff),
                                ).fetchone() is not None
                                has_due_receipts = settlement_ok and (
                                    conn.execute(
                                        "SELECT 1 FROM kernel_budget_sample_receipts r "
                                        "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                                        "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                                        "AND (?=0 OR e.updated_at<=?) "
                                        + receipt_excl_sql
                                        + "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                                        "LIMIT 1",
                                        (age_filter, cutoff, *receipt_excl_params),
                                    ).fetchone()
                                    is not None
                                )
                                if not settlement_ok:
                                    all_clean = False
                                if has_due_outbox or has_due_receipts:
                                    conn.execute("BEGIN IMMEDIATE")
                                    if has_due_outbox:
                                        cur1 = conn.execute(
                                            "DELETE FROM kernel_result_outbox WHERE rowid IN ("
                                            "SELECT rowid FROM kernel_result_outbox WHERE state='delivered' "
                                            "AND (?=0 OR updated_at<=?) LIMIT ?)",
                                            (age_filter, cutoff, batch_limit),
                                        )
                                        removed["kernel_result_outbox"] = max(0, cur1.rowcount)
                                    if has_due_receipts:
                                        cur2 = conn.execute(
                                            "DELETE FROM kernel_budget_sample_receipts WHERE rowid IN ("
                                            "SELECT r.rowid FROM kernel_budget_sample_receipts r "
                                            "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                                            "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                                            "AND (?=0 OR e.updated_at<=?) "
                                            + receipt_excl_sql
                                            + "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                                            "LIMIT ?)",
                                            (age_filter, cutoff, *receipt_excl_params, batch_limit),
                                        )
                                        removed["kernel_budget_sample_receipts"] = max(0, cur2.rowcount)
                                    if (
                                        removed["kernel_result_outbox"] >= batch_limit
                                        or removed["kernel_budget_sample_receipts"] >= batch_limit
                                        or (
                                            age_filter == 1
                                            and (
                                                conn.execute(
                                                    "SELECT 1 FROM kernel_result_outbox WHERE state='delivered' LIMIT 1"
                                                ).fetchone()
                                                is not None
                                                or conn.execute(
                                                    "SELECT 1 FROM kernel_budget_sample_receipts r "
                                                    "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                                                    "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                                                    "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                                                    "LIMIT 1"
                                                ).fetchone()
                                                is not None
                                            )
                                        )
                                    ):
                                        all_clean = False
                                    conn.commit()
                                elif age_filter == 1 and (
                                    conn.execute(
                                        "SELECT 1 FROM kernel_result_outbox WHERE state='delivered' LIMIT 1"
                                    ).fetchone()
                                    is not None
                                    or conn.execute(
                                        "SELECT 1 FROM kernel_budget_sample_receipts r "
                                        "JOIN kernel_executions e ON e.execution_id=r.execution_id "
                                        "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                                        "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                                        "LIMIT 1"
                                    ).fetchone()
                                    is not None
                                ):
                                    all_clean = False
                            except BaseException as exc:
                                all_clean = False
                                if conn.in_transaction:
                                    try:
                                        conn.rollback()
                                    except BaseException:
                                        setattr(kernel, "_transaction_cleanup_unknown", True)
                                        raise
                                if not isinstance(exc, Exception):
                                    raise
            except Exception:
                all_clean = False
            finally:
                lock.release()
    share_inbox = False
    effective_inbox_sources = (
        ("dispatcher.application.v1",)
        if prune_inbox_sources is None
        else tuple(prune_inbox_sources)
    )
    if orchestrator is not None and getattr(orchestrator, "_pool", None) is not None:
        pool = orchestrator._pool
        try:
            share_inbox = bool(
                inbox is not None
                and getattr(orchestrator, "db_path", None)
                and getattr(inbox, "db_path", None)
                and Path(inbox.db_path).resolve() == Path(orchestrator.db_path).resolve()
            )
            inbox_settled_sql = (
                "AND EXISTS (SELECT 1 FROM sdk_notifications n "
                "WHERE n.notification_id=notification_inbox_messages.notification_id AND n.state='delivered') "
                "AND NOT EXISTS (SELECT 1 FROM sdk_notifications n "
                "WHERE n.notification_id=notification_inbox_messages.notification_id AND n.state!='delivered') "
            )
            inbox_source_sql = (
                "AND source_id IN (" + ",".join("?" for _ in effective_inbox_sources) + ") "
                if effective_inbox_sources
                else ""
            )
            with pool.reader(busy_timeout_ms=25) as rconn:
                has_due_o = rconn.execute(
                    "SELECT 1 FROM sdk_outbox o WHERE o.delivered=1 "
                    "AND (?=0 OR COALESCE(o.last_attempt_at, 0)<=?) "
                    "AND NOT EXISTS (SELECT 1 FROM sdk_dispatch_permits p WHERE p.sequence=o.sequence AND p.state!='accepted') "
                    "LIMIT 1",
                    (age_filter, cutoff),
                ).fetchone() is not None
                has_due_r = rconn.execute(
                    "SELECT 1 FROM sdk_results r WHERE r.state='delivered' "
                    "AND (?=0 OR r.updated_at<=?) "
                    "AND NOT EXISTS (SELECT 1 FROM sdk_executions s WHERE s.execution_id=r.execution_id AND s.active=1) "
                    "LIMIT 1",
                    (age_filter, cutoff),
                ).fetchone() is not None
                has_inbox = False
                has_due_i = False
                if share_inbox and effective_inbox_sources:
                    has_inbox = rconn.execute(
                        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='notification_inbox_messages'"
                    ).fetchone() is not None
                    if has_inbox:
                        has_due_i = rconn.execute(
                            "SELECT 1 FROM notification_inbox_messages WHERE state='consumed' "
                            + inbox_source_sql
                            + inbox_settled_sql
                            + "AND (?=0 OR updated_at<=?) LIMIT 1",
                            (*effective_inbox_sources, age_filter, cutoff),
                        ).fetchone() is not None
                if not has_due_o and not has_due_r and not has_due_i and age_filter == 1:
                    if (
                        rconn.execute(
                            "SELECT 1 FROM sdk_outbox o WHERE o.delivered=1 "
                            "AND NOT EXISTS (SELECT 1 FROM sdk_dispatch_permits p WHERE p.sequence=o.sequence AND p.state!='accepted') "
                            "LIMIT 1"
                        ).fetchone()
                        is not None
                        or rconn.execute(
                            "SELECT 1 FROM sdk_results r WHERE r.state='delivered' "
                            "AND NOT EXISTS (SELECT 1 FROM sdk_executions s WHERE s.execution_id=r.execution_id AND s.active=1) "
                            "LIMIT 1"
                        ).fetchone()
                        is not None
                        or (
                            has_inbox
                            and rconn.execute(
                                "SELECT 1 FROM notification_inbox_messages WHERE state='consumed' "
                                + inbox_source_sql
                                + "LIMIT 1",
                                effective_inbox_sources,
                            ).fetchone()
                            is not None
                        )
                    ):
                        all_clean = False
            if has_due_o or has_due_r or has_due_i:
                with pool.writer(busy_timeout_ms=25, participant_timeout=0.05) as conn:
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        if has_due_o:
                            cur_o = conn.execute(
                                "DELETE FROM sdk_outbox WHERE sequence IN ("
                                "SELECT o.sequence FROM sdk_outbox o WHERE o.delivered=1 "
                                "AND (?=0 OR COALESCE(o.last_attempt_at, 0)<=?) "
                                "AND NOT EXISTS (SELECT 1 FROM sdk_dispatch_permits p WHERE p.sequence=o.sequence AND p.state!='accepted') "
                                "LIMIT ?)",
                                (age_filter, cutoff, batch_limit),
                            )
                            removed["sdk_outbox"] = max(0, cur_o.rowcount)
                        if has_due_r:
                            cur_r = conn.execute(
                                "DELETE FROM sdk_results WHERE rowid IN ("
                                "SELECT r.rowid FROM sdk_results r WHERE r.state='delivered' "
                                "AND (?=0 OR r.updated_at<=?) "
                                "AND NOT EXISTS (SELECT 1 FROM sdk_executions s WHERE s.execution_id=r.execution_id AND s.active=1) "
                                "LIMIT ?)",
                                (age_filter, cutoff, batch_limit),
                            )
                            removed["sdk_results"] = max(0, cur_r.rowcount)
                        has_inbox_w = False
                        if share_inbox and effective_inbox_sources:
                            has_inbox_w = conn.execute(
                                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='notification_inbox_messages'"
                            ).fetchone() is not None
                            if has_inbox_w and has_due_i:
                                cur_i = conn.execute(
                                    "DELETE FROM notification_inbox_messages WHERE rowid IN ("
                                    "SELECT rowid FROM notification_inbox_messages WHERE state='consumed' "
                                    + inbox_source_sql
                                    + inbox_settled_sql
                                    + "AND (?=0 OR updated_at<=?) LIMIT ?)",
                                    (*effective_inbox_sources, age_filter, cutoff, batch_limit),
                                )
                                removed["notification_inbox_messages"] = max(0, cur_i.rowcount)
                        if (
                            removed["sdk_outbox"] >= batch_limit
                            or removed["sdk_results"] >= batch_limit
                            or removed["notification_inbox_messages"] >= batch_limit
                            or (
                                age_filter == 1
                                and (
                                    conn.execute(
                                        "SELECT 1 FROM sdk_outbox o WHERE o.delivered=1 "
                                        "AND NOT EXISTS (SELECT 1 FROM sdk_dispatch_permits p WHERE p.sequence=o.sequence AND p.state!='accepted') "
                                        "LIMIT 1"
                                    ).fetchone()
                                    is not None
                                    or conn.execute(
                                        "SELECT 1 FROM sdk_results r WHERE r.state='delivered' "
                                        "AND NOT EXISTS (SELECT 1 FROM sdk_executions s WHERE s.execution_id=r.execution_id AND s.active=1) "
                                        "LIMIT 1"
                                    ).fetchone()
                                    is not None
                                    or (
                                        has_inbox_w
                                        and conn.execute(
                                            "SELECT 1 FROM notification_inbox_messages WHERE state='consumed' "
                                            + inbox_source_sql
                                            + "LIMIT 1",
                                            effective_inbox_sources,
                                        ).fetchone()
                                        is not None
                                    )
                                )
                            )
                        ):
                            all_clean = False
                        conn.commit()
                    except BaseException as exc:
                        all_clean = False
                        if conn.in_transaction:
                            conn.rollback()
                        if not isinstance(exc, Exception):
                            raise
        except Exception:
            all_clean = False
    if inbox is not None and not share_inbox:
        try:
            with inbox._transaction() as (conn, _clock):
                cur_i = conn.execute(
                    "DELETE FROM main.notification_inbox_messages WHERE rowid IN ("
                    "SELECT rowid FROM main.notification_inbox_messages WHERE state='consumed' "
                    "AND (?=0 OR updated_at<=?) LIMIT ?)",
                    (age_filter, cutoff, batch_limit),
                )
                removed["notification_inbox_messages"] = max(0, cur_i.rowcount)
                if removed["notification_inbox_messages"] >= batch_limit or (
                    age_filter == 1
                    and conn.execute(
                        "SELECT 1 FROM main.notification_inbox_messages WHERE state='consumed' LIMIT 1"
                    ).fetchone()
                    is not None
                ):
                    all_clean = False
        except Exception:
            all_clean = False
    return removed, all_clean


def _maybe_compact(conn: sqlite3.Connection, db_path: Path, *, vacuum_pages: int, checkpoint_wal: bool) -> dict[str, Any]:
    reclaimed = False
    wal_checkpointed = False
    if vacuum_pages > 0:
        mode = conn.execute("PRAGMA auto_vacuum").fetchone()
        if mode is not None and int(mode[0]) == 2:
            conn.execute(f"PRAGMA incremental_vacuum({int(vacuum_pages)})")
            reclaimed = True
    if checkpoint_wal:
        sync_wal_boundary(conn, db_path=db_path, durability="full", truncate=True)
        wal_checkpointed = True
    return {"incremental_vacuum": reclaimed, "wal_checkpoint": wal_checkpointed}


def _command_execution_id(raw_cmd: Any) -> str | None:
    if not isinstance(raw_cmd, str) or not raw_cmd:
        return None
    try:
        parsed = json.loads(raw_cmd)
    except (TypeError, ValueError):
        return None
    if isinstance(parsed, dict):
        eid = parsed.get("execution_id")
        if isinstance(eid, str) and eid:
            return eid
    return None


def prune_storage_lifecycle(
    kernel_path: str | os.PathLike[str],
    *,
    lease: Lease,
    observation_path: str | os.PathLike[str] | None = None,
    observation_lease: Lease | None = None,
    settlement_path: str | os.PathLike[str] | None = None,
    orchestrator_path: str | os.PathLike[str] | None = None,
    orchestrator_lease: Lease | None = None,
    inbox_path: str | os.PathLike[str] | None = None,
    inbox_lease: Lease | None = None,
    agent_control_path: str | os.PathLike[str] | None = None,
    agent_control_lease: Lease | None = None,
    retention_policy: RetentionPolicy | None = None,
    keep_recent_executions: int = 32,
    vacuum_pages: int = 256,
    checkpoint_wal: bool = True,
    prune_terminal_executions: bool = True,
) -> dict[str, Any]:
    """Tier 2 multi-store lifecycle pruning across Kernel, Observations, Settlements, Orchestrator, Inbox & AgentControl."""
    if not isinstance(lease, Lease):
        raise TypeError("lease must be a maintenance Lease")
    if observation_lease is not None and not isinstance(observation_lease, Lease):
        raise TypeError("observation_lease must be a maintenance Lease")
    if orchestrator_lease is not None and not isinstance(orchestrator_lease, Lease):
        raise TypeError("orchestrator_lease must be a maintenance Lease")
    if inbox_lease is not None and not isinstance(inbox_lease, Lease):
        raise TypeError("inbox_lease must be a maintenance Lease")
    if agent_control_lease is not None and not isinstance(agent_control_lease, Lease):
        raise TypeError("agent_control_lease must be a maintenance Lease")
    if type(keep_recent_executions) is not int or keep_recent_executions < 0:
        raise ValueError("keep_recent_executions must be a nonnegative integer")
    if type(vacuum_pages) is not int or vacuum_pages < 0:
        raise ValueError("vacuum_pages must be a nonnegative integer")
    if retention_policy is not None and type(retention_policy) is not RetentionPolicy:
        raise TypeError("retention_policy must be a RetentionPolicy or None")
    k_db = Path(kernel_path).expanduser().resolve()
    lease.check(k_db)
    removed: dict[str, Any] = {
        "budget_sample_receipts": 0,
        "kernel_result_outbox": 0,
        "kernel_executions": 0,
        "observation_events": 0,
        "obs_outbox": 0,
        "settlement_records": 0,
        "sdk_outbox": 0,
        "sdk_results": 0,
        "notification_inbox_messages": 0,
        "agent_supervision": 0,
        "orchestrator_retention": {},
        "compaction": {},
    }
    settled_ids: list[str] = []
    protected_agent_execution_ids: set[str] = set()
    a_db = Path(agent_control_path).expanduser().resolve() if agent_control_path is not None else None
    o_db_resolved = Path(observation_path).expanduser().resolve() if observation_path is not None else None
    orch_db_resolved = Path(orchestrator_path).expanduser().resolve() if orchestrator_path is not None else None
    inbox_db_resolved = Path(inbox_path).expanduser().resolve() if inbox_path is not None else None

    with ExitStack() as stack:
        if a_db is not None and a_db.is_file():
            if agent_control_lease is not None:
                agent_control_lease.check(a_db)
            else:
                from .agents._host_lock import acquire_host_lock

                host_lock_fd = acquire_host_lock(a_db.parent)
                stack.callback(os.close, host_lock_fd)
            stack.enter_context(storage_participant(a_db, timeout=5.0, lease=agent_control_lease))
            a_read = sqlite3.connect(a_db, timeout=30)
            a_read.row_factory = sqlite3.Row
            try:
                a_read.execute("PRAGMA query_only = ON")
                a_tables = existing_table_names(a_read)
                unsettled_invocations: set[str] = set()
                inv_to_exec: dict[str, str] = {}
                for tbl in ("agent_requests", "agent_nodes"):
                    if tbl in a_tables:
                        for row in a_read.execute(
                            f"SELECT invocation_id, state, command FROM {tbl}"
                        ):
                            eid = _command_execution_id(row["command"])
                            inv_id = str(row["invocation_id"])
                            if eid is not None:
                                inv_to_exec[inv_id] = eid
                            if str(row["state"]) not in ("succeeded", "failed", "cancelled", "recovery_required"):
                                unsettled_invocations.add(inv_id)
                                if eid is not None:
                                    protected_agent_execution_ids.add(eid)
                if "agent_controllers" in a_tables:
                    for row in a_read.execute(
                        "SELECT state, command FROM agent_controllers "
                        "WHERE state NOT IN ('succeeded','failed','cancelled','recovery_required','closed')"
                    ):
                        eid = _command_execution_id(row["command"])
                        if eid is not None:
                            protected_agent_execution_ids.add(eid)
                for tbl, states in (
                    ("agent_service_messages", ("settled", "cancelled")),
                    ("agent_task_messages", ("settled", "cancelled")),
                    ("agent_native_ownership", ("cleaned", "not_launched")),
                ):
                    if tbl in a_tables:
                        ph = ",".join("?" for _ in states)
                        for row in a_read.execute(
                            f"SELECT invocation_id FROM {tbl} WHERE state NOT IN ({ph})",
                            states,
                        ):
                            unsettled_invocations.add(str(row[0]))
                if "agent_resource_ownership" in a_tables:
                    for row in a_read.execute(
                        "SELECT invocation_id FROM agent_resource_ownership WHERE state!='released'"
                    ):
                        unsettled_invocations.add(str(row[0]))
                for inv_id in unsettled_invocations:
                    eid = inv_to_exec.get(inv_id)
                    if eid is not None:
                        protected_agent_execution_ids.add(eid)
            finally:
                a_read.close()

        connection = sqlite3.connect(k_db, timeout=30)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("BEGIN IMMEDIATE")
            lease.check(k_db)
            tables = existing_table_names(connection)
            has_sdk_executions = "sdk_executions" in tables
            settled_outbox_clause = (
                "AND ((NOT EXISTS (SELECT 1 FROM kernel_result_outbox o WHERE o.execution_id=e.execution_id AND o.state!='delivered')) "
                "OR (EXISTS (SELECT 1 FROM sdk_executions s WHERE s.execution_id=e.execution_id AND s.active=0) "
                "AND NOT EXISTS (SELECT 1 FROM kernel_result_outbox o WHERE o.execution_id=e.execution_id AND o.state='delivering'))) "
                if has_sdk_executions else
                "AND NOT EXISTS (SELECT 1 FROM kernel_result_outbox o WHERE o.execution_id=e.execution_id AND o.state!='delivered') "
            )
            rows = connection.execute(
                "SELECT e.execution_id FROM kernel_executions e "
                "WHERE e.state IN ('succeeded','failed','timed_out','cancelled','dead') "
                "AND NOT EXISTS (SELECT 1 FROM kernel_budget_samples s WHERE s.execution_id=e.execution_id) "
                + settled_outbox_clause +
                "ORDER BY e.updated_at ASC, e.execution_id ASC"
            ).fetchall()
            anchor_row = (
                connection.execute(
                    "SELECT execution_id, sequence FROM kernel_events ORDER BY sequence DESC LIMIT 1"
                ).fetchone()
                if "kernel_events" in tables
                else None
            )
            anchor_exec = str(anchor_row[0]) if anchor_row is not None else None
            max_seq = int(anchor_row[1]) if anchor_row is not None else 0
            eligible = [str(r[0]) for r in rows]
            if keep_recent_executions > 0:
                eligible = eligible[:-keep_recent_executions]
            if protected_agent_execution_ids:
                eligible = [eid for eid in eligible if eid not in protected_agent_execution_ids]
            settled_ids = [eid for eid in eligible if eid != anchor_exec]
            blocked_all: set[str] = set()
            if eligible:
                if "kernel_budget_sample_receipts" in tables:
                    for start in range(0, len(eligible), 256):
                        chunk = eligible[start : start + 256]
                        placeholders = ",".join("?" for _ in chunk)
                        cur = connection.execute(
                            f"DELETE FROM kernel_budget_sample_receipts WHERE execution_id IN ({placeholders})",
                            chunk,
                        )
                        removed["budget_sample_receipts"] += max(0, cur.rowcount)
                if "kernel_result_outbox" in tables:
                    for start in range(0, len(eligible), 256):
                        chunk = eligible[start : start + 256]
                        placeholders = ",".join("?" for _ in chunk)
                        outbox_pred = "state!='delivering'" if prune_terminal_executions else "state='delivered'"
                        cur = connection.execute(
                            f"DELETE FROM kernel_result_outbox WHERE execution_id IN ({placeholders}) AND {outbox_pred}",
                            chunk,
                        )
                        removed["kernel_result_outbox"] += max(0, cur.rowcount)
                if prune_terminal_executions:
                    for start in range(0, len(eligible), 256):
                        chunk = eligible[start : start + 256]
                        placeholders = ",".join("?" for _ in chunk)
                        if "kernel_events" in tables:
                            connection.execute(
                                f"DELETE FROM kernel_events WHERE execution_id IN ({placeholders}) AND sequence < ?",
                                (*chunk, max_seq),
                            )
                        exec_delete = [eid for eid in chunk if eid != anchor_exec]
                        if exec_delete:
                            ep = ",".join("?" for _ in exec_delete)
                            if "kernel_lifecycle_outbox" in tables and "kernel_lifecycle_producers" in tables:
                                connection.execute(
                                    f"DELETE FROM kernel_lifecycle_outbox WHERE delivered=1 "
                                    f"AND token IN (SELECT token FROM kernel_lifecycle_producers WHERE execution_id IN ({ep}))",
                                    exec_delete,
                                )
                            if "kernel_lifecycle_producers" in tables:
                                open_filter = (
                                    "AND NOT EXISTS (SELECT 1 FROM kernel_lifecycle_outbox o "
                                    "WHERE o.token=kernel_lifecycle_producers.token)"
                                    if "kernel_lifecycle_outbox" in tables
                                    else ""
                                )
                                connection.execute(
                                    f"DELETE FROM kernel_lifecycle_producers WHERE execution_id IN ({ep}) "
                                    f"AND state='closed' {open_filter}",
                                    exec_delete,
                                )
                                blocked = {
                                    str(r[0])
                                    for r in connection.execute(
                                        f"SELECT DISTINCT execution_id FROM kernel_lifecycle_producers WHERE execution_id IN ({ep})",
                                        exec_delete,
                                    ).fetchall()
                                }
                                if blocked:
                                    blocked_all.update(blocked)
                                    exec_delete = [eid for eid in exec_delete if eid not in blocked]
                            if exec_delete:
                                ep = ",".join("?" for _ in exec_delete)
                                if "kernel_effect_events" in tables:
                                    if "kernel_effects" in tables:
                                        connection.execute(
                                            f"DELETE FROM kernel_effect_events WHERE execution_id IN ({ep}) "
                                            f"OR effect_id IN (SELECT effect_id FROM kernel_effects WHERE execution_id IN ({ep}))",
                                            (*exec_delete, *exec_delete),
                                        )
                                    else:
                                        connection.execute(
                                            f"DELETE FROM kernel_effect_events WHERE execution_id IN ({ep})",
                                            exec_delete,
                                        )
                                for child_tbl in (
                                    "kernel_effects",
                                    "kernel_execution_limits",
                                    "kernel_supervision",
                                    "kernel_progress_keys",
                                    "kernel_supervisor_obligations",
                                    "kernel_lifecycle_retired",
                                    "kernel_completion_admissions",
                                    "kernel_completion_intents",
                                    "kernel_completion_authority",
                                    "kernel_completion_delivery_authority",
                                    "kernel_completion_return_witness",
                                    "kernel_copied_legacy_witness",
                                    "kernel_legacy_pending_commands",
                                    "kernel_projection_declarations",
                                    "kernel_managed_executions",
                                ):
                                    if child_tbl in tables:
                                        connection.execute(
                                            f"DELETE FROM {child_tbl} WHERE execution_id IN ({ep})",
                                            exec_delete,
                                        )
                                if "kernel_events" in tables:
                                    connection.execute(
                                        f"DELETE FROM kernel_events WHERE execution_id IN ({ep}) AND sequence < ?",
                                        (*exec_delete, max_seq),
                                    )
                                cur_e = connection.execute(
                                    f"DELETE FROM kernel_executions WHERE execution_id IN ({ep}) "
                                    f"AND NOT EXISTS (SELECT 1 FROM kernel_events ev WHERE ev.execution_id=kernel_executions.execution_id)"
                                    + (
                                        " AND NOT EXISTS (SELECT 1 FROM kernel_lifecycle_producers p WHERE p.execution_id=kernel_executions.execution_id)"
                                        if "kernel_lifecycle_producers" in tables
                                        else ""
                                    ),
                                    exec_delete,
                                )
                                removed["kernel_executions"] += max(0, cur_e.rowcount)
            if blocked_all:
                settled_ids = [eid for eid in settled_ids if eid not in blocked_all]
            if prune_terminal_executions:
                if "kernel_initial_admission_bindings" in tables and "kernel_run_controls" in tables:
                    connection.execute(
                        "DELETE FROM kernel_initial_admission_bindings "
                        "WHERE NOT EXISTS (SELECT 1 FROM kernel_run_controls c WHERE c.run_id=kernel_initial_admission_bindings.run_id)"
                    )
                if "kernel_projection_receipts" in tables:
                    clauses: list[str] = []
                    if "kernel_projection_requirements" in tables:
                        clauses.append(
                            "NOT EXISTS (SELECT 1 FROM kernel_projection_requirements r "
                            "WHERE r.decision_id=kernel_projection_receipts.decision_id)"
                        )
                    if "kernel_revision_installs" in tables:
                        clauses.append(
                            "NOT EXISTS (SELECT 1 FROM kernel_revision_installs i "
                            "WHERE i.decision_id=kernel_projection_receipts.decision_id)"
                        )
                    if clauses:
                        connection.execute(
                            "DELETE FROM kernel_projection_receipts WHERE " + " AND ".join(clauses)
                        )
            lease.check(k_db)
            connection.commit()
            removed["compaction"]["kernel"] = _maybe_compact(
                connection, k_db, vacuum_pages=vacuum_pages, checkpoint_wal=checkpoint_wal
            )
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise
        finally:
            connection.close()

        if o_db_resolved is not None and settled_ids and o_db_resolved.is_file():
            if observation_lease is not None:
                observation_lease.check(o_db_resolved)
            obs_conn = sqlite3.connect(o_db_resolved, timeout=30)
            try:
                obs_conn.execute("BEGIN IMMEDIATE")
                if observation_lease is not None:
                    observation_lease.check(o_db_resolved)
                obs_tables = existing_table_names(obs_conn)
                for start in range(0, len(settled_ids), 256):
                    chunk = settled_ids[start : start + 256]
                    placeholders = ",".join("?" for _ in chunk)
                    if "obs_events" in obs_tables:
                        cur = obs_conn.execute(
                            f"DELETE FROM obs_events WHERE execution_id IN ({placeholders})",
                            chunk,
                        )
                        removed["observation_events"] += max(0, cur.rowcount)
                    for aux in (
                        "obs_current",
                        "obs_phases",
                        "obs_processes",
                        "obs_waits",
                        "obs_policies",
                        "obs_windows",
                        "obs_sources",
                        "obs_collector_scopes",
                        "obs_collectors",
                    ):
                        if aux in obs_tables:
                            obs_conn.execute(
                                f"DELETE FROM {aux} WHERE execution_id IN ({placeholders})",
                                chunk,
                            )
                    if "sdk_child_waits" in obs_tables:
                        obs_conn.execute(
                            f"DELETE FROM sdk_child_waits WHERE parent_execution_id IN ({placeholders}) "
                            "AND state NOT IN ('pending','running')",
                            chunk,
                        )
                    if "sdk_child_requests" in obs_tables:
                        obs_conn.execute(
                            f"DELETE FROM sdk_child_requests WHERE parent_execution_id IN ({placeholders}) "
                            "AND state NOT IN ('pending','running')",
                            chunk,
                        )
                if "obs_outbox" in obs_tables and "obs_episodes" in obs_tables:
                    for start in range(0, len(settled_ids), 256):
                        chunk = settled_ids[start : start + 256]
                        placeholders = ",".join("?" for _ in chunk)
                        cur_ob = obs_conn.execute(
                            f"DELETE FROM obs_outbox WHERE state IN ('bridged','superseded','dead') "
                            f"AND episode_id IN (SELECT episode_id FROM obs_episodes WHERE execution_id IN ({placeholders}))",
                            chunk,
                        )
                        removed["obs_outbox"] += max(0, cur_ob.rowcount)
                        obs_conn.execute(
                            f"DELETE FROM obs_episodes WHERE execution_id IN ({placeholders}) "
                            f"AND NOT EXISTS (SELECT 1 FROM obs_outbox ob WHERE ob.episode_id=obs_episodes.episode_id)",
                            chunk,
                        )
                if observation_lease is not None:
                    observation_lease.check(o_db_resolved)
                obs_conn.commit()
                removed["compaction"]["observation"] = _maybe_compact(
                    obs_conn, o_db_resolved, vacuum_pages=vacuum_pages, checkpoint_wal=checkpoint_wal
                )
            except BaseException:
                if obs_conn.in_transaction:
                    obs_conn.rollback()
                raise
            finally:
                obs_conn.close()

        if settlement_path is not None and settled_ids:
            s_db = Path(settlement_path).expanduser().resolve()
            if s_db.is_file():
                s_conn = sqlite3.connect(s_db, timeout=30)
                try:
                    s_conn.execute("PRAGMA foreign_keys = ON")
                    s_conn.execute("BEGIN IMMEDIATE")
                    s_tables = existing_table_names(s_conn)
                    if "settlement_records" in s_tables:
                        for start in range(0, len(settled_ids), 256):
                            chunk = settled_ids[start : start + 256]
                            placeholders = ",".join("?" for _ in chunk)
                            cur = s_conn.execute(
                                f"DELETE FROM settlement_records WHERE execution_id IN ({placeholders}) AND state='recorded'",
                                chunk,
                            )
                            removed["settlement_records"] += max(0, cur.rowcount)
                            if prune_terminal_executions and "settlement_notes" in s_tables:
                                receipt_clause = (
                                    " AND sequence NOT IN (SELECT note_sequence FROM settlement_lifecycle_receipts)"
                                    if "settlement_lifecycle_receipts" in s_tables
                                    else ""
                                )
                                s_conn.execute(
                                    f"DELETE FROM settlement_notes WHERE execution_id IN ({placeholders}) "
                                    "AND phase NOT IN ('posix_supervisor_identity','posix_worker_containment_handoff','worker_tree_cleanup_observed') "
                                    "AND NOT EXISTS (SELECT 1 FROM settlement_records r WHERE r.execution_id=settlement_notes.execution_id AND r.state!='recorded')"
                                    + receipt_clause,
                                    chunk,
                                )
                    s_conn.commit()
                    removed["compaction"]["settlement"] = _maybe_compact(
                        s_conn, s_db, vacuum_pages=vacuum_pages, checkpoint_wal=checkpoint_wal
                    )
                except BaseException:
                    if s_conn.in_transaction:
                        s_conn.rollback()
                    raise
                finally:
                    s_conn.close()

        if orch_db_resolved is not None and orch_db_resolved.is_file():
            if orchestrator_lease is not None:
                orchestrator_lease.check(orch_db_resolved)
            o_conn = sqlite3.connect(orch_db_resolved, timeout=30)
            o_conn.row_factory = sqlite3.Row
            try:
                o_conn.execute("BEGIN IMMEDIATE")
                o_tables = existing_table_names(o_conn)
                if "sdk_outbox" in o_tables:
                    cur = o_conn.execute(
                        "DELETE FROM sdk_outbox WHERE delivered=1 "
                        "AND NOT EXISTS (SELECT 1 FROM sdk_dispatch_permits p WHERE p.sequence=sdk_outbox.sequence AND p.state!='accepted')"
                    )
                    removed["sdk_outbox"] = max(0, cur.rowcount)
                if "sdk_results" in o_tables:
                    cur = o_conn.execute(
                        "DELETE FROM sdk_results WHERE state='delivered' "
                        "AND NOT EXISTS (SELECT 1 FROM sdk_executions s WHERE s.execution_id=sdk_results.execution_id AND s.active=1)"
                    )
                    removed["sdk_results"] = max(0, cur.rowcount)
                if "notification_inbox_messages" in o_tables and inbox_db_resolved in (None, orch_db_resolved):
                    settled_guard = (
                        " AND NOT EXISTS (SELECT 1 FROM sdk_notifications n "
                        "WHERE n.notification_id=notification_inbox_messages.notification_id AND n.state!='delivered')"
                        if "sdk_notifications" in o_tables
                        else ""
                    )
                    source_guard = (
                        " AND source_id='dispatcher.application.v1'"
                        if inbox_db_resolved is None
                        else ""
                    )
                    cur = o_conn.execute(
                        "DELETE FROM notification_inbox_messages WHERE state='consumed'"
                        + source_guard
                        + settled_guard
                    )
                    removed["notification_inbox_messages"] += max(0, cur.rowcount)
                o_conn.commit()
                if retention_policy is not None and "sdk_runs" in o_tables:
                    run_ids = [
                        str(r[0])
                        for r in o_conn.execute(
                            "SELECT run_id FROM sdk_runs r WHERE NOT EXISTS "
                            "(SELECT 1 FROM sdk_disposed_runs d WHERE d.run_id=r.run_id)"
                        ).fetchall()
                    ]
                    if orchestrator_lease is not None:
                        o_conn.close()
                        o_conn = None
                        for rid in run_ids:
                            p = plan_retention(orch_db_resolved, rid, retention_policy)
                            if p.get("applicable"):
                                res = apply_retention(orch_db_resolved, p, lease=orchestrator_lease)
                                removed["orchestrator_retention"][rid] = res["deleted"]
                        o_conn = sqlite3.connect(orch_db_resolved, timeout=30)
                    else:
                        o_conn.execute("BEGIN IMMEDIATE")
                        for rid in run_ids:
                            removed["orchestrator_retention"][rid] = apply_retention_in_process(
                                o_conn, orch_db_resolved, rid, retention_policy
                            )
                        o_conn.commit()
                if o_conn is not None:
                    removed["compaction"]["orchestrator"] = _maybe_compact(
                        o_conn, orch_db_resolved, vacuum_pages=vacuum_pages, checkpoint_wal=checkpoint_wal
                    )
            except BaseException:
                if o_conn is not None and o_conn.in_transaction:
                    o_conn.rollback()
                raise
            finally:
                if o_conn is not None:
                    o_conn.close()

        if inbox_db_resolved is not None and inbox_db_resolved != orch_db_resolved and inbox_db_resolved.is_file():
            if inbox_lease is not None:
                inbox_lease.check(inbox_db_resolved)
            with storage_participant(inbox_db_resolved, timeout=5.0, lease=inbox_lease):
                i_conn = sqlite3.connect(inbox_db_resolved, timeout=30)
                try:
                    i_conn.execute("BEGIN IMMEDIATE")
                    i_tables = existing_table_names(i_conn)
                    if "notification_inbox_messages" in i_tables:
                        cur = i_conn.execute("DELETE FROM notification_inbox_messages WHERE state='consumed'")
                        removed["notification_inbox_messages"] += max(0, cur.rowcount)
                    i_conn.commit()
                    removed["compaction"]["inbox"] = _maybe_compact(
                        i_conn, inbox_db_resolved, vacuum_pages=vacuum_pages, checkpoint_wal=checkpoint_wal
                    )
                except BaseException:
                    if i_conn.in_transaction:
                        i_conn.rollback()
                    raise
                finally:
                    i_conn.close()

        if a_db is not None and a_db.is_file():
            a_conn = sqlite3.connect(a_db, timeout=30)
            try:
                a_conn.execute("BEGIN IMMEDIATE")
                a_tables = existing_table_names(a_conn)
                active_inv_parts: list[str] = []
                for tbl, states in (
                    ("agent_requests", "('succeeded','failed','cancelled','recovery_required')"),
                    ("agent_nodes", "('succeeded','failed','cancelled','recovery_required')"),
                    ("agent_service_messages", "('settled','cancelled')"),
                    ("agent_task_messages", "('settled','cancelled')"),
                    ("agent_native_ownership", "('cleaned','not_launched')"),
                ):
                    if tbl in a_tables:
                        active_inv_parts.append(f"SELECT invocation_id FROM {tbl} WHERE state NOT IN {states}")
                if "agent_resource_ownership" in a_tables:
                    active_inv_parts.append("SELECT invocation_id FROM agent_resource_ownership WHERE state!='released'")
                active_inv_union = " UNION ".join(active_inv_parts)
                if "agent_supervision_intents" in a_tables:
                    intent_sql = "DELETE FROM agent_supervision_intents WHERE state IN ('superseded','dispatched')"
                    if active_inv_union:
                        intent_sql += f" AND invocation_id NOT IN ({active_inv_union})"
                    cur = a_conn.execute(intent_sql)
                    removed["agent_supervision"] += max(0, cur.rowcount)
                term_inv_parts: list[str] = []
                for tbl in ("agent_requests", "agent_nodes"):
                    if tbl in a_tables:
                        term_inv_parts.append(
                            f"SELECT invocation_id FROM {tbl} WHERE state IN ('succeeded','failed','cancelled','recovery_required')"
                        )
                if "agent_supervision_observations" in a_tables and term_inv_parts:
                    term_inv_union = " UNION ".join(term_inv_parts)
                    obs_sql = f"DELETE FROM agent_supervision_observations WHERE invocation_id IN ({term_inv_union})"
                    if active_inv_union:
                        obs_sql += f" AND invocation_id NOT IN ({active_inv_union})"
                    if "agent_supervision_intents" in a_tables:
                        obs_sql += (
                            " AND NOT EXISTS (SELECT 1 FROM agent_supervision_intents i "
                            "WHERE i.identity=agent_supervision_observations.identity AND i.state='pending')"
                        )
                    cur = a_conn.execute(obs_sql)
                    removed["agent_supervision"] += max(0, cur.rowcount)
                a_conn.commit()
                removed["compaction"]["agent_control"] = _maybe_compact(
                    a_conn, a_db, vacuum_pages=vacuum_pages, checkpoint_wal=checkpoint_wal
                )
            except BaseException:
                if a_conn.in_transaction:
                    a_conn.rollback()
                raise
            finally:
                a_conn.close()

    return removed


def prune_settled_sidecars(
    kernel_path: str | os.PathLike[str],
    *,
    lease: Lease,
    observation_path: str | os.PathLike[str] | None = None,
    observation_lease: Lease | None = None,
    keep_recent_executions: int = 32,
) -> dict[str, int]:
    """Prune settled budget sample receipts and observation event rows under maintenance leases.

    Preserves MAX(kernel_events.sequence), unresolved budget samples, active executions,
    undelivered outbox results, and cleanup/containment settlement evidence.
    """
    result = prune_storage_lifecycle(
        kernel_path,
        lease=lease,
        observation_path=observation_path,
        observation_lease=observation_lease,
        keep_recent_executions=keep_recent_executions,
        vacuum_pages=0,
        checkpoint_wal=False,
        prune_terminal_executions=False,
    )
    return {
        "budget_sample_receipts": result["budget_sample_receipts"],
        "observation_events": result["observation_events"],
    }


__all__ = [
    "RetentionError", "IncompleteRetentionPlan", "StaleRetentionPlan",
    "RetentionPolicy", "plan_retention", "apply_retention",
    "prune_internal_transport_ledgers", "prune_storage_lifecycle", "prune_settled_sidecars",
]
