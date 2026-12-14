"""Active workflow-run lease exclusivity and atomic wait/park coordination."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import socket
import threading
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import sdk_kv_meta, upsert_row, validate_column_value, wf_runs, wf_tickets, wf_waits
from ._definitions import definitions_for
from ..core.errors import WorkspaceBusyError, canonical_json
from ..core.workspace_guard import _is_pid_alive, _process_start_ticks
from .contracts import ContractError, WorkflowError

_LEASE_NS = "wf_run_lease"
_DRIVER_HISTORY_NS = "wf_driver_history"
_HOSTNAME = socket.gethostname()


def _host_boot_id() -> str | None:
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip() or None
    except OSError:
        return None


def _current_pid_namespace() -> str | None:
    try:
        return os.readlink("/proc/self/ns/pid")
    except OSError:
        return None
_ACTIVE_OWNERS_LOCK = threading.Lock()
_ACTIVE_OWNERS: dict[str, DriverLease] = {}
_TERMINAL_RUN_STATES = ("succeeded", "failed", "cancelled", "parked_action_required")


class LeaseLostError(WorkflowError):
    """The current execution no longer owns the Run."""


@dataclass(frozen=True)
class DriverLease:
    database_url: str
    run_id: str
    owner_id: str
    driver_epoch: int
    reopen_epoch: int
    request: Any
    cancel_event: threading.Event = field(default_factory=threading.Event)


def signal_superseded_drivers(database_url: str, run_id: str, reopen_epoch: int) -> None:
    with _ACTIVE_OWNERS_LOCK:
        for lease in _ACTIVE_OWNERS.values():
            if (lease.database_url, lease.run_id) == (database_url, run_id) and lease.reopen_epoch < reopen_epoch:
                lease.cancel_event.set()


def _dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _is_lease_active(doc: dict[str, Any], *, owner_id: str, now: float) -> bool:
    ex_owner = str(doc.get("owner_id") or "")
    if not ex_owner or ex_owner == owner_id:
        return False
    ex_host = str(doc.get("host") or "")
    ex_pid = doc.get("pid")
    ex_ticks = doc.get("start_ticks")
    expires_at = float(doc.get("expires_at") or 0.0)
    if ex_host == _HOSTNAME and ex_pid == os.getpid():
        with _ACTIVE_OWNERS_LOCK:
            return ex_owner in _ACTIVE_OWNERS
    if now >= expires_at:
        return False
    if ex_host == _HOSTNAME and isinstance(ex_pid, int):
        return _is_pid_alive(ex_pid, ex_ticks if isinstance(ex_ticks, int) else None)
    return True


def _lease_key(run_id: str) -> Any:
    return (sdk_kv_meta.c.namespace == _LEASE_NS, sdk_kv_meta.c.k == run_id)


def acquire_run_lease(
    store: Any, run_id: str, owner_id: str, *, request_json: str, ttl: float = 15.0
) -> DriverLease | None:
    """Lock the Run, check admission, and capture its request and execution generation."""
    lease = None
    try:
        with store.transaction() as conn:
            row = store.lock_run(conn, run_id, control=True)
            if canonical_json(row["request_json"]) != request_json:
                raise ContractError(f"workflow run_id {run_id!r} already exists with different parameters")
            if row["status"] in _TERMINAL_RUN_STATES:
                return None
            now = time.time()
            raw = conn.execute(sa.select(sdk_kv_meta.c.v).where(*_lease_key(run_id))).scalar_one_or_none()
            if raw is not None:
                try:
                    existing = json.loads(raw)
                except ValueError:
                    existing = None
                if isinstance(existing, dict) and _is_lease_active(existing, owner_id=owner_id, now=now):
                    raise WorkspaceBusyError(f"workflow run {run_id!r} is already actively executing")
            lease = DriverLease(
                store.db.target.url, run_id, owner_id, int(row["driver_epoch"]) + 1,
                int(row["reopen_epoch"]), row["request_json"],
            )
            pid = os.getpid()
            ticks = _process_start_ticks(pid)
            doc = {
                "owner_id": owner_id, "host": _HOSTNAME, "pid": pid,
                "start_ticks": ticks, "expires_at": now + ttl,
            }
            hist_doc = {
                "driver_epoch": lease.driver_epoch,
                "reopen_epoch": lease.reopen_epoch,
                "owner_id": owner_id,
                "host": _HOSTNAME,
                "pid": pid,
                "start_ticks": ticks,
                "boot_id": _host_boot_id(),
                "pid_namespace": _current_pid_namespace(),
                "acquired_at": now,
                "released_at": None,
            }
            conn.execute(sa.delete(sdk_kv_meta).where(*_lease_key(run_id)))
            conn.execute(sa.insert(sdk_kv_meta).values(namespace=_LEASE_NS, k=run_id, v=_dumps(doc), updated_at=now))
            upsert_row(
                conn,
                sdk_kv_meta,
                values={"namespace": _DRIVER_HISTORY_NS, "k": run_id, "v": _dumps(hist_doc), "updated_at": now},
                conflict_cols=("namespace", "k"),
            )
            conn.execute(sa.update(wf_runs).where(wf_runs.c.run_id == run_id).values(
                driver_owner=owner_id, driver_epoch=lease.driver_epoch,
            ))
            with _ACTIVE_OWNERS_LOCK:
                _ACTIVE_OWNERS[owner_id] = lease
        return lease
    except BaseException:
        if lease is not None:
            with _ACTIVE_OWNERS_LOCK:
                _ACTIVE_OWNERS.pop(lease.owner_id, None)
        raise


def heartbeat_run_lease(store: Any, lease: DriverLease, *, ttl: float = 15.0) -> bool:
    try:
        with store.using_lease(lease), store.run_transaction(lease.run_id) as conn:
            raw = conn.execute(sa.select(sdk_kv_meta.c.v).where(*_lease_key(lease.run_id))).scalar_one_or_none()
            if raw is None:
                return False
            doc = json.loads(raw)
            if doc.get("owner_id") != lease.owner_id:
                return False
            now = time.time()
            doc["expires_at"] = now + ttl
            conn.execute(sa.update(sdk_kv_meta).where(*_lease_key(lease.run_id)).values(v=_dumps(doc), updated_at=now))
            return True
    except LeaseLostError:
        return False


def release_run_lease(store: Any, lease: DriverLease) -> None:
    try:
        with store.transaction() as conn:
            res = conn.execute(
                sa.update(wf_runs)
                .where(wf_runs.c.run_id == lease.run_id, wf_runs.c.driver_owner == lease.owner_id,
                       wf_runs.c.driver_epoch == lease.driver_epoch)
                .values(driver_owner=None)
            )
            if res.rowcount == 1:
                conn.execute(sa.delete(sdk_kv_meta).where(*_lease_key(lease.run_id)))
                hist_key = (sdk_kv_meta.c.namespace == _DRIVER_HISTORY_NS, sdk_kv_meta.c.k == lease.run_id)
                raw_hist = conn.execute(sa.select(sdk_kv_meta.c.v).where(*hist_key)).scalar_one_or_none()
                if raw_hist is not None:
                    try:
                        hist = json.loads(raw_hist)
                    except ValueError:
                        hist = None
                    if isinstance(hist, dict) and hist.get("owner_id") == lease.owner_id:
                        now = time.time()
                        hist["released_at"] = now
                        conn.execute(sa.update(sdk_kv_meta).where(*hist_key).values(v=_dumps(hist), updated_at=now))
    finally:
        with _ACTIVE_OWNERS_LOCK:
            _ACTIVE_OWNERS.pop(lease.owner_id, None)


def clear_run_lease_record(conn: sa.Connection, run_id: str) -> None:
    """Clear the legacy lease record while the caller holds the parent Run row."""
    conn.execute(sa.delete(sdk_kv_meta).where(*_lease_key(run_id)))


def release_wait_atomic(store: Any, run_id: str, wait_key: str, payload: Any = None) -> bool:
    """Atomically release a wait gate, unblock waiting tickets, and resume waiting runs in one transaction."""
    validate_column_value(wf_waits.c.payload_json, payload)
    now = time.time()
    with store.run_transaction(run_id, control=True) as conn:
        w_stmt = sa.select(wf_waits.c.state).where(
            wf_waits.c.run_id == run_id,
            wf_waits.c.wait_key == wait_key,
        )
        if conn.dialect.name == "postgresql":
            w_stmt = w_stmt.with_for_update()
        w_row = conn.execute(w_stmt).first()
        if w_row is None:
            return False
        was_open = str(w_row[0]) == "open"
        if was_open:
            conn.execute(
                sa.update(wf_waits)
                .where(
                    wf_waits.c.run_id == run_id,
                    wf_waits.c.wait_key == wait_key,
                    wf_waits.c.state == "open",
                )
                .values(state="released", payload_json=payload, released_at=now)
            )

        t_stmt = sa.select(
            wf_tickets.c.ticket_id,
            wf_tickets.c.kind,
            wf_tickets.c.current_rev,
            wf_tickets.c.settled_rev,
            wf_tickets.c.error_json,
        ).where(wf_tickets.c.run_id == run_id, wf_tickets.c.state == "waiting")
        if conn.dialect.name == "postgresql":
            t_stmt = t_stmt.with_for_update()
        rows = conn.execute(t_stmt).mappings().all()
        unblocked = 0
        for r in rows:
            err = r["error_json"] or {}
            if err.get("wait_key") != wait_key:
                continue
            values: dict[str, Any] = {"state": "pending", "error_json": None, "updated_at": now}
            if r["kind"] == "decision":
                values["current_rev"] = max(int(r["current_rev"]), int(r["settled_rev"])) + 1
            conn.execute(
                sa.update(wf_tickets)
                .where(
                    wf_tickets.c.run_id == run_id,
                    wf_tickets.c.ticket_id == r["ticket_id"],
                    wf_tickets.c.state == "waiting",
                )
                .values(**values)
            )
            unblocked += 1

        if was_open or unblocked > 0:
            conn.execute(
                sa.update(wf_runs)
                .where(wf_runs.c.run_id == run_id, wf_runs.c.status == "waiting")
                .values(status="running", updated_at=now)
            )
        return bool(was_open or unblocked > 0)


def park_run_waiting_if_blocked(
    store: Any,
    run_id: str,
    known_pending_ids: frozenset[str] = frozenset(),
) -> bool:
    """Atomically park a run as `waiting` only if waits remain open and no new pending/running work appeared."""
    now = time.time()
    with store.run_transaction(run_id) as conn:
        r_stmt = sa.select(wf_runs.c.status).where(wf_runs.c.run_id == run_id)
        if conn.dialect.name == "postgresql":
            r_stmt = r_stmt.with_for_update()
        r_row = conn.execute(r_stmt).first()
        if r_row is None or str(r_row[0]) != "running":
            return False

        tickets = (
            conn.execute(
                sa.select(wf_tickets.c.ticket_id, wf_tickets.c.state).where(wf_tickets.c.run_id == run_id)
            )
            .mappings()
            .all()
        )
        if any(str(t["state"]) == "running" for t in tickets):
            return False
        if any(str(t["state"]) == "pending" and str(t["ticket_id"]) not in known_pending_ids for t in tickets):
            return False
        has_waiting_ticket = any(str(t["state"]) == "waiting" for t in tickets)
        has_open_wait = (
            conn.execute(
                sa.select(wf_waits.c.wait_key)
                .where(wf_waits.c.run_id == run_id, wf_waits.c.state == "open")
                .limit(1)
            ).first()
            is not None
        )
        if not (has_waiting_ticket or has_open_wait):
            return False

        res = conn.execute(
            sa.update(wf_runs)
            .where(wf_runs.c.run_id == run_id, wf_runs.c.status == "running")
            .values(status="waiting", revision=wf_runs.c.revision + 1, updated_at=now)
        )
        return int(res.rowcount or 0) > 0


def subworkflow_waiter_pending(wt: Mapping[str, Any] | None) -> bool:
    if wt is None or wt["state"] == "faulted":
        return False
    return wt["state"] != "settled" or wt["settled_rev"] < wt["current_rev"]


def ready_tickets_for_run(engine: Any, run_id: str) -> list[dict[str, Any]]:
    tickets = engine.store.list_tickets(run_id)
    by_id = {t["ticket_id"]: t for t in tickets}
    driver_epoch = engine.store.current_driver_epoch(run_id)
    ready: list[dict[str, Any]] = []
    for t in tickets:
        if t["state"] != "pending":
            continue
        if t["kind"] == "subworkflow":
            with engine._lock:
                known_subwf = str(t["role"]) in definitions_for(run_id).subworkflows
                waiters = set(engine._subworkflow_waiters.get((run_id, driver_epoch, t["ticket_id"]), ()))
            if not known_subwf:
                anc = by_id.get(str(t.get("scope_path") or ""))
                if anc is not None and anc["kind"] == "subworkflow" and anc["state"] in ("pending", "running"):
                    continue
            if waiters:
                has_invalidated = any(
                    (wt := by_id.get(w_tid)) is not None and wt["state"] == "invalidated"
                    for w_tid in waiters
                )
                still_waiting = not has_invalidated and any(
                    subworkflow_waiter_pending(by_id.get(w_tid))
                    for w_tid in waiters
                )
                if still_waiting:
                    continue
                with engine._lock:
                    engine._subworkflow_waiters.pop((run_id, driver_epoch, t["ticket_id"]), None)
        else:
            with engine._lock:
                known_callable = str(t["role"]) in definitions_for(run_id).callables
            if not known_callable:
                anc = by_id.get(str(t.get("scope_path") or ""))
                if anc is not None and anc["kind"] == "subworkflow" and anc["state"] in ("pending", "running"):
                    continue
        deps_ready = True
        for up_tid, up_rev in t["input_lineage"]:
            up = by_id.get(up_tid)
            if (
                up is None
                or up["state"] != "settled"
                or up["settled_rev"] != up_rev
                or up["current_rev"] != up_rev
            ):
                deps_ready = False
                break
        if deps_ready:
            ready.append(t)
    return ready


__all__ = [
    "acquire_run_lease",
    "heartbeat_run_lease",
    "park_run_waiting_if_blocked",
    "ready_tickets_for_run",
    "release_run_lease",
    "release_wait_atomic",
    "subworkflow_waiter_pending",
]
