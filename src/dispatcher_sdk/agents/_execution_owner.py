"""Execution ownership shared by invocation entry and startup recovery."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import json
import os
import socket
import threading
import time
from typing import Any
from uuid import uuid4

import sqlalchemy as sa

from ..core.db import DatabaseManager, sdk_kv_meta
from ..core.errors import WorkspaceBusyError
from ..core.workspace_guard import _is_pid_alive, _process_start_ticks

_NAMESPACE = "agent_execution_owner"
_HOST = socket.gethostname()
_LEASE_TTL = 15.0
_ACTIVE_OWNERS: set[str] = set()
_ACTIVE_OWNERS_LOCK = threading.Lock()


def _owner_key(invocation_id: str) -> tuple[Any, Any]:
    return sdk_kv_meta.c.namespace == _NAMESPACE, sdk_kv_meta.c.k == invocation_id


def _advisory_key(invocation_id: str) -> Any:
    return sa.func.hashtextextended(invocation_id, 194072586)


def _owner_row(conn: sa.Connection, invocation_id: str) -> Any:
    return conn.execute(sa.select(sdk_kv_meta.c.v, sdk_kv_meta.c.updated_at).where(*_owner_key(invocation_id))).first()


def recovery_can_claim(conn: sa.Connection, invocation_id: str) -> bool:
    """Reserve the right to recover until this transaction ends."""
    if conn.dialect.name == "postgresql":
        return bool(conn.scalar(sa.select(sa.func.pg_try_advisory_xact_lock(_advisory_key(invocation_id)))))
    row = _owner_row(conn, invocation_id)
    if row is None:
        return True
    owner = json.loads(row.v)
    local = owner["host"] == _HOST
    pid, owner_id = owner["pid"], owner.get("owner_id")
    if local and pid == os.getpid() and owner_id is not None:
        with _ACTIVE_OWNERS_LOCK:
            return owner_id not in _ACTIVE_OWNERS
    # Older records have no deadline. Their last write starts one lease interval.
    expires_at = owner.get("expires_at", row.updated_at + _LEASE_TTL)
    if local:
        return not _is_pid_alive(pid, owner["start_ticks"])
    return time.time() >= expires_at


def _owned_row(conn: sa.Connection, invocation_id: str, owner_id: str) -> Any:
    row = _owner_row(conn, invocation_id)
    return row if row is not None and json.loads(row.v).get("owner_id") == owner_id else None


def _renew_sqlite_owner(db: DatabaseManager, invocation_id: str, owner_id: str, stop: threading.Event) -> None:
    while not stop.wait(_LEASE_TTL / 3):
        try:
            with db.begin() as conn:
                if stop.is_set():
                    return
                row = _owned_row(conn, invocation_id, owner_id)
                if row is None:
                    return
                owner = json.loads(row.v)
                now = time.time()
                owner["expires_at"] = now + _LEASE_TTL
                conn.execute(sa.update(sdk_kv_meta).where(*_owner_key(invocation_id), sdk_kv_meta.c.v == row.v)
                             .values(v=json.dumps(owner), updated_at=now))
        except sa.exc.OperationalError:
            # A busy database can recover before the next heartbeat. The owner
            # check still prevents a late heartbeat from renewing a successor.
            continue


@contextmanager
def invocation_execution_owner(db: DatabaseManager, invocation_id: str) -> Iterator[None]:
    """Keep ownership through receipts and cleanup, without an open write transaction."""
    if db.target.backend == "postgresql":
        key = _advisory_key(invocation_id)
        with db.connect() as conn:
            # An invocation may outlive a pool checkout. Keep this dedicated connection
            # out of the SDK pool so waiting owners cannot starve regular state writes.
            conn.detach()
            if not conn.scalar(sa.select(sa.func.pg_try_advisory_lock(key))):
                raise WorkspaceBusyError(f"invocation {invocation_id!r} already has an execution owner")
            try:
                conn.commit()
                yield
            finally:
                try:
                    conn.execute(sa.select(sa.func.pg_advisory_unlock(key)))
                    conn.commit()
                except BaseException:
                    conn.invalidate()
                    raise
        return

    pid, owner_id = os.getpid(), uuid4().hex
    stop = threading.Event()
    renew = threading.Thread(target=_renew_sqlite_owner, args=(db, invocation_id, owner_id, stop), daemon=True)
    with _ACTIVE_OWNERS_LOCK:
        _ACTIVE_OWNERS.add(owner_id)
    try:
        with db.begin() as conn:
            if not recovery_can_claim(conn, invocation_id):
                raise WorkspaceBusyError(f"invocation {invocation_id!r} already has an execution owner")
            now = time.time()
            owner = json.dumps({
                "owner_id": owner_id, "host": _HOST, "pid": pid, "start_ticks": _process_start_ticks(pid),
                "expires_at": now + _LEASE_TTL,
            })
            conn.execute(sa.delete(sdk_kv_meta).where(*_owner_key(invocation_id)))
            conn.execute(sa.insert(sdk_kv_meta).values(namespace=_NAMESPACE, k=invocation_id, v=owner, updated_at=now))
        try:
            renew.start()
            yield
        finally:
            stop.set()
            if renew.ident is not None:
                renew.join()
            with db.begin() as conn:
                row = _owned_row(conn, invocation_id, owner_id)
                if row is not None:
                    conn.execute(sa.delete(sdk_kv_meta).where(*_owner_key(invocation_id), sdk_kv_meta.c.v == row.v))
    finally:
        with _ACTIVE_OWNERS_LOCK:
            _ACTIVE_OWNERS.discard(owner_id)
