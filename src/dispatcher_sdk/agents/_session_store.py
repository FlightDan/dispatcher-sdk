"""Durable session message checkpoint, commit, and rollback helpers for BashHarnessAdapter."""

from __future__ import annotations

from contextvars import ContextVar
import json
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import DatabaseManager, sdk_sessions, upsert_row

from ..core._tables import session_turns
from ..core.errors import WorkspaceBusyError

_SESSION_MISSING: Any = object()
_current_turn: ContextVar[tuple[str, str, int] | None] = ContextVar("sdk_session_turn", default=None)


def protect_session_write(conn: sa.Connection, session_id: str) -> None:
    row = conn.execute(sa.select(session_turns).where(session_turns.c.session_id == session_id)
                       .with_for_update()).mappings().first()
    turn = _current_turn.get()
    if turn is not None and turn[0] == session_id:
        if row is None or (row["owner"], row["generation"]) != turn[1:]:
            raise WorkspaceBusyError("session turn was superseded")
    elif row is not None and row["owner"] is not None:
        raise WorkspaceBusyError(f"session {session_id!r} is processing another turn")



def _load_session_messages(
    db: DatabaseManager | None,
    *,
    session_id: str | None,
    agent: str,
    round_key: str,
) -> list[dict[str, Any]]:
    del agent
    if db is None or not session_id:
        return []
    with db.begin() as conn:
        protect_session_write(conn, session_id)
        row = conn.execute(
            sa.select(sdk_sessions.c.messages_json, sdk_sessions.c.metadata_json).where(
                sdk_sessions.c.session_key == session_id
            )
        ).first()
        if row is None:
            return []
        meta = dict(row[1]) if isinstance(row[1], dict) else {}
        round_base = meta.get("round_base") if isinstance(meta, dict) else None
        if isinstance(round_base, dict) and round_key in round_base:
            saved = round_base[round_key]
            return json.loads(json.dumps(saved)) if isinstance(saved, list) else []
        loaded = row[0] if isinstance(row[0], list) else []
        base_msgs = json.loads(json.dumps(loaded)) if loaded else []
        if not isinstance(meta, dict):
            meta = {}
        rb = dict(meta.get("round_base") or {})
        rb[round_key] = base_msgs
        meta["round_base"] = rb
        conn.execute(
            sa.update(sdk_sessions)
            .where(sdk_sessions.c.session_key == session_id)
            .values(metadata_json=meta, updated_at=time.time())
        )
        return base_msgs


def _save_session_messages(
    db: DatabaseManager | None,
    *,
    session_id: str,
    agent: str,
    messages: list[dict[str, Any]],
    invocation_id: str | None = None,
    pre_inv_base: list[dict[str, Any]] | None = None,
) -> None:
    if db is None:
        return
    with db.begin() as conn:
        protect_session_write(conn, session_id)
        existing = conn.execute(
            sa.select(sdk_sessions.c.metadata_json).where(sdk_sessions.c.session_key == session_id)
        ).first()
        meta_val = dict(existing[0]) if existing and isinstance(existing[0], dict) else {}
        if invocation_id is not None and pre_inv_base is not None:
            inv_base = dict(meta_val.get("inv_base") or {}) if isinstance(meta_val.get("inv_base"), dict) else {}
            inv_base.setdefault(invocation_id, pre_inv_base)
            meta_val["inv_base"] = inv_base
        upsert_row(
            conn,
            sdk_sessions,
            values={
                "session_key": session_id,
                "agent": agent,
                "instance_key": None,
                "native_session_id": session_id,
                "config_epoch": "1",
                "state": "active",
                "messages_json": messages,
                "metadata_json": meta_val,
                "updated_at": time.time(),
            },
            conflict_cols=("session_key",),
        )


def reset_session_messages(db: DatabaseManager | None, *, session_id: str | None) -> None:
    """Clear persisted session conversation and rollback checkpoints for a fresh invocation."""
    if db is None or not session_id:
        return
    with db.begin() as conn:
        protect_session_write(conn, session_id)
        conn.execute(
            sa.update(sdk_sessions)
            .where(sdk_sessions.c.session_key == session_id)
            .values(messages_json=[], metadata_json={}, updated_at=time.time())
        )


def commit_invocation_session(
    db: DatabaseManager | None,
    *,
    session_id: str | None,
    invocation_id: str,
) -> None:
    """Drop ephemeral invocation rollback checkpoints once outputs commit cleanly."""
    if db is None or not session_id:
        return
    with db.begin() as conn:
        protect_session_write(conn, session_id)
        existing = conn.execute(
            sa.select(sdk_sessions.c.metadata_json).where(sdk_sessions.c.session_key == session_id)
        ).first()
        if existing is None or not isinstance(existing[0], dict):
            return
        meta_val = dict(existing[0])
        inv_base = dict(meta_val.get("inv_base") or {}) if isinstance(meta_val.get("inv_base"), dict) else {}
        round_base = dict(meta_val.get("round_base") or {}) if isinstance(meta_val.get("round_base"), dict) else {}
        changed = False
        if inv_base.pop(invocation_id, None) is not None:
            changed = True
        for rk in [k for k in round_base if str(k).startswith(f"{invocation_id}:")]:
            round_base.pop(rk, None)
            changed = True
        if not changed:
            return
        if inv_base:
            meta_val["inv_base"] = inv_base
        else:
            meta_val.pop("inv_base", None)
        if round_base:
            meta_val["round_base"] = round_base
        else:
            meta_val.pop("round_base", None)
        conn.execute(
            sa.update(sdk_sessions)
            .where(sdk_sessions.c.session_key == session_id)
            .values(metadata_json=meta_val, updated_at=time.time())
        )


def rollback_invocation_session(
    db: DatabaseManager | None,
    *,
    session_id: str | None,
    invocation_id: str,
) -> None:
    """Restore session messages to pre-invocation state when an invocation fails or is interrupted."""
    if db is None or not session_id:
        return
    with db.begin() as conn:
        protect_session_write(conn, session_id)
        row = conn.execute(
            sa.select(sdk_sessions.c.messages_json, sdk_sessions.c.metadata_json).where(
                sdk_sessions.c.session_key == session_id
            )
        ).first()
        if row is None:
            return
        meta_val = dict(row[1]) if isinstance(row[1], dict) else {}
        inv_base = dict(meta_val.get("inv_base") or {}) if isinstance(meta_val.get("inv_base"), dict) else {}
        round_base = dict(meta_val.get("round_base") or {}) if isinstance(meta_val.get("round_base"), dict) else {}
        restored = inv_base.pop(invocation_id, _SESSION_MISSING)
        if restored is _SESSION_MISSING:
            restored = round_base.pop(f"{invocation_id}:0", _SESSION_MISSING)
        for rk in [k for k in round_base if str(k).startswith(f"{invocation_id}:")]:
            round_base.pop(rk, None)
        if inv_base:
            meta_val["inv_base"] = inv_base
        else:
            meta_val.pop("inv_base", None)
        if round_base:
            meta_val["round_base"] = round_base
        else:
            meta_val.pop("round_base", None)
        values: dict[str, Any] = {"metadata_json": meta_val, "updated_at": time.time()}
        if restored is not _SESSION_MISSING and isinstance(restored, list):
            values["messages_json"] = restored
        conn.execute(
            sa.update(sdk_sessions)
            .where(sdk_sessions.c.session_key == session_id)
            .values(**values)
        )


__all__ = [
    "_load_session_messages",
    "_save_session_messages",
    "commit_invocation_session",
    "reset_session_messages",
    "rollback_invocation_session",
]
