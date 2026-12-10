"""Default-deny ACL checks and durable PermissionJournal with cascading subtree revocation."""

from __future__ import annotations

from collections.abc import Callable
import time
from typing import Any

import sqlalchemy as sa

from ..core.db import (
    DatabaseManager,
    sdk_invocations,
    sdk_permission_decisions,
    sdk_permissions,
    upsert_row,
)
from ..core.errors import AgentConflictError, PermissionRevokedError, canonical_json


def _identifier(value: str, label: str) -> str:
    if type(value) is not str or not value.strip() or len(value) > 256 or "\x00" in value:
        raise ValueError(f"{label} must be a non-empty string of at most 256 characters")
    return value


def check_access(
    target_cfg: dict[str, Any],
    *,
    action: str,
    caller_agent: str | None,
    target_agent: str,
) -> None:
    """Enforce default-deny ACL on target role (`invoke`, `send`, `read_artifacts`, `cancel`, `resume`)."""
    if caller_agent is None:
        return  # Trusted host root invocation
    allowed = target_cfg.get("access", {}).get(action, [])
    if "*" not in allowed and caller_agent not in allowed:
        raise PermissionError(
            f"agent {caller_agent!r} lacks {action!r} permission on target {target_agent!r}"
        )


class PermissionJournal:
    """Durable host permission revocations with cascading active-subtree cancellation."""

    def __init__(self, db: DatabaseManager) -> None:
        self.db = db

    def status(self, agent: str) -> dict[str, Any]:
        _identifier(agent, "agent")
        with self.db.connect() as conn:
            row = conn.execute(
                sa.select(sdk_permissions.c.generation, sdk_permissions.c.denied).where(sdk_permissions.c.agent == agent)
            ).first()
            return {
                "agent": agent,
                "denied": bool(row[1]) if row else False,
                "generation": int(row[0]) if row else 0,
            }

    def assert_allowed_in_tx(self, conn: sa.Connection, agent: str) -> None:
        _identifier(agent, "agent")
        if conn.dialect.name == "postgresql":
            upsert_row(
                conn,
                sdk_permissions,
                values={"agent": agent, "generation": 0, "denied": 0, "updated_at": time.time()},
                conflict_cols=("agent",),
                update_cols=(),
            )
            stmt = sa.select(sdk_permissions.c.denied).where(sdk_permissions.c.agent == agent).with_for_update(read=True)
        else:
            stmt = sa.select(sdk_permissions.c.denied).where(sdk_permissions.c.agent == agent)
        row = conn.execute(stmt).first()
        if row and bool(row[0]):
            raise PermissionRevokedError(f"agent {agent!r} permissions have been revoked")

    def assert_allowed(self, agent: str) -> None:
        if self.status(agent)["denied"]:
            raise PermissionRevokedError(f"agent {agent!r} permissions have been revoked")

    def decide(
        self,
        agent: str,
        *,
        action: str,
        request_id: str,
        reason: str | None = None,
        on_revoke_invocation: Callable[[str], None] | None = None,
    ) -> dict[str, Any]:
        _identifier(agent, "agent")
        _identifier(request_id, "request_id")
        if action not in ("revoke", "restore"):
            raise ValueError("action must be 'revoke' or 'restore'")
        if reason is not None and (type(reason) is not str or not reason.strip() or len(reason) > 4096 or "\x00" in reason):
            raise ValueError("reason must be null or a non-empty string")
        now = time.time()
        content_obj = {"agent": agent, "action": action, "reason": reason}
        content = canonical_json(content_obj)

        cancelled_targets: list[str] = []
        with self.db.begin() as conn:
            old = conn.execute(
                sa.select(sdk_permission_decisions.c.content_json, sdk_permission_decisions.c.receipt_json).where(
                    sdk_permission_decisions.c.request_id == request_id
                )
            ).first()
            if old is not None:
                if canonical_json(old[0]) != content:
                    raise AgentConflictError("permission request_id already has different content")
                return dict(old[1])

            upsert_row(
                conn,
                sdk_permissions,
                values={"agent": agent, "generation": 0, "denied": 0, "updated_at": now},
                conflict_cols=("agent",),
                update_cols=(),
            )
            cur_stmt = sa.select(sdk_permissions.c.generation).where(sdk_permissions.c.agent == agent)
            if conn.dialect.name == "postgresql":
                cur_stmt = cur_stmt.with_for_update()
            cur_row = conn.execute(cur_stmt).one()
            prev_gen = int(cur_row[0])
            generation = prev_gen + 1
            denied = action == "revoke"
            res_perm = conn.execute(
                sa.update(sdk_permissions)
                .where(sdk_permissions.c.agent == agent, sdk_permissions.c.generation == prev_gen)
                .values(generation=generation, denied=int(denied), updated_at=now)
            )
            if int(res_perm.rowcount or 0) != 1:
                raise AgentConflictError("concurrent permission modification")

            if denied:
                # Find all matching invocations for `agent` and walk descendant subtree in Python (portable SQLite/PG)
                inv_stmt = sa.select(
                    sdk_invocations.c.invocation_id,
                    sdk_invocations.c.agent,
                    sdk_invocations.c.parent_invocation_id,
                    sdk_invocations.c.state,
                )
                if conn.dialect.name == "postgresql":
                    inv_stmt = inv_stmt.with_for_update()
                rows = conn.execute(inv_stmt).all()
                children_by_parent: dict[str, list[str]] = {}
                state_by_id: dict[str, str] = {}
                seeds: list[str] = []
                for inv_id, inv_agent, parent_id, st in rows:
                    state_by_id[str(inv_id)] = str(st)
                    if parent_id:
                        children_by_parent.setdefault(str(parent_id), []).append(str(inv_id))
                    if inv_agent == agent:
                        seeds.append(str(inv_id))
                subtree: set[str] = set()
                stack = list(seeds)
                while stack:
                    cur = stack.pop()
                    if cur in subtree:
                        continue
                    subtree.add(cur)
                    stack.extend(children_by_parent.get(cur, ()))
                active_ids = sorted(
                    inv_id
                    for inv_id in subtree
                    if state_by_id.get(inv_id) not in ("succeeded", "failed", "cancelled", "resolved_succeeded", "resolved_failed")
                )
                if active_ids:
                    conn.execute(
                        sa.update(sdk_invocations)
                        .where(sdk_invocations.c.invocation_id.in_(active_ids))
                        .values(cancel_requested=1, updated_at=now)
                    )
                    cancelled_targets.extend(active_ids)

            receipt = {
                "request_id": request_id,
                "agent": agent,
                "action": action,
                "reason": reason,
                "generation": generation,
                "denied": denied,
                "invocation_ids": cancelled_targets,
            }
            conn.execute(
                sa.insert(sdk_permission_decisions).values(
                    request_id=request_id,
                    agent=agent,
                    action=action,
                    reason=reason,
                    content_json=content_obj,
                    receipt_json=receipt,
                    created_at=now,
                )
            )

        if on_revoke_invocation is not None:
            for inv_id in cancelled_targets:
                on_revoke_invocation(inv_id)

        return receipt


def authorized_read_artifacts(app: Any, invocation_id: str, *, caller_agent: str | None = None) -> dict[str, Any]:
    """Read invocation artifacts while enforcing default-deny `read_artifacts` ACL."""
    row = app.get_invocation(invocation_id)
    if row is None:
        raise KeyError(invocation_id)
    target_agent = str(row["agent"])
    check_access(app._agents[target_agent], action="read_artifacts", caller_agent=caller_agent, target_agent=target_agent)
    return dict(row.get("artifacts") or {})


def authorized_cancel(app: Any, invocation_id: str, *, caller_agent: str | None = None) -> None:
    """Cancel an invocation subtree while enforcing default-deny `cancel` ACL."""
    from ._runtime_support import cancel_invocation_tree

    if caller_agent is not None:
        row = app.get_invocation(invocation_id)
        if row is not None:
            target_agent = str(row["agent"])
            check_access(app._agents[target_agent], action="cancel", caller_agent=caller_agent, target_agent=target_agent)
    cancel_invocation_tree(app, invocation_id)


__all__ = [
    "PermissionJournal",
    "PermissionRevokedError",
    "authorized_cancel",
    "authorized_read_artifacts",
    "check_access",
]
