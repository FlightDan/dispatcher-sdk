"""Lifecycle, trigger, cancellation, enqueue, and wait helpers for AgentApp."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
import contextvars
from pathlib import Path
import threading
import time
from typing import TYPE_CHECKING, Any

from dbos import DBOS, SetWorkflowID, SetWorkflowTimeout
import sqlalchemy as sa

from ..core.db import sdk_budgets, sdk_intents, sdk_invocations, sdk_permissions, validate_column_value
from ..core.errors import RecoveryRequiredError, WorkspaceBusyError
from ..core._tables import run_cancel_targets, session_turns
from ..core.db import upsert_row
from ._session_store import _current_turn
from ._execution_owner import recovery_can_claim
from ._state_triggers import dispatch_state_triggers, persist_state_triggers, start_schedule_loop
from ._termination import TERMINAL_INVOCATION_STATES, resolve_invocation_recovery
from .host_services import pack_invocation_output

if TYPE_CHECKING:
    from .app import AgentApp


_BEFORE_INVOCATION_WRITE: contextvars.ContextVar[Callable[[sa.Connection], None] | None] = (
    contextvars.ContextVar("before_invocation_write", default=None)
)


def check_invocation_write(conn: sa.Connection) -> None:
    guard = _BEFORE_INVOCATION_WRITE.get()
    if guard is not None:
        guard(conn)


_RECOVERABLE_INTENTS = ("performing", "indeterminate", "recovery_required")


def recover_invocation_intents(
    app: AgentApp, invocation_id: str, *, owns_execution: bool = False,
) -> tuple[list[str], bool]:
    """Reconcile unresolved Intents under an execution claim, or only if the owner is absent."""
    with app.db.begin() as conn:
        if not owns_execution and not recovery_can_claim(conn, invocation_id):
            return [], False
        records = conn.execute(
            sa.select(sdk_intents)
            .where(sdk_intents.c.invocation_id == invocation_id, sdk_intents.c.state.in_(_RECOVERABLE_INTENTS))
            .order_by(sdk_intents.c.created_at, sdk_intents.c.intent_key)
        ).mappings().all()
        blocked: list[str] = []
        for row in records:
            latest = app.db.recover_intent(conn, dict(row))
            if latest is not None and latest.state == "recovery_required":
                blocked.append(latest.intent_key)
        if not blocked:
            return [], False
        changed = conn.execute(
            sa.update(sdk_invocations)
            .where(
                sdk_invocations.c.invocation_id == invocation_id,
                sdk_invocations.c.state.notin_((*TERMINAL_INVOCATION_STATES, "recovery_required")),
            )
            .values(state="recovery_required", updated_at=time.time(),
                    error_json={"type": "RecoveryRequiredError", "intent_key": blocked[0]})
        )
        return blocked, changed.rowcount == 1


def reconcile_app_startup(app: AgentApp) -> dict[str, list[str]]:
    with app.db.connect() as conn:
        candidates: list[str] = list(conn.execute(
            sa.select(sdk_intents.c.invocation_id).join(sdk_invocations, sdk_invocations.c.invocation_id == sdk_intents.c.invocation_id)
            .where(sdk_intents.c.state.in_(_RECOVERABLE_INTENTS), sdk_invocations.c.application_key == app.application_key).distinct()
        ).scalars())
    recovered_intents: list[str] = []
    recovered_invs: list[str] = []
    for invocation_id in candidates:
        blockers, changed = recover_invocation_intents(app, invocation_id)
        recovered_intents.extend(blockers)
        if changed:
            recovered_invs.append(invocation_id)
    return {"recovery_intents": recovered_intents, "recovered_invocations": recovered_invs}


def mark_invocation_running(app: AgentApp, invocation_id: str) -> None:
    with app.db.begin() as conn:
        inv_stmt = sa.select(sdk_invocations.c.agent).where(sdk_invocations.c.invocation_id == invocation_id)
        if conn.dialect.name == "postgresql":
            inv_stmt = inv_stmt.with_for_update()
        role_row = conn.execute(inv_stmt).first()
        if role_row is None:
            raise RuntimeError("invocation cancelled")
        denied = conn.execute(
            sa.select(sdk_permissions.c.denied).where(sdk_permissions.c.agent == str(role_row[0]))
        ).scalar_one_or_none()
        if denied:
            conn.execute(
                sa.update(sdk_invocations)
                .where(
                    sdk_invocations.c.invocation_id == invocation_id,
                    sdk_invocations.c.state.notin_(TERMINAL_INVOCATION_STATES),
                )
                .values(cancel_requested=1, updated_at=time.time())
            )
            raise RuntimeError("invocation cancelled")
        res = conn.execute(
            sa.update(sdk_invocations)
            .where(
                sdk_invocations.c.invocation_id == invocation_id,
                sdk_invocations.c.cancel_requested == 0,
                sdk_invocations.c.state.in_(("queued", "running")),
            )
            .values(state="running", updated_at=time.time())
        )
        if res.rowcount == 0:
            raise RuntimeError("invocation cancelled")


def validate_and_prepare_invoke_tx(
    app: AgentApp,
    conn: sa.Connection,
    *,
    role: str,
    parent_invocation_id: str | None,
    mb_policy: str,
    now: float,
) -> list[str]:
    """Validate permissions/parent-tree liveness and enforce mailbox policy atomically inside invoke tx."""
    app.permissions.assert_allowed_in_tx(conn, role)
    if parent_invocation_id is not None:
        p_stmt = sa.select(
            sdk_invocations.c.agent,
            sdk_invocations.c.state,
            sdk_invocations.c.cancel_requested,
        ).where(sdk_invocations.c.invocation_id == parent_invocation_id)
        if conn.dialect.name == "postgresql":
            p_stmt = p_stmt.with_for_update(read=True)
        prow = conn.execute(p_stmt).mappings().first()
        if prow is not None:
            if bool(prow["cancel_requested"]) or str(prow["state"]) == "cancelled":
                raise RuntimeError(f"parent invocation {parent_invocation_id!r} has been cancelled")
            app.permissions.assert_allowed_in_tx(conn, str(prow["agent"]))

    # An empty mailbox has no invocation row to lock. All writers for a role
    # take the same independent guard, including writers using the queue policy.
    if conn.dialect.name == "postgresql":
        conn.execute(sa.select(sa.func.pg_advisory_xact_lock(sa.func.hashtextextended(role, 3819052))))
    to_cancel: list[str] = []
    if mb_policy != "queue":
        mb_stmt = (
            sa.select(sdk_invocations.c.invocation_id, sdk_invocations.c.state)
            .where(sdk_invocations.c.agent == role, sdk_invocations.c.application_key == app.application_key)
            .where(sdk_invocations.c.state.in_(("queued", "running")))
        )
        if conn.dialect.name == "postgresql":
            mb_stmt = mb_stmt.with_for_update()
        active_for_target = conn.execute(mb_stmt).mappings().all()
        if active_for_target:
            if mb_policy == "reject":
                raise WorkspaceBusyError(f"mailbox busy for {role!r} (policy=reject)")
            if mb_policy == "replace_pending":
                err_doc = {"type": "Cancelled", "message": "replaced by mailbox.policy=replace_pending"}
                for row in active_for_target:
                    if row["state"] == "queued":
                        res = conn.execute(
                            sa.update(sdk_invocations)
                            .where(
                                sdk_invocations.c.invocation_id == row["invocation_id"],
                                sdk_invocations.c.state == "queued",
                            )
                            .values(state="cancelled", cancel_requested=1, error_json=err_doc, updated_at=now)
                        )
                        if int(res.rowcount or 0) > 0:
                            persist_state_triggers(app, conn, str(row["invocation_id"]), "cancelled")
                            to_cancel.append(str(row["invocation_id"]))
            elif mb_policy == "cancel_and_replace":
                for row in active_for_target:
                    res = conn.execute(
                        sa.update(sdk_invocations)
                        .where(
                            sdk_invocations.c.invocation_id == row["invocation_id"],
                            sdk_invocations.c.state.in_(("queued", "running")),
                        )
                        .values(cancel_requested=1, updated_at=now)
                    )
                    if int(res.rowcount or 0) > 0:
                        to_cancel.append(str(row["invocation_id"]))
    return to_cancel


@contextmanager
def acquire_session_guard(
    app: AgentApp,
    session_key: str,
    *,
    invocation_id: str,
    ancestors: tuple[str, ...],
    deadline: float,
    cancel_check: Callable[[], bool],
) -> Iterator[None]:
    while True:
        if cancel_check():
            raise RuntimeError("invocation cancelled")
        with app.db.begin() as conn:
            upsert_row(conn, session_turns, values={"session_id": session_key},
                       conflict_cols=("session_id",), update_cols=())
            row = conn.execute(sa.select(session_turns).where(session_turns.c.session_id == session_key)
                               .with_for_update()).mappings().one()
            owner = row["owner"]
            # Caller already holds its invocation execution claim. An interrupted
            # turn can only be resumed by that invocation, or after its final state.
            if owner is None or owner == invocation_id or conn.scalar(sa.select(sdk_invocations.c.state).where(
                sdk_invocations.c.invocation_id == owner
            )) in TERMINAL_INVOCATION_STATES:
                generation = int(row["generation"]) + 1
                conn.execute(sa.update(session_turns).where(session_turns.c.session_id == session_key)
                             .values(owner=invocation_id, generation=generation))
                break
        if owner in ancestors:
            raise WorkspaceBusyError(f"session {session_key!r} is held by ancestor invocation {owner!r}")
        if time.time() >= deadline:
            raise TimeoutError("invocation budget deadline exceeded waiting for session lock")
        app.admission.register_wait(invocation_id, owner)
        try:
            time.sleep(0.05)
        finally:
            app.admission.clear_wait(invocation_id, owner)
    token = _current_turn.set((session_key, invocation_id, generation))
    try:
        yield
    finally:
        _current_turn.reset(token)
        with app.db.begin() as conn:
            conn.execute(sa.update(session_turns).where(
                session_turns.c.session_id == session_key, session_turns.c.owner == invocation_id,
                session_turns.c.generation == generation,
            ).values(owner=None))


def finalize_cancelled_if_unstarted(app: AgentApp, invocation_id: str) -> None:
    with app._lock:
        if invocation_id in app._executing_invocations or invocation_id in app._enqueuing:
            return
    try:
        wf_status = contextvars.Context().run(DBOS.get_workflow_status, invocation_id)
    except Exception:
        return
    if wf_status is not None and wf_status.status != "CANCELLED":
        return
    with app._lock:
        if invocation_id in app._executing_invocations or invocation_id in app._enqueuing:
            return
        with app.db.begin() as conn:
            if not recovery_can_claim(conn, invocation_id):
                return
            res = conn.execute(
                sa.update(sdk_invocations)
                .where(
                    sdk_invocations.c.invocation_id == invocation_id,
                    sdk_invocations.c.state == "queued",
                    sdk_invocations.c.cancel_requested == 1,
                )
                .values(
                    state="cancelled",
                    error_json={"type": "Cancelled", "message": "cancelled before start"},
                    updated_at=time.time(),
                )
            )
            if res.rowcount > 0:
                persist_state_triggers(app, conn, invocation_id, "cancelled")
    if res.rowcount > 0:
        dispatch_state_triggers(app, invocation_id)


def cancel_invocation_tree(app: AgentApp, invocation_id: str) -> None:
    now = time.time()
    targets: list[str] = [invocation_id]
    with app.db.begin() as conn:
        stmt = sa.select(
            sdk_invocations.c.invocation_id,
            sdk_invocations.c.parent_invocation_id,
            sdk_invocations.c.state,
        )
        if conn.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        rows = conn.execute(stmt).all()
        children_by_parent: dict[str, list[str]] = {}
        state_by_id: dict[str, str] = {}
        for iid, pid, st in rows:
            state_by_id[str(iid)] = str(st)
            if pid:
                children_by_parent.setdefault(str(pid), []).append(str(iid))
        seen: set[str] = set()
        stack = [invocation_id]
        cascade: list[str] = []
        while stack:
            cur = stack.pop()
            if cur in seen:
                continue
            seen.add(cur)
            if cur == invocation_id or state_by_id.get(cur) not in TERMINAL_INVOCATION_STATES:
                cascade.append(cur)
            stack.extend(children_by_parent.get(cur, ()))
        if cascade:
            targets = cascade
            conn.execute(
                sa.update(sdk_invocations)
                .where(sdk_invocations.c.invocation_id.in_(targets))
                .values(cancel_requested=1, updated_at=now)
            )
    for tid in targets:
        app._signal_cancel(tid)


def resolve_instance_key(role: str, cfg: Mapping[str, Any], input_data: Any, session_key: str | None) -> str | None:
    inst = cfg.get("instance") or {}
    mode = inst.get("mode", "per_task")
    if mode == "fixed":
        return f"{role}:fixed"
    if mode == "keyed":
        field_name = str(inst.get("key") or "")
        if isinstance(input_data, Mapping) and field_name in input_data:
            return f"{role}:{input_data[field_name]}"
        if session_key:
            return f"{role}:{session_key}"
    return None


def resolve_session_id(
    role: str,
    cfg: Mapping[str, Any],
    input_data: Any,
    *,
    run_id: str,
    session_key: str | None,
    inst_key: str | None,
    invocation_id: str,
    session_mode: str | None = None,
) -> str:
    sess = cfg.get("session") or {}
    mode = session_mode or cfg.get("session_mode") or sess.get("mode", "problem")
    if mode == "new":
        return f"{role}:new:{invocation_id}"
    if mode == "keyed":
        key_val = session_key
        if not key_val and sess.get("key") and isinstance(input_data, Mapping):
            key_val = str(input_data.get(sess["key"]) or "")
        if not key_val:
            key_val = inst_key or run_id
        return f"{role}:keyed:{key_val}"
    return f"{role}:problem:{inst_key or run_id}"


def ancestor_ids(app: AgentApp, invocation_id: str) -> tuple[str, ...]:
    out: list[str] = []
    with app.db.connect() as conn:
        cur: str | None = invocation_id
        while cur:
            p = conn.execute(
                sa.select(sdk_invocations.c.parent_invocation_id).where(sdk_invocations.c.invocation_id == cur)
            ).scalar_one_or_none()
            if p:
                out.append(str(p))
            cur = p
    return tuple(out)


def drain_wf_handle(app: AgentApp, invocation_id: str, timeout: float = 2.0) -> None:
    with app._lock:
        wf_handle = app._wf_handles.pop(invocation_id, None)
    if wf_handle is None:
        return
    dl = time.monotonic() + timeout
    while time.monotonic() < dl:
        try:
            st = contextvars.Context().run(wf_handle.get_status)
            if st is not None and st.status not in ("PENDING", "ENQUEUED"):
                return
        except Exception:
            return
        time.sleep(0.01)


def set_invocation_terminal(
    app: AgentApp,
    invocation_id: str,
    *,
    state: str,
    output: Any = None,
    artifacts: Mapping[str, Any] | None = None,
    session_id: str | None = None,
    error: Mapping[str, Any] | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> None:
    values: dict[str, Any] = {"state": state, "updated_at": time.time()}
    try:
        if output is not None:
            out_json = pack_invocation_output(app.state_dir, invocation_id, output)
            validate_column_value(sdk_invocations.c.output_json, out_json)
            values["output_json"] = out_json
        if artifacts is not None:
            art_dict = dict(artifacts)
            validate_column_value(sdk_invocations.c.artifacts_json, art_dict)
            values["artifacts_json"] = art_dict
    except ValueError as exc:
        state = "failed"
        values = {"state": "failed", "updated_at": time.time(), "error_json": {"type": "ValueError", "message": str(exc)}}
        error = None
    if session_id is not None:
        values["session_id"] = session_id
    if error is not None:
        values["error_json"] = dict(error)
    elif state in ("succeeded", "resolved_succeeded"):
        values["error_json"] = None
    if metadata is not None:
        values["metadata_json"] = dict(metadata)
    with app.db.begin() as conn:
        res = conn.execute(
            sa.update(sdk_invocations)
            .where(
                sdk_invocations.c.invocation_id == invocation_id,
                sdk_invocations.c.state.notin_(("succeeded", "failed", "cancelled", "resolved_succeeded", "resolved_failed")),
            )
            .values(**values)
        )
        publish = res.rowcount > 0 and state in ("succeeded", "failed", "cancelled")
        if publish:
            persist_state_triggers(app, conn, invocation_id, state, output=output if "output_json" in values else None)
    if publish:
        dispatch_state_triggers(app, invocation_id)


def wait_for_invocation(
    app: AgentApp,
    invocation_id: str,
    *,
    timeout: float | None = None,
    cancel_on_timeout: bool = True,
    terminate_timeout: float | None = None,
) -> Any:
    from ._runtime_support import AgentExecutionError

    deadline = None if timeout is None else time.monotonic() + float(timeout)
    while True:
        row = app.get_invocation(invocation_id)
        if row is None:
            raise KeyError(invocation_id)
        st = row["state"]
        if st == "queued" and row["cancel_requested"]:
            finalize_cancelled_if_unstarted(app, invocation_id)
            row = app.get_invocation(invocation_id) or row
            st = row["state"]
        if st in ("succeeded", "resolved_succeeded"):
            app._drain_wf_handle(invocation_id)
            return row["output"]
        if st == "recovery_required":
            app._drain_wf_handle(invocation_id)
            err = row.get("error") or {}
            blocked_ik: str | None = None
            err_ik = err.get("intent_key")
            with app.db.connect() as conn:
                unresolved = [
                    str(r[0])
                    for r in conn.execute(
                        sa.select(sdk_intents.c.intent_key)
                        .where(
                            sdk_intents.c.invocation_id == invocation_id,
                            sdk_intents.c.state.in_(("recovery_required", "indeterminate", "performing")),
                        )
                        .order_by(sdk_intents.c.created_at.asc(), sdk_intents.c.intent_key.asc())
                    ).all()
                ]
            if isinstance(err_ik, str) and err_ik and (err_ik in unresolved or not unresolved):
                blocked_ik = err_ik
            elif unresolved:
                blocked_ik = unresolved[0]
            else:
                blocked_ik = invocation_id
            raise RecoveryRequiredError(str(err.get("message") or "recovery required"), intent_key=blocked_ik)
        if st in ("failed", "cancelled", "resolved_failed"):
            app._drain_wf_handle(invocation_id)
            err = row.get("error") or {}
            err_map = dict(err) if isinstance(err, dict) else {}
            err_type = str(err_map.get("error_type") or err_map.get("type") or "") or None
            raise AgentExecutionError(
                str(err_map.get("message") or f"invocation {st}"),
                completion_state=st,
                invocation_id=invocation_id,
                error_type=err_type,
                details=err_map or None,
            )
        if deadline is not None and time.monotonic() >= deadline:
            if cancel_on_timeout:
                if terminate_timeout is None:
                    raw_grace = ((app._agents.get(str(row["agent"])) or {}).get("recovery") or {}).get(
                        "cancel_grace_seconds", 2
                    )
                    grace = max(0.5, float(2.0 if raw_grace is None else raw_grace))
                else:
                    grace = max(0.0, float(terminate_timeout))
                term = app.terminate(invocation_id=invocation_id, reason="wait_timeout", wait=True, timeout=grace)
                if term["states"].get(invocation_id) in ("succeeded", "resolved_succeeded"):
                    app._drain_wf_handle(invocation_id)
                    return (app.get_invocation(invocation_id) or row)["output"]
            raise TimeoutError(f"timed out waiting for invocation {invocation_id!r}")
        if deadline is not None:
            time.sleep(min(0.02, max(0.001, deadline - time.monotonic())))
        else:
            time.sleep(0.02)


def _enqueue_with_cancel_check(app: AgentApp, invocation_id: str, enqueue: Callable[[], Any]) -> Any:
    with app._lock:
        app._enqueuing.add(invocation_id)
    try:
        if app._is_invocation_cancelled(invocation_id):
            return None
        return contextvars.Context().run(enqueue)
    finally:
        with app._lock:
            app._enqueuing.discard(invocation_id)
        if app._is_invocation_cancelled(invocation_id):
            app._signal_cancel(invocation_id)


def enqueue_invocation_isolated(
    app: AgentApp,
    queue: Any,
    wf_fn: Callable[..., Any],
    *,
    invocation_id: str,
    deadline: float,
    parent_invocation_id: str | None = None,
) -> Any:
    def _enqueue() -> Any:
        try:
            with SetWorkflowID(invocation_id), SetWorkflowTimeout(max(5.0, (deadline - time.time()) + 30.0)):
                return queue.enqueue(wf_fn, app.db.target.url, invocation_id, app.application_key)
        except BaseException:
            with app.db.begin() as conn:
                removed = conn.execute(sa.delete(sdk_invocations).where(
                    sdk_invocations.c.invocation_id == invocation_id, sdk_invocations.c.state == "queued",
                    sdk_invocations.c.cancel_requested == 0,
                ))
                if removed.rowcount:
                    conn.execute(sa.delete(sdk_budgets).where(sdk_budgets.c.scope_id == invocation_id))
                    if parent_invocation_id is not None:
                        app.budget.refund(parent_invocation_id, agent_calls=1, conn=conn)
            if removed.rowcount:
                with app._lock:
                    app._cancel_events.pop(invocation_id, None)
            raise

    return _enqueue_with_cancel_check(app, invocation_id, _enqueue)


def ensure_invocation_enqueued(app: AgentApp, invocation_id: str) -> None:
    """Re-enqueue an un-enqueued `queued` invocation after a crash between DB commit and enqueue."""
    from .app import _agent_invocation_wf

    row = app.get_invocation(invocation_id)
    if row is None or row["state"] != "queued":
        return
    recovery_dispatch = (row["metadata"] or {}).get("_sdk_internal_recovery_dispatch")
    dispatch_id = f"{invocation_id}:recovery:{recovery_dispatch}" if recovery_dispatch else invocation_id
    if row["cancel_requested"]:
        finalize_cancelled_if_unstarted(app, invocation_id)
        return
    try:
        wf_status = contextvars.Context().run(DBOS.get_workflow_status, dispatch_id)
    except Exception:
        wf_status = None
    if wf_status is not None:
        return
    role = str(row["agent"])
    queue = app._agent_queues.get(role) or app._app_queue
    deadline = float(row["deadline"])

    def _enqueue() -> Any:
        with SetWorkflowID(dispatch_id), SetWorkflowTimeout(max(5.0, (deadline - time.time()) + 30.0)):
            return queue.enqueue(_agent_invocation_wf, app.db.target.url, invocation_id, app.application_key)

    try:
        wf_handle = _enqueue_with_cancel_check(app, invocation_id, _enqueue)
        with app._lock:
            app._cancel_events.setdefault(invocation_id, threading.Event())
            app._wf_handles[invocation_id] = wf_handle
    except Exception:
        pass


def redeliver_run_cancels(app: AgentApp) -> None:
    with app.db.connect() as conn:
        pending: list[str] = list(conn.execute(sa.select(sdk_invocations.c.invocation_id).join(
            run_cancel_targets, run_cancel_targets.c.invocation_id == sdk_invocations.c.invocation_id,
        ).where(sdk_invocations.c.application_key == app.application_key, sdk_invocations.c.cancel_requested == 1,
                sdk_invocations.c.state.in_(("queued", "running"))).distinct()).scalars())
    for iid in pending:
        app._signal_cancel(iid)


def reconcile_queued_invocations(app: AgentApp) -> list[str]:
    requeued: list[str] = []
    with app.db.connect() as conn:
        rows = conn.execute(
            sa.select(sdk_invocations.c.invocation_id, sdk_invocations.c.cancel_requested)
            .where(sdk_invocations.c.state == "queued", sdk_invocations.c.application_key == app.application_key)
            .order_by(sdk_invocations.c.created_at.asc())
        ).all()
    for inv_id, cancel_req in rows:
        iid = str(inv_id)
        if cancel_req:
            finalize_cancelled_if_unstarted(app, iid)
            continue
        ensure_invocation_enqueued(app, iid)
        requeued.append(iid)
    return requeued


__all__ = [
    "TERMINAL_INVOCATION_STATES",
    "acquire_session_guard",
    "ancestor_ids",
    "cancel_invocation_tree",
    "dispatch_state_triggers",
    "drain_wf_handle",
    "enqueue_invocation_isolated",
    "ensure_invocation_enqueued",
    "finalize_cancelled_if_unstarted",
    "mark_invocation_running",
    "reconcile_app_startup",
    "reconcile_queued_invocations",
    "resolve_instance_key",
    "resolve_invocation_recovery",
    "resolve_session_id",
    "set_invocation_terminal",
    "start_schedule_loop",
    "validate_and_prepare_invoke_tx",
    "wait_for_invocation",
]
