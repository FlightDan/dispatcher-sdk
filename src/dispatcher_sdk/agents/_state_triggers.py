"""Durable outbox for Invocation state-trigger subscriptions."""

from __future__ import annotations

import contextvars
import hashlib
import json
import threading
import time
from typing import TYPE_CHECKING, Any

from croniter import croniter
import sqlalchemy as sa

from ..core.db import sdk_invocations, state_trigger_outbox, upsert_row
from ..core.errors import canonical_json

if TYPE_CHECKING:
    from .app import AgentApp


class StateTriggerRetry:
    """Start one retry worker on demand and retire it when delivery catches up."""

    def __init__(self, app: AgentApp) -> None:
        self._app = app
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._requested = False

    def schedule(self) -> None:
        with self._lock:
            if self._stop.is_set():
                return
            self._requested = True
            if self._thread is None:
                self._thread = threading.Thread(target=self._run, name="state-trigger-retry", daemon=True)
                self._thread.start()

    def _run(self) -> None:
        delay = 0.2
        try:
            while not self._stop.wait(delay):
                with self._lock:
                    self._requested = False
                try:
                    pending = _deliver_pending(self._app)
                except sa.exc.OperationalError:
                    pending = True
                with self._lock:
                    if not pending and not self._requested:
                        self._thread = None
                        return
                delay = min(5.0, delay * 2)
        finally:
            with self._lock:
                if self._thread is threading.current_thread():
                    self._thread = None

    def close(self) -> None:
        with self._lock:
            self._stop.set()
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join()


def persist_state_triggers(
    app: AgentApp, conn: sa.Connection, invocation_id: str, terminal_state: str, *, output: Any = None,
) -> None:
    if app._triggers_paused or app._closed:
        return
    source = conn.execute(sa.select(sdk_invocations.c.agent, sdk_invocations.c.run_id).where(
        sdk_invocations.c.invocation_id == invocation_id
    )).one()
    event_key = f"{source.agent}.{terminal_state}"
    subscriptions = [
        (role, cfg["trigger"]) for role, cfg in app._agents.items()
        if (cfg.get("trigger") or {}).get("mode") == "state"
        and event_key in (cfg["trigger"].get("events") or ())
    ]
    if not subscriptions:
        return
    # Match the JSON-decoded Invocation output, including coercion of numeric object keys.
    out_raw = json.dumps(output, ensure_ascii=False)
    payload: dict[str, Any] = {
        "trigger": "state", "event": event_key, "source_invocation_id": invocation_id,
        "output": json.loads(out_raw),
    }
    try:
        payload_json = canonical_json(payload)
    except ValueError:
        # Invocation output also accepts JSON extensions such as NaN. The
        # trigger input still has to satisfy the strict submission contract.
        payload_json = None
    if payload_json is None or len(payload_json.encode("utf-8")) > 12_288:
        out_bytes = out_raw.encode("utf-8")
        payload.update(
            output=None, output_offloaded=True, output_bytes=len(out_bytes),
            output_sha256=hashlib.sha256(out_bytes).hexdigest(), output_preview=out_raw[:512],
        )
        payload_json = canonical_json(payload)
    now = time.time()
    for role, trigger in subscriptions:
        upsert_row(
            conn, state_trigger_outbox,
            values={
                "request_id": f"state-trigger:{role}:{invocation_id}:{terminal_state}",
                "source_invocation_id": invocation_id, "source_run_id": source.run_id,
                "target_role": role, "session_key": trigger.get("session_key"), "payload_json": payload_json,
                "state": "pending", "created_at": now, "updated_at": now,
            },
            conflict_cols=("request_id",), update_cols=(),
        )


def dispatch_state_triggers(app: AgentApp, source_invocation_id: str | None = None) -> None:
    """Deliver persisted subscriptions; concurrent delivery uses the same invocation request ID."""
    if _deliver_pending(app, source_invocation_id):
        app._state_trigger_retry.schedule()


def _deliver_pending(app: AgentApp, source_invocation_id: str | None = None) -> bool:
    if app._triggers_paused or app._closed:
        return False
    outbox = state_trigger_outbox
    stmt = sa.select(outbox).join(sdk_invocations, sdk_invocations.c.invocation_id == outbox.c.source_invocation_id).where(
        outbox.c.state == "pending", sdk_invocations.c.application_key == app.application_key,
    )
    if source_invocation_id is not None:
        stmt = stmt.where(outbox.c.source_invocation_id == source_invocation_id)
    with app.db.connect() as conn:
        pending = conn.execute(stmt.order_by(outbox.c.created_at, outbox.c.request_id)).mappings().all()

    retry = False
    for row in pending:
        if app._triggers_paused or app._closed:
            break
        error = None
        try:
            contextvars.Context().run(
                app.invoke, row["target_role"], json.loads(row["payload_json"]),
                request_id=row["request_id"], root_run_id=row["source_run_id"], session_key=row["session_key"],
            )
        except Exception as exc:
            error = {"type": type(exc).__name__, "message": str(exc)}
            permanent = isinstance(exc, (PermissionError, KeyError, ValueError))
        else:
            permanent = False

        # Verify durable enqueue even if the submitter failed after committing its row.
        with app.db.begin() as conn:
            target = conn.execute(sa.select(
                sdk_invocations.c.invocation_id, sdk_invocations.c.agent,
                sdk_invocations.c.run_id, sdk_invocations.c.input_json,
            ).where(sdk_invocations.c.request_id == row["request_id"])).first()
            target_id = None
            if target is not None:
                if (target.agent, target.run_id, target.input_json) == (
                    row["target_role"], row["source_run_id"], row["payload_json"],
                ):
                    target_id = target.invocation_id
                    error = None
                else:
                    permanent = True
                    error = {"type": "SubmissionConflictError", "message": "outbox request ID has different content"}

            state = "delivered" if target_id is not None else ("rejected" if permanent else "pending")
            updated = conn.execute(sa.update(outbox).where(
                outbox.c.request_id == row["request_id"], outbox.c.state == "pending"
            ).values(
                state=state, target_invocation_id=target_id,
                error_json=canonical_json(error) if error is not None else None, updated_at=time.time(),
            ))
            retry |= state == "pending" and updated.rowcount == 1
    return retry


def start_schedule_loop(app: AgentApp) -> threading.Thread:
    last_slot: dict[str, int] = {}
    next_cron_fire: dict[str, float] = {}

    def _loop() -> None:
        while not app._trigger_stop.is_set() and not app._closed:
            if not app._triggers_paused:
                now = time.time()
                for role_name, cfg in app._agents.items():
                    trig = cfg.get("trigger") or {}
                    if trig.get("mode") != "schedule":
                        continue
                    if trig.get("interval_seconds"):
                        interval = int(trig["interval_seconds"])
                        slot = int(now // interval)
                        if last_slot.get(role_name) != slot:
                            last_slot[role_name] = slot
                            req_id = f"agent-trigger:{role_name}:{slot}"
                            try:
                                app.invoke(role_name, {"trigger": "schedule", "slot": slot}, request_id=req_id)
                            except Exception:
                                pass
                    elif trig.get("cron"):
                        cron_expr = str(trig["cron"])
                        if role_name not in next_cron_fire:
                            next_cron_fire[role_name] = float(croniter(cron_expr, now).get_next(float))
                        if now >= next_cron_fire[role_name]:
                            fire_ts = next_cron_fire[role_name]
                            next_cron_fire[role_name] = float(
                                croniter(cron_expr, max(now, fire_ts)).get_next(float)
                            )
                            req_id = f"agent-trigger:{role_name}:cron:{int(round(fire_ts * 1000))}"
                            try:
                                app.invoke(
                                    role_name,
                                    {"trigger": "schedule", "cron": cron_expr, "scheduled_at": fire_ts},
                                    request_id=req_id,
                                )
                            except Exception:
                                pass
            wait_for = 0.2
            if not app._triggers_paused and next_cron_fire:
                soonest = min(next_cron_fire.values()) - time.time()
                wait_for = min(0.2, max(0.02, soonest))
            app._trigger_stop.wait(wait_for)

    thread = threading.Thread(target=_loop, daemon=True)
    thread.start()
    return thread
