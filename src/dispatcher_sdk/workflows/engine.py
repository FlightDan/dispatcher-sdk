"""DBOS-backed reactive durable WorkflowEngine with Immutable Triad handoff."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from ..core.errors import RecoveryRequiredError
from ..recovery import Reconciler
from ._recovery import WorkflowRecovery
from contextvars import copy_context
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
import inspect
import json
from pathlib import Path
import threading
import time
from typing import Any
from uuid import uuid4

from dbos import DBOS, SetWorkflowID

from ..core.budget import BudgetLedger, BudgetSpec
from ..core.db import DatabaseManager, active_dbos_url
from ..core.errors import BudgetError, canonical_json
from ..workspace.blobs import BlobStore
from ..workspace.git_store import GitStore
from ._dsl import (
    _ACTIVE_CTX, BoundRole, BoundStep, ConvergeTurn, Role, StepContext, StepHandle,
    SubworkflowDefinition, Ticket, WorkflowContext, WorkflowDefinition, _SuspendWorkflow, step, subworkflow, workflow,
)
from ._definitions import RunDefinitions, active_definitions, collect_definitions, definitions_for
from ._executor import execute_ticket
from ._run_lease import (
    DriverLease, LeaseLostError, acquire_run_lease, heartbeat_run_lease,
    park_run_waiting_if_blocked, ready_tickets_for_run, release_run_lease, subworkflow_waiter_pending,
)
from ._runtime_bridge import EphemeralWorkspaceAdapter, settlement_path
from ._supervision import (
    _build_fault_error_dict, _is_budget_fault, handle_branch_fault,
    maybe_periodic_supervision, reconcile_interrupted_tickets,
)
from ._user_state import TicketFaultError
from .contracts import (
    ArtifactHandle, CircuitBreakerTrippedError, ContractError, GitCommitRef, Snapshot,
    WorkflowExecutionError, validate_schema,
)
from .store import WorkflowStore

MAX_WORKFLOW_APP_STATE_BYTES = 16 * 1024

_PASS_LOCK = threading.RLock()
_ACTIVE_WF_PASSES: dict[str, tuple[WorkflowEngine, WorkflowDefinition, DriverLease, RunDefinitions]] = {}


@DBOS.workflow()
def _sdk_workflow_driver(pass_token: str) -> str:
    with _PASS_LOCK:
        entry = _ACTIVE_WF_PASSES.get(pass_token)
    if entry is None:
        if pass_token.startswith("wfpass:"):
            return pass_token.split(":", 2)[1] if ":" in pass_token else pass_token
        raise RuntimeError(f"workflow pass {pass_token!r} is no longer active")
    engine, wf_def, lease, definitions = entry
    engine._run_leased(wf_def, lease, definitions)
    return lease.run_id


@dataclass(frozen=True)
class WorkflowRun:
    """Result handle for a workflow execution or suspension."""

    engine: WorkflowEngine
    run_id: str
    status: str
    value: Any = None
    parked_report: dict[str, Any] | None = None
    error: dict[str, Any] | None = None
    application_state: dict[str, Any] | None = None

    _definitions: RunDefinitions | None = field(default=None, repr=False, compare=False)

    def unwrap(self) -> Any:
        if self.status == "succeeded":
            return self.value
        if self.status == "parked_action_required":
            raise CircuitBreakerTrippedError(
                f"workflow {self.run_id!r} parked for action: {self.parked_report}",
                report=self.parked_report,
            )
        raise WorkflowExecutionError(
            f"workflow {self.run_id!r} ended with status={self.status!r}: {self.error}",
            details=self.error,
        )

    def snapshots(self) -> list[Snapshot[Any]]:
        out: list[Snapshot[Any]] = []
        definitions = self._definitions or RunDefinitions(self.run_id)
        for row in self.engine.store.list_tickets(self.run_id):
            if row["settled_rev"] > 0:
                snap = self.engine.store.get_snapshot(self.run_id, row["ticket_id"], row["settled_rev"])
                if snap is not None:
                    out.append(self.engine._hydrate_snapshot(snap, definitions))
        return out

    def trace_events(self) -> list[dict[str, Any]]:
        return self.engine.store.trace_events(self.run_id)

    def cancel(self, *, reason: str = "cancelled", wait: bool = False, timeout: float = 10.0) -> dict[str, Any]:
        return self.engine.cancel_run(self.run_id, reason=reason, wait=wait, timeout=timeout)


class WorkflowEngine(WorkflowRecovery):
    """Reactive durable execution engine backed by DBOS, BlobStore, GitStore, and single-DB WorkflowStore."""

    def __init__(
        self,
        state_dir: str | Path,
        *,
        database_url: str | None = None,
        reconciler: Reconciler | None = None,
        handlers: Mapping[str, Callable[..., Any]] | None = None,
        adapter: Any = None,
        agent_app: Any = None,
        max_workers: int = 8,
        enable_dbos: bool = True,
    ) -> None:
        self.reconciler = reconciler
        self.state_dir = Path(state_dir).resolve()
        self.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.sdk_dir = self.state_dir / ".sdk"
        self.blobs = BlobStore(self.sdk_dir / "blobs")
        self.git = GitStore(self.sdk_dir / "git" / "repo.git")
        self.agent_app = agent_app

        if agent_app is not None:
            self.db = agent_app.db
            self._owns_db = False
            self.enable_dbos = enable_dbos and (active_dbos_url() == self.db.target.url)
        else:
            use_dbos = bool(enable_dbos and active_dbos_url() is None)
            self.db = DatabaseManager(self.state_dir, database_url=database_url, enable_dbos=use_dbos)
            self._owns_db = True
            self.enable_dbos = use_dbos

        self.store = WorkflowStore(self.db)
        self.budget = BudgetLedger(self.db)
        self.handlers: dict[str, Callable[..., Any]] = dict(handlers or {})
        self.adapter = adapter
        self.max_workers = max(1, int(max_workers))
        self._ephemeral_adapter: EphemeralWorkspaceAdapter | None = None
        if adapter is not None:
            self._ephemeral_adapter = (
                adapter if isinstance(adapter, EphemeralWorkspaceAdapter) else EphemeralWorkspaceAdapter(adapter)
            )
        if agent_app is not None:
            self._wrap_agent_app_adapters(agent_app)
        self._subworkflow_waiters: dict[tuple[str, int, str], set[str]] = {}
        self._lock = threading.RLock()
        self._blob_access = self.blobs.catalog.access()
        with self.blobs.catalog.access():
            self.blobs.catalog.mark_managed(self.db)
            self._blob_access.__enter__()

    def _make_cancel_check(
        self,
        run_id: str,
        deadline: float | None,
        *,
        cancel_ev: threading.Event | None = None,
    ) -> Callable[[], bool]:
        def _is_cancelled() -> bool:
            if cancel_ev is not None and cancel_ev.is_set():
                return True
            if deadline is not None and time.time() >= deadline:
                if cancel_ev is not None:
                    cancel_ev.set()
                return True
            return False

        return _is_cancelled

    @staticmethod
    def run_budget_scope_id(run_id: str) -> str:
        return f"run:{run_id}"

    def configure_run_budget(
        self,
        run_id: str,
        spec: BudgetSpec | Mapping[str, Any],
        *,
        now: float | None = None,
    ) -> dict[str, Any]:
        budget_spec = spec if isinstance(spec, BudgetSpec) else BudgetSpec.from_mapping(spec)
        return self.budget.initialize_scope(
            scope_id=self.run_budget_scope_id(run_id),
            root_run_id=run_id,
            configured=budget_spec,
            now=now,
            allow_zero_limits=True,
        )

    def has_run_budget(self, run_id: str) -> bool:
        return self.budget.has_scope(self.run_budget_scope_id(run_id))

    def _charge_run_role_budget(self, run_id: str) -> None:
        scope_id = self.run_budget_scope_id(run_id)
        if not self.budget.has_scope(scope_id):
            return
        snap = self.budget.snapshot(scope_id)
        tok_cap = snap["limits"].get("tokens")
        tok_used = int(snap["used"].get("tokens", 0))
        if tok_cap is not None and tok_used >= int(tok_cap):
            raise BudgetError(
                f"tokens budget exhausted in scope {scope_id!r}: {tok_used} >= {tok_cap}",
                code="budget_tokens_exhausted",
            )
        self.budget.charge(scope_id, agent_calls=1)

    def _invoke_agent(self, run_id: str, role: str, payload: Any, **kwargs: Any) -> Any:
        from ..agents._lifecycle import _BEFORE_INVOCATION_WRITE

        def require_running(conn: Any) -> None:
            row = self.store.lock_run(conn, run_id)
            if row is None or row["status"] != "running":
                raise WorkflowExecutionError("workflow is no longer running", error_type="Cancelled")

        call_kwargs = dict(kwargs)
        scope_id = self.run_budget_scope_id(run_id)
        if "parent_budget_scope_id" not in call_kwargs and self.budget.has_scope(scope_id):
            call_kwargs["parent_budget_scope_id"] = scope_id
        token = _BEFORE_INVOCATION_WRITE.set(require_running)
        try:
            return self.agent_app.invoke(role, payload, **call_kwargs)
        finally:
            _BEFORE_INVOCATION_WRITE.reset(token)

    @staticmethod
    def _wrap_agent_app_adapters(app: Any) -> None:
        adapters = getattr(app, "_adapters", None)
        if isinstance(adapters, dict):
            for name, adp in list(adapters.items()):
                if not isinstance(adp, EphemeralWorkspaceAdapter):
                    adapters[name] = EphemeralWorkspaceAdapter(adp)
        default_adp = getattr(app, "_override_default_adapter", None)
        if default_adp is not None and not isinstance(default_adp, EphemeralWorkspaceAdapter):
            app._override_default_adapter = EphemeralWorkspaceAdapter(default_adp)

    def close(self) -> None:
        self._blob_access.__exit__(None, None, None)
        if self._owns_db:
            self.db.close()

    def _resolve_handler(self, ticket_row: Mapping[str, Any], callable_obj: Role | StepHandle) -> Callable[..., Any] | None:
        role = str(ticket_row["role"])
        inst = ticket_row.get("instance_key")
        if inst is not None and f"{role}[{inst}]" in self.handlers:
            return self.handlers[f"{role}[{inst}]"]
        if role in self.handlers:
            return self.handlers[role]
        if isinstance(callable_obj, StepHandle):
            return callable_obj
        return None

    def _read_settlement(self, invocation_id: str) -> dict[str, Any]:
        if self._ephemeral_adapter is not None:
            got = self._ephemeral_adapter.read_settlement(invocation_id, self.sdk_dir)
            if got.get("artifacts") or got.get("git_commit") or got.get("session_id"):
                return got
        settle_file = settlement_path(self.sdk_dir, invocation_id)
        if settle_file.is_file():
            return dict(json.loads(settle_file.read_text(encoding="utf-8")))
        return {"artifacts": {}, "git_commit": None, "session_id": None}

    def _delete_settlement(self, invocation_id: str) -> None:
        if self._ephemeral_adapter is not None:
            self._ephemeral_adapter.delete_settlement(invocation_id, self.sdk_dir)
        for adp in (getattr(self.agent_app, "_adapters", None) or {}).values():
            if isinstance(adp, EphemeralWorkspaceAdapter):
                adp.delete_settlement(invocation_id, self.sdk_dir)
        settlement_path(self.sdk_dir, invocation_id).unlink(missing_ok=True)

    def _consume_settlement(self, invocation_id: str) -> dict[str, Any]:
        data = self._read_settlement(invocation_id)
        self._delete_settlement(invocation_id)
        return data

    def _hydrate_snapshot(self, row: Mapping[str, Any], definitions: RunDefinitions | None = None) -> Snapshot[Any]:
        raw_arts = row.get("artifacts") or {}
        handles = {k: ArtifactHandle.from_dict(v, blob_store=self.blobs) for k, v in raw_arts.items()}
        raw_gc = row.get("git_commit")
        gc = None if raw_gc is None else GitCommitRef.from_dict(raw_gc, git_store=self.git)
        callable_obj = (definitions or definitions_for(str(row["run_id"]))).callables.get(str(row["role"]))
        declared_names = list(callable_obj.declared_artifacts.keys()) if callable_obj is not None else None
        return Snapshot(
            ticket_id=str(row["ticket_id"]),
            rev=int(row["rev"]),
            role=str(row["role"]),
            instance_key=row["instance_key"],
            data=row["data"],
            artifacts=handles,
            git_commit=gc,
            session_id=row["session_id"],
            invocation_id=row["invocation_id"],
            input_lineage=row["input_lineage"],
            waived=bool(row["waived"]),
            declared_artifact_names=declared_names,
        )

    def application_state_summary(self, run_id: str) -> dict[str, Any]:
        return self._summarize_run(*self.store.run_snapshot(run_id))

    @staticmethod
    def _summarize_run(run_row: dict[str, Any], counts: dict[str, int], open_waits: list[str]) -> dict[str, Any]:
        summary: dict[str, Any] = {
            "run_id": run_row["run_id"],
            "workflow_name": run_row["workflow_name"],
            "status": run_row["status"],
            "revision": run_row["revision"],
            "ticket_counts": counts,
            "open_waits": open_waits,
        }
        if run_row.get("parked_report") is not None:
            summary["parked_report"] = run_row["parked_report"]
        encoded = canonical_json(summary).encode("utf-8")
        if len(encoded) > MAX_WORKFLOW_APP_STATE_BYTES:
            summary.pop("parked_report", None)
        return summary

    def release_wait(self, run_id: str, wait_key: str, *, payload: Any = None) -> bool:
        return self.store.release_wait(run_id, wait_key, payload=payload)

    def reopen_run(
        self,
        run_id: str,
        *,
        reason: str = "reopened",
        request: Any = ...,
        reset_stage: str | None = None,
        allow_cancelled: bool = False,
        max_rounds_delta: int | Mapping[str, int] = 0,
        release_waits: bool | Sequence[str] | None = None,
    ) -> dict[str, Any]:
        from ._store_ops import _UNSET

        return self.store.reopen_run(
            run_id, reason=reason, reset_stage=reset_stage,
            request_obj=_UNSET if request is ... else request,
            allow_cancelled=allow_cancelled, max_rounds_delta=max_rounds_delta, release_waits=release_waits,
        )

    def recover_failed_run(self, run_id: str, *, reason: str, expected_epoch: int, expected_revision: int) -> dict[str, Any]:
        """Restart a failed workflow only while the observed version has no coordination wait."""
        from ._store_ops import _UNSET

        store = self.store
        with store.run_transaction(run_id, control=True):
            current = store.get_run(run_id)
            if (current["status"] != "failed" or current["revision"] != expected_revision
                    or store.get_reopen_epoch(run_id) != expected_epoch or store.list_open_waits(run_id)):
                return {"run_id": run_id, "status": "blocked", "reason": "recovery_guard_changed"}
            return store._reopen(run_id, reason=reason, request_obj=_UNSET, reset_stage=None,
                                allow_cancelled=False, release_waits=False)

    def _drive_replay(
        self,
        wf_fn: Callable[..., Any],
        ctx: WorkflowContext,
        *args: Any,
        **kwargs: Any,
    ) -> tuple[str, Any]:
        token = _ACTIVE_CTX.set(ctx)
        coro = wf_fn(ctx, *args, **kwargs)
        try:
            try:
                while True:
                    try:
                        coro.send(None)
                    except StopIteration as done:
                        val = done.value
                        if isinstance(val, Ticket):
                            val = ctx._resolve_ticket(val)
                        return ("completed", val)
            except _SuspendWorkflow as susp:
                return ("suspended", susp.waiting_ticket_ids)
        finally:
            try:
                coro.close()
            except Exception:
                pass
            _ACTIVE_CTX.reset(token)

    def _ready_tickets(self, run_id: str) -> list[dict[str, Any]]:
        return ready_tickets_for_run(self, run_id)

    def _run_leased(self, wf_def: WorkflowDefinition, lease: DriverLease, definitions: RunDefinitions) -> None:
        token = active_definitions.set(definitions)
        try:
            with self.store.using_lease(lease):
                reconcile_interrupted_tickets(self, lease.run_id)
                self._run_loop(wf_def, lease)
        except LeaseLostError:
            lease.cancel_event.set()
        finally:
            active_definitions.reset(token)

    def _run_loop(self, wf_def: WorkflowDefinition, lease: DriverLease) -> None:
        resolved_run_id = lease.run_id
        req_json = lease.request
        deadline = wf_def.supervision.deadline if wf_def.supervision is not None else None
        cancel_ev = lease.cancel_event
        in_flight: dict[Future[None], dict[str, Any]] = {}
        pool = ThreadPoolExecutor(max_workers=self.max_workers, thread_name_prefix="wf-worker")
        needs_replay = True
        last_open_waits: tuple[str, ...] = ()
        last_hb = time.monotonic()
        try:
            while True:
                if time.monotonic() - last_hb >= 2.0:
                    if not heartbeat_run_lease(self.store, lease):
                        cancel_ev.set()
                        break
                    last_hb = time.monotonic()
                if deadline is not None and time.time() >= deadline:
                    cancel_ev.set()
                    self.store.expire_run(resolved_run_id)
                    break
                if cancel_ev.is_set():
                    break
                cur_status = self.store.get_run(resolved_run_id)["status"]
                if cur_status == "cancelled":
                    cancel_ev.set()
                    break
                if cur_status in ("succeeded", "failed", "parked_action_required"):
                    break

                if in_flight and not needs_replay:
                    cur_waits = tuple(w["wait_key"] for w in self.store.list_open_waits(resolved_run_id))
                    if cur_waits != last_open_waits:
                        needs_replay = True

                periodic_wait = any(
                    (w.get("payload") or {}).get("reviewer_ticket_id") == "supervisor:periodic"
                    for w in self.store.list_open_waits(resolved_run_id) if isinstance(w.get("payload"), Mapping)
                )
                if needs_replay and not periodic_wait:
                    ctx = WorkflowContext(self, run_id=resolved_run_id, scope_path="root")
                    try:
                        replay_status, replay_val = (
                            self._drive_replay(wf_def.fn, ctx, req_json)
                            if wf_def.accepts_request
                            else self._drive_replay(wf_def.fn, ctx)
                        )
                    except LeaseLostError:
                        raise
                    except RecoveryRequiredError as exc:
                        self.store.update_run_status(resolved_run_id, "parked_action_required", parked_report={
                            "type": "RecoveryRequiredError", "key": exc.intent_key, "message": str(exc),
                        })
                        break
                    except TicketFaultError as exc:
                        self.store.set_ticket_state(resolved_run_id, exc.ticket_id, "failed", error=exc.error)
                        self.store.update_run_status(
                            resolved_run_id, "failed", error={**exc.error, "ticket_id": exc.ticket_id},
                        )
                        break
                    except Exception as exc:
                        err_doc = _build_fault_error_dict(exc)
                        is_budget = _is_budget_fault(exc)
                        if is_budget:
                            err_doc["error_type"] = "BudgetError"
                        self.store.update_run_status(
                            resolved_run_id, "failed", error=err_doc,
                            replay_error=not is_budget,
                        )
                        break

                    if deadline is not None and time.time() >= deadline:
                        continue
                    if cancel_ev.is_set() or self.store.get_run(resolved_run_id)["status"] in ("failed", "cancelled", "parked_action_required"):
                        break
                    if replay_status == "suspended" and ctx._needs_immediate_replay:
                        continue
                    if replay_status == "completed" and not in_flight:
                        try:
                            result_store_val = (replay_val.to_triad_ref() if isinstance(replay_val, Snapshot)
                                                else validate_schema(replay_val, None, path="workflow.result"))
                            pub_kw: dict[str, Any] = {"state_updates": dict(ctx._state_overlay)} if ctx._state_overlay else {}
                            if self.store.update_run_status(
                                resolved_run_id, "succeeded", result=result_store_val, **pub_kw
                            ):
                                ctx._state_overlay.clear()
                        except TicketFaultError as exc:
                            self.store.set_ticket_state(resolved_run_id, exc.ticket_id, "failed", error=exc.error)
                            self.store.update_run_status(
                                resolved_run_id, "failed", error={**exc.error, "ticket_id": exc.ticket_id},
                            )
                        except (ValueError, RecursionError) as exc:
                            err_doc = {"type": type(exc).__name__, "message": str(exc)}
                            self.store.update_run_status(resolved_run_id, "failed", error=err_doc)
                        break
                    needs_replay = False
                    last_open_waits = tuple(w["wait_key"] for w in self.store.list_open_waits(resolved_run_id))

                in_flight_tids = {row["ticket_id"] for row in in_flight.values()}
                ready = [] if periodic_wait else [t for t in self._ready_tickets(resolved_run_id) if t["ticket_id"] not in in_flight_tids]
                for trow in ready:
                    if self.store.claim_ticket_for_execution(resolved_run_id, trow["ticket_id"], int(trow["current_rev"])):
                        in_flight[pool.submit(
                            copy_context().run, execute_ticket, self, resolved_run_id, trow, wf_def, cancel_ev
                        )] = trow

                if in_flight:
                    wt = 0.25 if deadline is None else max(0.01, min(0.25, deadline - time.time()))
                    done_futs, _ = wait(list(in_flight.keys()), timeout=wt, return_when=FIRST_COMPLETED)
                    if deadline is not None and time.time() >= deadline:
                        cancel_ev.set()
                        self.store.expire_run(resolved_run_id)
                        break
                    if done_futs:
                        needs_replay = True
                    run_cancelled = self.store.get_run(resolved_run_id)["status"] == "cancelled"
                    if run_cancelled:
                        cancel_ev.set()
                    for fut in done_futs:
                        trow = in_flight.pop(fut)
                        try:
                            fut.result()
                            if not run_cancelled and self.store.get_run(resolved_run_id)["status"] == "running":
                                assignments = self.store.increment_assignments(resolved_run_id)
                                maybe_periodic_supervision(self, resolved_run_id, wf_def, assignments)
                        except LeaseLostError:
                            raise
                        except BaseException as exc:
                            if cancel_ev.is_set() or run_cancelled or self.store.get_run(resolved_run_id)["status"] == "cancelled":
                                continue
                            cur_t = self.store.get_ticket(resolved_run_id, trow["ticket_id"])
                            if cur_t is not None and int(cur_t["current_rev"]) > int(trow["current_rev"]):
                                continue
                            handle_branch_fault(
                                self, resolved_run_id, trow, exc, wf_def,
                                cancel_check=lambda: cancel_ev.is_set() or self.store.get_run(resolved_run_id)["status"] == "cancelled",
                            )
                else:
                    tickets = self.store.list_tickets(resolved_run_id)
                    if any(t["state"] == "waiting" for t in tickets) or bool(self.store.list_open_waits(resolved_run_id)):
                        known_pending = frozenset(t["ticket_id"] for t in tickets if t["state"] == "pending")
                        if park_run_waiting_if_blocked(self.store, resolved_run_id, known_pending):
                            break
                        needs_replay = True
                        continue
                    if not ready:
                        run_state = self.store.get_run(resolved_run_id)
                        if run_state["status"] in ("parked_action_required", "failed", "cancelled"):
                            break
                        cleared = False
                        with self._lock:
                            by_id = {t["ticket_id"]: t for t in tickets}
                            for (w_run, w_epoch, w_tid), w_set in list(self._subworkflow_waiters.items()):
                                if (w_run, w_epoch) == (resolved_run_id, lease.driver_epoch) and not any(
                                    subworkflow_waiter_pending(by_id.get(wid))
                                    for wid in w_set
                                ):
                                    self._subworkflow_waiters.pop((w_run, w_epoch, w_tid), None)
                                    cleared = True
                        if cleared and self._ready_tickets(resolved_run_id):
                            needs_replay = True
                            continue
                        if any(t["state"] == "pending" for t in tickets):
                            self.store.update_run_status(
                                resolved_run_id, "failed", error={"type": "WorkflowDeadlockError", "message": "pending tickets have unsatisfied dependencies"}
                            )
                        break
        finally:
            cancel_ev.set()
            with self._lock:
                for key in tuple(self._subworkflow_waiters):
                    if key[:2] == (resolved_run_id, lease.driver_epoch):
                        del self._subworkflow_waiters[key]
            if in_flight:
                wait(list(in_flight.keys()), timeout=5.0)
            pool.shutdown(wait=False, cancel_futures=True)

    def run(
        self,
        wf: WorkflowDefinition | Callable[..., Any],
        request: Any = None,
        *,
        run_id: str | None = None,
        raise_on_park: bool = False,
    ) -> WorkflowRun:
        if isinstance(wf, WorkflowDefinition):
            wf_def = wf
        elif inspect.iscoroutinefunction(wf):
            wf_def = WorkflowDefinition(wf)
        else:
            raise ContractError("workflow must be a @workflow definition or async def function")

        resolved_run_id = run_id or f"wf-{uuid4().hex[:16]}"
        definitions = collect_definitions(resolved_run_id, wf_def)
        if not wf_def.accepts_request and request is not None:
            raise ContractError(f"workflow {wf_def.name!r} does not accept a request parameter")
        req_json = validate_schema(request, None, path="workflow.request")
        prior_run = self.store.create_or_get_run(resolved_run_id, wf_def.name, req_json)
        self._resume_parked_operation(prior_run)
        lease = acquire_run_lease(
            self.store, resolved_run_id, f"drv-{uuid4().hex[:16]}", request_json=canonical_json(req_json)
        )
        if lease is not None:
            try:
                if self.enable_dbos and active_dbos_url() == self.db.target.url:
                    pass_token = f"wfpass:{resolved_run_id}:{uuid4().hex[:8]}"
                    with _PASS_LOCK:
                        _ACTIVE_WF_PASSES[pass_token] = (self, wf_def, lease, definitions)
                    try:
                        with SetWorkflowID(pass_token):
                            handle = DBOS.start_workflow(_sdk_workflow_driver, pass_token)
                        handle.get_result(polling_interval_sec=0.02)
                    finally:
                        with _PASS_LOCK:
                            _ACTIVE_WF_PASSES.pop(pass_token, None)
                else:
                    self._run_leased(wf_def, lease, definitions)
            finally:
                release_run_lease(self.store, lease)

        final_run, counts, open_waits = self.store.run_snapshot(resolved_run_id)
        final_value = final_run["result"] if final_run["status"] == "succeeded" else None
        if isinstance(final_value, dict) and final_value.get("_sdk_triad_snapshot"):
            snap_raw = self.store.get_snapshot(resolved_run_id, final_value["ticket_id"], final_value["rev"])
            if snap_raw is not None:
                final_value = self._hydrate_snapshot(snap_raw, definitions)

        wf_run = WorkflowRun(
            engine=self, _definitions=definitions, run_id=resolved_run_id, status=final_run["status"],
            value=final_value, parked_report=final_run["parked_report"], error=final_run["error"],
            application_state=self._summarize_run(final_run, counts, open_waits),
        )
        if raise_on_park and wf_run.status != "succeeded":
            wf_run.unwrap()
        return wf_run


__all__ = [
    "BoundRole", "BoundStep", "ConvergeTurn", "EphemeralWorkspaceAdapter", "MAX_WORKFLOW_APP_STATE_BYTES",
    "Role", "StepContext", "StepHandle", "SubworkflowDefinition", "Ticket", "WorkflowContext",
    "WorkflowDefinition", "WorkflowEngine", "WorkflowRun", "step", "subworkflow", "workflow",
]
