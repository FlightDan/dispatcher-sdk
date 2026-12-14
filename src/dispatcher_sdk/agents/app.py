"""Flattened DBOS-backed AgentApp control plane and `open_agents` entry point."""

from __future__ import annotations

from ..recovery import Reconciler, RecoveryOutcome

from collections.abc import Callable, Mapping, Sequence
import contextvars
import json
from pathlib import Path
import threading
import time
from typing import Any
from uuid import uuid4

from dbos import DBOS
import sqlalchemy as sa

from ..core.budget import AdmissionController, BudgetLedger, BudgetSpec
from ..core.db import DatabaseManager, sdk_intents, sdk_invocations, sdk_kv_meta, upsert_row
from ..core.errors import SubmissionConflictError, WorkspaceBusyError, assert_db_handle_size, canonical_json
from ..core.workspace_guard import preflight_workspace_roots, read_persisted_roots_readonly
from ._executor import execute_invocation
from ._lifecycle import (
    ancestor_ids, check_invocation_write, dispatch_state_triggers, drain_wf_handle, enqueue_invocation_isolated,
    ensure_invocation_enqueued, finalize_cancelled_if_unstarted, reconcile_app_startup, reconcile_queued_invocations,
    resolve_instance_key, resolve_invocation_recovery, resolve_session_id, set_invocation_terminal,
    start_schedule_loop, validate_and_prepare_invoke_tx, wait_for_invocation,
)
from ._runtime_support import (
    AgentExecutionError, AgentRoleHandle, AgentRun, Invocation, decode_invocation, has_unrecovered_intent, open_agents,
)
from ._state_triggers import StateTriggerRetry
from ._termination import terminate_app_tasks
from .bash_harness import BashHarnessAdapter
from .files import validate_shared_roots
from .host_services import KnowledgeStore
from .model_client import ModelClient
from .permissions import PermissionJournal, authorized_cancel, authorized_read_artifacts, check_access
from .ports import AgentRuntimeAdapter
from .preflight import preflight_agents
from .spec import ApplicationSpec

from . import _native_receipts, _routes


@DBOS.workflow()
def _agent_invocation_wf(db_url: str, invocation_id: str, application_key: str = "") -> Any:
    app = _routes.active(db_url, application_key)
    if app is None:
        raise RuntimeError(f"AgentApp for {db_url!r} is not active in this process")
    return execute_invocation(app, invocation_id)


class AgentApp:
    """Multi-agent OS control plane built natively on DBOS workflows, queues, and single-DB state."""

    def __init__(
        self,
        spec: ApplicationSpec | Mapping[str, Any] | str | Path,
        *,
        state_dir: str | Path,
        database_url: str | None = None,
        reconciler: Reconciler | None = None,
        application_key: str = "",
        base_dir: str | Path | None = None,
        adapter: AgentRuntimeAdapter | None = None,
        adapters: Mapping[str, AgentRuntimeAdapter] | None = None,
        model_client: ModelClient | None = None,
        validators: Mapping[str, Callable[..., Any]] | None = None,
        shared_roots: Sequence[str | Path] | None = None,
        workspace_roots: Sequence[str | Path] | None = None,
        run_preflight_checks: bool = False,
        start_triggers: bool = True,
        custom_tools: Mapping[str, Mapping[str, Any]] | None = None,
        exec_runner: Callable[..., Any] | None = None,
    ) -> None:
        if isinstance(spec, (str, Path)):
            base_dir = Path(spec).resolve().parent if base_dir is None else base_dir
            spec = ApplicationSpec.from_yaml(spec)
        self.spec = spec if isinstance(spec, ApplicationSpec) else ApplicationSpec.from_mapping(spec)
        self.base_dir = Path(base_dir or Path.cwd()).resolve()
        self.reconciler = reconciler
        if not isinstance(application_key, str):
            raise TypeError("application_key must be a string")
        self.application_key = application_key
        self._spec_dict = self.spec.to_dict()
        self._agents: dict[str, dict[str, Any]] = self._spec_dict["agents"]
        self._defaults: dict[str, Any] = self._spec_dict["defaults"]
        self._validators = dict(validators or {})
        self._custom_tools: dict[str, dict[str, Any]] = {str(k): dict(v) for k, v in (custom_tools or {}).items()}
        self._exec_runner = exec_runner

        state_path = Path(state_dir)
        persisted_roots, has_unfinished = read_persisted_roots_readonly(state_path, database_url)
        if workspace_roots is not None:
            self.workspace_roots: tuple[Path, ...] = preflight_workspace_roots(
                list(workspace_roots),
                state_dir=state_path,
                persisted_roots=persisted_roots,
                has_unfinished_runs=has_unfinished,
            )
        else:
            self.workspace_roots = ()

        self.db = DatabaseManager(state_path, database_url=database_url, enable_dbos=False)
        self.state_dir = self.db.target.state_dir
        self.shared_roots: tuple[Path, ...] = (
            validate_shared_roots(list(shared_roots), self.state_dir) if shared_roots else ()
        )

        if self.workspace_roots:
            with self.db.begin() as conn:
                upsert_row(
                    conn,
                    sdk_kv_meta,
                    values={
                        "namespace": "host",
                        "k": "workspace_roots",
                        "v": json.dumps([str(p) for p in self.workspace_roots]),
                        "updated_at": time.time(),
                    },
                    conflict_cols=("namespace", "k"),
                )

        self.budget = BudgetLedger(self.db)
        mem_cap = (self._defaults.get("resources") or {}).get("memory", {}).get("capacity_bytes")
        app_conc = int((self._defaults.get("concurrency") or {}).get("application", 4))
        role_conc = {r: int(c["concurrency"]["agent"]) for r, c in self._agents.items() if (c.get("concurrency") or {}).get("agent") is not None}
        self.admission = AdmissionController(memory_capacity_bytes=mem_cap, app_concurrency=app_conc, role_concurrency=role_conc)
        self.permissions = PermissionJournal(self.db)
        self.knowledge = KnowledgeStore(self.db)

        self._default_bash = BashHarnessAdapter(model_client=model_client, db=self.db)
        self._override_default_adapter = adapter
        self._adapters: dict[str, AgentRuntimeAdapter] = {"bash": self._default_bash}
        if adapters:
            for k, v in adapters.items():
                if hasattr(v, "bind_db"):
                    v.bind_db(self.db)
                self._adapters[k] = v

        if run_preflight_checks:
            preflight_agents(
                self.spec,
                state_dir=self.state_dir,
                database_url=database_url,
                base_dir=self.base_dir,
                adapters=self._adapters,
                default_adapter=self._override_default_adapter,
                validators=self._validators,
                shared_roots=self.shared_roots,
                workspace_roots=self.workspace_roots,
            )

        self._lock = threading.RLock()
        self._submit_lock = threading.RLock()
        self._enqueuing: set[str] = set()
        self._closed = False
        self._cancel_events: dict[str, threading.Event] = {}
        self._wf_handles: dict[str, Any] = {}
        self._executing_invocations: set[str] = set()
        self._triggers_paused = False
        self._trigger_stop = threading.Event()
        self._trigger_thread: threading.Thread | None = None
        self._state_trigger_retry = StateTriggerRetry(self)

        try:
            _routes.register(self)
            startup_rec = reconcile_app_startup(self)
            self.db.launch_dbos(run_migrations=True)
            for rec_inv_id in startup_rec["recovered_invocations"]:
                try:
                    DBOS.cancel_workflow(rec_inv_id)
                except Exception:
                    pass
        except BaseException:
            _routes.unregister(self)
            self.db.close()
            raise

        self._app_queue = self.db.ensure_queue("agent_app_q", worker_concurrency=None, polling_interval_sec=0.02)
        self._agent_queues: dict[str, Any] = {
            role_name: self.db.ensure_queue(f"agent_role_{role_name}", worker_concurrency=None, polling_interval_sec=0.02)
            for role_name, cfg in self._agents.items()
            if (cfg.get("concurrency") or {}).get("agent") is not None
        }
        from ._lifecycle import redeliver_run_cancels
        redeliver_run_cancels(self)
        _native_receipts.reconcile_app_receipts(self)
        reconcile_queued_invocations(self)
        dispatch_state_triggers(self)

        if start_triggers and any((c.get("trigger") or {}).get("mode") == "schedule" for c in self._agents.values()):
            self._start_schedule_loop()

    def _adapter_for(self, role: str) -> AgentRuntimeAdapter:
        rt_name = str((self._agents[role].get("runtime") or {}).get("name") or "bash")
        if rt_name in self._adapters:
            return self._adapters[rt_name]
        if self._override_default_adapter is not None:
            return self._override_default_adapter
        raise RuntimeError(f"no adapter registered for runtime.name={rt_name!r} (role={role!r})")

    def __getattr__(self, name: str) -> AgentRoleHandle:
        if name in self._agents:
            return AgentRoleHandle(self, name)
        raise AttributeError(f"{type(self).__name__!r} has no attribute {name!r}")

    def agent(self, name: str) -> AgentRoleHandle:
        if name not in self._agents:
            raise KeyError(f"unknown agent {name!r}")
        return AgentRoleHandle(self, name)

    def ask(self, role: str, input_data: Any = "", *, timeout: float | None = None, **kwargs: Any) -> Any:
        inv = self.invoke(role, input_data, timeout=timeout, **kwargs)
        return inv.wait(timeout=timeout)

    def send(
        self, role: str, input_data: Any = "", *, request_id: str | None = None, caller_agent: str | None = None,
        parent_invocation_id: str | None = None, root_run_id: str | None = None, session_key: str | None = None,
        resume_from: str | None = None, timeout: float | None = None, metadata: Mapping[str, Any] | None = None,
    ) -> Invocation:
        return self.invoke(
            role, input_data, request_id=request_id, caller_agent=caller_agent, parent_invocation_id=parent_invocation_id,
            root_run_id=root_run_id, session_key=session_key, resume_from=resume_from, timeout=timeout,
            metadata=metadata, acl_action="send",
        )

    def invoke(
        self,
        role: str,
        input_data: Any = "",
        *,
        request_id: str | None = None,
        caller_agent: str | None = None,
        parent_invocation_id: str | None = None,
        parent_budget_scope_id: str | None = None,
        charge_parent_call: bool = True,
        root_run_id: str | None = None,
        session_key: str | None = None,
        session_mode: str | None = None,
        resume_from: str | None = None,
        timeout: float | None = None,
        workspace: str | Path | None = None,
        metadata: Mapping[str, Any] | None = None,
        acl_action: str = "invoke",
    ) -> Invocation:
        if self._closed:
            raise RuntimeError("AgentApp is closed")
        if role not in self._agents:
            raise KeyError(f"unknown agent {role!r}")
        cfg = self._agents[role]

        check_access(cfg, action=acl_action, caller_agent=caller_agent, target_agent=role)
        self.permissions.assert_allowed(role)

        ws_override: str | None = None
        if workspace is not None:
            ws_p = Path(workspace).resolve()
            if not any(ws_p == r or ws_p.is_relative_to(r) for r in self.workspace_roots):
                raise PermissionError(f"invocation workspace {ws_p} is outside host workspace_roots")
            ws_override = str(ws_p)

        resumed_session_id: str | None = None
        if resume_from is not None:
            check_access(cfg, action="resume", caller_agent=caller_agent, target_agent=role)
            prior = self.get_invocation(resume_from)
            if prior is None:
                raise ValueError(f"resume_from invocation {resume_from!r} does not exist")
            if prior["agent"] != role:
                raise ValueError(f"resume_from agent mismatch: {prior['agent']!r} != {role!r}")
            if prior["state"] not in ("succeeded", "failed", "cancelled", "resolved_succeeded", "resolved_failed"):
                raise ValueError(f"resume_from invocation {resume_from!r} is still active ({prior['state']})")
            resumed_session_id = prior.get("session_id")
            if not resumed_session_id:
                raise ValueError(f"resume_from invocation {resume_from!r} has no recorded session_id")
            prior_ws = (prior.get("metadata") or {}).get("workspace_path")
            if ws_override is not None and prior_ws and str(prior_ws) != ws_override:
                raise ValueError(f"resume_from workspace mismatch: {prior_ws!r} != {ws_override!r}")
            if ws_override is None and prior_ws:
                ws_override = str(prior_ws)

        norm_input_json = canonical_json(input_data)
        assert_db_handle_size(norm_input_json, label=f"invocation input ({role})")
        req_id = request_id or f"inv-{uuid4().hex}"
        now = time.time()
        to_cancel: list[str] = []

        with self._submit_lock:
            existing_inv: Invocation | None = None
            with self._lock, self.db.begin() as conn:
                check_invocation_write(conn)
                if request_id is not None:
                    existing_stmt = sa.select(sdk_invocations).where(sdk_invocations.c.request_id == request_id)
                    if conn.dialect.name == "postgresql":
                        existing_stmt = existing_stmt.with_for_update()
                    existing = conn.execute(existing_stmt).mappings().first()
                    if existing is not None:
                        existing_meta = existing["metadata_json"] or {}
                        if (
                            existing["application_key"] != self.application_key
                            or existing["agent"] != role
                            or existing["input_json"] != norm_input_json
                            or existing["parent_invocation_id"] != parent_invocation_id
                            or existing_meta.get("_sdk_caller_agent") != caller_agent
                        ):
                            raise SubmissionConflictError(
                                f"request_id {request_id!r} already exists with different agent, input, or caller scope"
                            )
                        existing_inv = Invocation(
                            app=self,
                            invocation_id=str(existing["invocation_id"]),
                            request_id=request_id,
                            run_id=str(existing["run_id"]),
                        )
                if existing_inv is None:
                    invocation_id = f"{role}-{uuid4().hex[:16]}"
                    run_id = root_run_id or f"run-{uuid4().hex[:16]}"
                    inst_key = self._resolve_instance_key(role, cfg, input_data, session_key)
                    mb_policy = str((cfg.get("mailbox") or {}).get("policy") or "queue")
                    to_cancel = validate_and_prepare_invoke_tx(
                        self,
                        conn,
                        role=role,
                        parent_invocation_id=parent_invocation_id,
                        mb_policy=mb_policy,
                        now=now,
                    )
                    b_cfg = BudgetSpec.from_mapping(cfg.get("budget"))
                    if timeout is not None:
                        b_cfg = BudgetSpec(
                            seconds=min(float(timeout), b_cfg.seconds) if b_cfg.seconds is not None else float(timeout),
                            agent_calls=b_cfg.agent_calls,
                            model_turns=b_cfg.model_turns,
                            tokens=b_cfg.tokens,
                            call_depth=b_cfg.call_depth,
                        )
                    eff_budget_parent = (
                        parent_budget_scope_id if parent_budget_scope_id is not None else parent_invocation_id
                    )
                    b_scope = self.budget.initialize_scope(
                        scope_id=invocation_id,
                        root_run_id=run_id,
                        configured=b_cfg,
                        parent_scope_id=eff_budget_parent,
                        now=now,
                        conn=conn,
                    )
                    if eff_budget_parent is not None and charge_parent_call:
                        self.budget.charge(eff_budget_parent, agent_calls=1, now=now, conn=conn)

                    deadline = float(b_scope["limits"]["deadline"] or (now + 3600.0))
                    eff_sess_mode = (
                        session_mode
                        or cfg.get("session_mode")
                        or (cfg.get("session") or {}).get("mode", "problem")
                    )
                    if eff_sess_mode == "new":
                        session_id = f"{role}:new:{invocation_id}"
                    else:
                        session_id = resumed_session_id or self._resolve_session_id(
                            role,
                            cfg,
                            input_data,
                            run_id=run_id,
                            session_key=session_key,
                            inst_key=inst_key,
                            invocation_id=invocation_id,
                            session_mode=eff_sess_mode,
                        )
                    meta_dict = (
                        {k: v for k, v in (metadata or {}).items() if not str(k).startswith("_sdk_internal_")}
                        if caller_agent is not None
                        else dict(metadata or {})
                    )
                    if caller_agent is not None:
                        meta_dict["_sdk_caller_agent"] = caller_agent
                    elif (
                        "_sdk_internal_allow_prompt_file" not in meta_dict
                        and isinstance(input_data, Mapping)
                        and input_data.get("_prompt_file")
                    ):
                        meta_dict["_sdk_internal_allow_prompt_file"] = True
                    if ws_override is not None:
                        meta_dict["workspace_path"] = ws_override
                    if inst_key is not None:
                        meta_dict["instance_key"] = inst_key
                    if resume_from is not None:
                        meta_dict["resume_from"] = resume_from

                    conn.execute(
                        sa.insert(sdk_invocations).values(
                            application_key=self.application_key,
                            invocation_id=invocation_id,
                            request_id=req_id,
                            run_id=run_id,
                            agent=role,
                            state="queued",
                            parent_invocation_id=parent_invocation_id,
                            session_id=session_id,
                            input_json=norm_input_json,
                            output_json=None,
                            artifacts_json={},
                            error_json=None,
                            metadata_json=meta_dict,
                            cancel_requested=0,
                            deadline=deadline,
                            created_at=now,
                            updated_at=now,
                        )
                    )
                    self._cancel_events[invocation_id] = threading.Event()

            if existing_inv is not None:
                ensure_invocation_enqueued(self, existing_inv.invocation_id)
                return existing_inv

            for cid in to_cancel:
                self._signal_cancel(cid)
            for cid in to_cancel:
                dispatch_state_triggers(self, cid)
            queue = self._agent_queues.get(role) or self._app_queue
            eff_refund_scope = (
                (parent_budget_scope_id if parent_budget_scope_id is not None else parent_invocation_id)
                if charge_parent_call
                else None
            )
            wf_handle = enqueue_invocation_isolated(
                self,
                queue,
                _agent_invocation_wf,
                invocation_id=invocation_id,
                deadline=deadline,
                parent_invocation_id=eff_refund_scope,
            )
            with self._lock:
                self._wf_handles[invocation_id] = wf_handle
            return Invocation(app=self, invocation_id=invocation_id, request_id=req_id, run_id=run_id)

    def _resolve_instance_key(self, role: str, cfg: Mapping[str, Any], input_data: Any, session_key: str | None) -> str | None:
        return resolve_instance_key(role, cfg, input_data, session_key)

    def _resolve_session_id(
        self, role: str, cfg: Mapping[str, Any], input_data: Any, *, run_id: str, session_key: str | None, inst_key: str | None, invocation_id: str, session_mode: str | None = None
    ) -> str:
        key = resolve_session_id(role, cfg, input_data, run_id=run_id, session_key=session_key, inst_key=inst_key, invocation_id=invocation_id, session_mode=session_mode)
        return canonical_json([self.application_key, key]) if self.application_key else key

    def _has_unrecovered_intent(self, state_dir: str, inv_id: str) -> bool:
        return has_unrecovered_intent(self, state_dir, inv_id)

    def _ancestor_ids(self, invocation_id: str) -> tuple[str, ...]:
        return ancestor_ids(self, invocation_id)

    def _signal_cancel(self, invocation_id: str) -> None:
        ev = self._cancel_events.get(invocation_id)
        if ev is not None:
            ev.set()
        self.admission.notify_all()
        try:
            contextvars.Context().run(DBOS.cancel_workflow, invocation_id)
        except Exception:
            pass
        finalize_cancelled_if_unstarted(self, invocation_id)

    def _is_invocation_cancelled(self, invocation_id: str) -> bool:
        ev = self._cancel_events.get(invocation_id)
        if ev is not None and ev.is_set():
            return True
        with self.db.connect() as conn:
            val = conn.execute(sa.select(sdk_invocations.c.cancel_requested).where(sdk_invocations.c.invocation_id == invocation_id)).scalar_one_or_none()
            return bool(val)

    def _update_invocation_state(self, invocation_id: str, state: str) -> None:
        with self.db.begin() as conn:
            conn.execute(sa.update(sdk_invocations).where(sdk_invocations.c.invocation_id == invocation_id).values(state=state, updated_at=time.time()))

    def _update_invocation_session(self, invocation_id: str, session_id: str) -> None:
        with self.db.begin() as conn:
            conn.execute(sa.update(sdk_invocations).where(sdk_invocations.c.invocation_id == invocation_id).values(session_id=session_id, updated_at=time.time()))

    def _set_invocation_terminal(
        self, invocation_id: str, *, state: str, output: Any = None, artifacts: Mapping[str, Any] | None = None,
        session_id: str | None = None, error: Mapping[str, Any] | None = None, metadata: Mapping[str, Any] | None = None,
    ) -> None:
        set_invocation_terminal(
            self,
            invocation_id,
            state=state,
            output=output,
            artifacts=artifacts,
            session_id=session_id,
            error=error,
            metadata=metadata,
        )

    def _drain_wf_handle(self, invocation_id: str, timeout: float = 2.0) -> None:
        drain_wf_handle(self, invocation_id, timeout=timeout)

    def wait(
        self,
        invocation_id: str,
        *,
        timeout: float | None = None,
        cancel_on_timeout: bool = True,
        terminate_timeout: float | None = None,
    ) -> Any:
        return wait_for_invocation(
            self,
            invocation_id,
            timeout=timeout,
            cancel_on_timeout=cancel_on_timeout,
            terminate_timeout=terminate_timeout,
        )

    def cancel(self, invocation_id: str, *, caller_agent: str | None = None) -> None:
        authorized_cancel(self, invocation_id, caller_agent=caller_agent)

    def terminate(
        self,
        *,
        invocation_id: str | None = None,
        run_id: str | None = None,
        agent: str | None = None,
        all_active: bool = False,
        reason: str = "terminated",
        wait: bool = True,
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        return terminate_app_tasks(
            self,
            invocation_id=invocation_id,
            run_id=run_id,
            agent=agent,
            all_active=all_active,
            reason=reason,
            wait=wait,
            timeout=timeout,
        )

    def read_artifacts(self, invocation_id: str, *, caller_agent: str | None = None) -> dict[str, Any]:
        return authorized_read_artifacts(self, invocation_id, caller_agent=caller_agent)

    def get_invocation(self, invocation_id: str) -> dict[str, Any] | None:
        with self.db.connect() as conn:
            row = conn.execute(sa.select(sdk_invocations).where(sdk_invocations.c.invocation_id == invocation_id,
                               sdk_invocations.c.application_key == self.application_key)).mappings().first()
            return None if row is None else self._decode_invocation(row)

    def list_invocations(self, *, agent: str | None = None, run_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        stmt = sa.select(sdk_invocations).where(sdk_invocations.c.application_key == self.application_key).order_by(sdk_invocations.c.created_at.asc()).limit(limit)
        if agent is not None:
            stmt = stmt.where(sdk_invocations.c.agent == agent)
        if run_id is not None:
            stmt = stmt.where(sdk_invocations.c.run_id == run_id)
        with self.db.connect() as conn:
            return [self._decode_invocation(r) for r in conn.execute(stmt).mappings().all()]

    def _decode_invocation(self, row: Any) -> dict[str, Any]:
        return decode_invocation(row, state_dir=self.state_dir)

    def revoke_permissions(self, agent: str, *, request_id: str, reason: str | None = None) -> dict[str, Any]:
        return self.permissions.decide(agent, action="revoke", request_id=request_id, reason=reason, on_revoke_invocation=self._signal_cancel)

    def restore_permissions(self, agent: str, *, request_id: str) -> dict[str, Any]:
        return self.permissions.decide(agent, action="restore", request_id=request_id)

    def permissions_status(self, agent: str) -> dict[str, Any]:
        return self.permissions.status(agent)

    def inspect_recovery(self, invocation_id: str | None = None) -> list[dict[str, Any]]:
        with self.db.connect() as conn:
            stmt = sa.select(sdk_intents)
            if invocation_id is not None:
                stmt = stmt.where(sdk_intents.c.invocation_id == invocation_id)
            rows = conn.execute(stmt).mappings().all()
            return [
                {"intent_key": str(r["intent_key"]), "invocation_id": str(r["invocation_id"]), "step_key": str(r["step_key"]), "attempt": int(r["attempt"]), "fence": int(r["fence"]), "state": str(r["state"])}
                for r in rows
            ]

    def resolve_native(self, intent_key: str, outcome: RecoveryOutcome) -> None:
        _native_receipts.resolve_app_native(self, intent_key, outcome)

    def reconcile_startup(self) -> dict[str, list[str]]:
        result = reconcile_app_startup(self)
        _native_receipts.reconcile_app_receipts(self)
        reconcile_queued_invocations(self)
        return result

    def resolve_recovery(self, intent_key: str, *, resolution: str, result: Any = None, error: str | None = None) -> dict[str, Any]:
        return resolve_invocation_recovery(
            self.db,
            self.state_dir,
            intent_key=intent_key,
            resolution=resolution,
            result=result,
            error=error,
            on_terminal=lambda inv_id, st, out, err: self._set_invocation_terminal(
                inv_id, state=st, output=out, error=err
            ),
        )

    def _start_schedule_loop(self) -> None:
        self._trigger_thread = start_schedule_loop(self)

    def pause_triggers(self) -> dict[str, Any]:
        self._triggers_paused = True
        return {"paused": True}

    def resume_triggers(self) -> dict[str, Any]:
        self._triggers_paused = False
        dispatch_state_triggers(self)
        return {"paused": False}

    def triggers_status(self) -> dict[str, Any]:
        targets = [r for r, c in self._agents.items() if (c.get("trigger") or {}).get("mode") in ("schedule", "state")]
        return {"paused": self._triggers_paused, "targets": targets}

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._trigger_stop.set()
            for ev in self._cancel_events.values():
                ev.set()
        self.admission.notify_all()
        self._state_trigger_retry.close()
        with self._lock:
            pending_ids = list(self._wf_handles)
        for inv_id in pending_ids:
            self._drain_wf_handle(inv_id, timeout=3.0)
        if self._trigger_thread is not None:
            self._trigger_thread.join(timeout=2.0)
        _routes.unregister(self)
        self.db.close()

    def __enter__(self) -> AgentApp:
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()


__all__ = ["AgentApp", "AgentExecutionError", "AgentRoleHandle", "AgentRun", "Invocation", "open_agents"]
