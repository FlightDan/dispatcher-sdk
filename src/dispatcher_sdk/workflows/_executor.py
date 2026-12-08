"""Per-ticket execution worker helpers for WorkflowEngine (subworkflows, @step, AgentApp, direct adapters)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import inspect
import threading
import time
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ..agents.ports import RuntimeRequest
from ._definitions import definitions_for
from ..core.errors import StepTimeoutError, digest
from ..core.process_guard import run_isolated_step
from ._dsl import (
    Role,
    StepContext,
    StepHandle,
    Ticket,
    WorkflowContext,
    WorkflowDefinition,
    _collect_artifacts,
    _collect_git_commits,
    _encode_subworkflow_output,
    _materialize_runtime_inputs,
    _run_awaitable_sync,
    _unwrap_for_input_schema,
)
from ._runtime_bridge import DirectWorkflowHostPort
from ._triad_codec import _rebind_triad_refs
from .contracts import (
    ArtifactHandle,
    ContractError,
    Decision,
    GitCommitRef,
    Snapshot,
    WorkflowError,
    WorkflowExecutionError,
    validate_schema,
)

if TYPE_CHECKING:
    from .engine import WorkflowEngine


def load_lineage_snapshots(engine: WorkflowEngine, run_id: str, lineage: Sequence[tuple[str, int]]) -> dict[str, Snapshot[Any]]:
    snaps: dict[str, Snapshot[Any]] = {}
    for tid, rev in lineage:
        raw = engine.store.get_snapshot(run_id, tid, rev)
        if raw is not None:
            snaps[tid] = engine._hydrate_snapshot(raw)
    return snaps


def rebuild_arg_with_tickets(
    engine: WorkflowEngine,
    value: Any,
    ctx: WorkflowContext,
    snaps_by_tid: Mapping[str, Snapshot[Any]],
) -> Any:
    if isinstance(value, Mapping):
        if "__sdk_ticket__" in value and set(value) == {"__sdk_ticket__", "rev"}:
            tid = str(value["__sdk_ticket__"])
            row = engine.store.get_ticket(ctx.run_id, tid)
            if row is None:
                raise WorkflowError(f"missing upstream ticket {tid!r} for subworkflow")
            return Ticket(
                ctx=ctx,
                ticket_id=tid,
                rev=int(row["current_rev"]),
                role=row["role"],
                instance_key=row["instance_key"],
                kind=row["kind"],
                reworkable=bool(row["reworkable"]),
            )
        if "_sdk_triad_snapshot" in value:
            tid = str(value["ticket_id"])
            return snaps_by_tid.get(tid, value)
        if "__sdk_artifact__" in value and set(value) == {"__sdk_artifact__"}:
            return ArtifactHandle.from_dict(value["__sdk_artifact__"], blob_store=engine.blobs)
        if "__sdk_git_commit__" in value and set(value) == {"__sdk_git_commit__"}:
            return GitCommitRef.from_dict(value["__sdk_git_commit__"], git_store=engine.git)
        return {k: rebuild_arg_with_tickets(engine, v, ctx, snaps_by_tid) for k, v in value.items()}
    if isinstance(value, list):
        return [rebuild_arg_with_tickets(engine, v, ctx, snaps_by_tid) for v in value]
    return value


def resolve_base_sha(
    engine: WorkflowEngine,
    ticket_row: Mapping[str, Any],
    resolved_args: Sequence[Any],
    resolved_kwargs: Mapping[str, Any],
) -> str | None:
    fb = ticket_row.get("rework_feedback")
    if (
        ticket_row["reworkable"]
        and ticket_row["current_rev"] > 1
        and isinstance(fb, dict)
        and fb.get("prior_rev") == ticket_row["current_rev"] - 1
        and ticket_row["last_head_sha"]
    ):
        return str(ticket_row["last_head_sha"])

    explicit = resolved_kwargs.get("base_commit") or resolved_kwargs.get("base_sha")
    if isinstance(explicit, Snapshot) and explicit.git_commit is not None:
        return explicit.git_commit.head_sha
    if isinstance(explicit, GitCommitRef):
        return explicit.head_sha
    if isinstance(explicit, str) and len(explicit) == 40:
        return explicit

    commits: list[GitCommitRef] = []
    _collect_git_commits(list(resolved_args), commits)
    _collect_git_commits(dict(resolved_kwargs), commits)
    if not commits:
        return None
    unique_heads = list(dict.fromkeys(c.head_sha for c in commits))
    if len(unique_heads) == 1:
        return unique_heads[0]
    result = engine.git.merge_commits(
        None, unique_heads, ref_name=f"refs/sdk/merge-inputs/{uuid4().hex[:12]}", raise_on_conflict=True
    )
    assert result.merged_commit is not None
    return result.merged_commit.head_sha


def build_agent_input_payload(
    engine: WorkflowEngine,
    *,
    run_id: str,
    ticket_row: Mapping[str, Any],
    callable_obj: Role | StepHandle,
    raw_args: Sequence[Any],
    raw_kwargs: Mapping[str, Any],
    snaps_by_tid: Mapping[str, Snapshot[Any]],
    base_sha: str | None,
    to_materialize: Mapping[str, tuple[ArtifactHandle, str]],
    decision_ctx: dict[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    args_json = [_materialize_runtime_inputs(a, snapshots_by_tid=snaps_by_tid, for_agent_json=True) for a in raw_args]
    kwargs_json = {
        k: _materialize_runtime_inputs(v, snapshots_by_tid=snaps_by_tid, for_agent_json=True)
        for k, v in raw_kwargs.items()
    }
    if len(args_json) == 1 and not kwargs_json and isinstance(args_json[0], dict):
        payload = dict(args_json[0])
    elif kwargs_json and not args_json:
        payload = dict(kwargs_json)
    elif len(args_json) == 1 and not kwargs_json:
        payload = {"_value": args_json[0]}
    else:
        payload = {"args": args_json, "kwargs": kwargs_json}

    if ticket_row.get("rework_feedback") is not None:
        payload["_sdk_rework_feedback"] = ticket_row["rework_feedback"]
    if decision_ctx is not None:
        payload["_sdk_decision_context"] = decision_ctx

    decls_json = {
        k: {"path": d.path, "required": d.required, "media_type": d.media_type, "kind": d.kind, "include_in_git": d.include_in_git}
        for k, d in callable_obj.declared_artifacts.items()
    }
    ephem_cfg = {
        "blob_dir": str(engine.blobs.root),
        "git_dir": str(engine.git.repo_path),
        "run_id": run_id,
        "ticket_id": ticket_row["ticket_id"],
        "rev": int(ticket_row["current_rev"]),
        "base_sha": base_sha,
        "produces_git_commit": callable_obj.produces_git_commit,
        "declared_artifacts": decls_json,
        "writable_paths": list(callable_obj.writable_paths) if callable_obj.writable_paths is not None else None,
        "forbidden_paths": list(callable_obj.forbidden_paths),
        "ignored_paths": list(callable_obj.ignored_paths),
        "input_artifacts": {k: {"handle": h.to_dict(), "dest": dest} for k, (h, dest) in to_materialize.items()},
        "cache_mounts": [
            {"source_dir": str(m.source_dir), "target_rel": m.target_rel, "read_only": m.read_only}
            for m in callable_obj.cache_mounts
        ],
        "session_mode": callable_obj.session_mode,
        "resume_session_id": ticket_row.get("last_session_id"),
    }
    return payload, ephem_cfg


def _execute_subworkflow(
    engine: WorkflowEngine, run_id: str, ticket_row: Mapping[str, Any], cancel_ev: threading.Event | None
) -> None:
    ticket_id = str(ticket_row["ticket_id"])
    rev = int(ticket_row["current_rev"])
    subwf = definitions_for(run_id).subworkflows[str(ticket_row["role"])]
    snaps_by_tid = load_lineage_snapshots(engine, run_id, ticket_row["input_lineage"])
    child_ctx = WorkflowContext(
        engine, run_id=run_id, scope_path=ticket_id, owner_loop_key=ticket_row.get("owner_loop_key")
    )
    args_with_proxies = [rebuild_arg_with_tickets(engine, a, child_ctx, snaps_by_tid) for a in ticket_row["payload"]["args"]]
    kwargs_with_proxies = {
        k: rebuild_arg_with_tickets(engine, v, child_ctx, snaps_by_tid) for k, v in ticket_row["payload"]["kwargs"].items()
    }
    engine.store.record_trace(run_id, "subworkflow_started", ticket_id=ticket_id, rev=rev)
    status, result_val = engine._drive_replay(subwf.fn, child_ctx, *args_with_proxies, **kwargs_with_proxies)
    if status == "suspended":
        waiting = set(result_val or ())
        with engine._lock:
            if waiting and (cancel_ev is None or not cancel_ev.is_set()):
                epoch = engine.store.current_driver_epoch(run_id)
                engine._subworkflow_waiters[(run_id, epoch, ticket_id)] = waiting
        engine.store.set_ticket_state(run_id, ticket_id, "pending", expected_rev=rev)
        return

    out_lineage: list[tuple[str, int]] = list(child_ctx._resolved_lineage)
    out_artifacts: dict[str, ArtifactHandle] = {}
    out_commits: list[GitCommitRef] = []
    out_data = _encode_subworkflow_output(result_val, lineage=out_lineage, artifacts=out_artifacts, git_commits=out_commits)
    out_data = validate_schema(out_data, None, path=f"subworkflow.{subwf.name}.output")
    merged_gc: dict[str, Any] | None = None
    if len(out_commits) == 1:
        merged_gc = out_commits[0].to_dict()
    elif len(out_commits) > 1:
        heads = list(dict.fromkeys(c.head_sha for c in out_commits))
        if len(heads) == 1:
            merged_gc = out_commits[0].to_dict()
        else:
            mres = engine.git.merge_commits(None, heads, ref_name=f"refs/sdk/subwf/{uuid4().hex[:10]}", raise_on_conflict=True)
            assert mres.merged_commit is not None
            merged_gc = mres.merged_commit.to_dict()
    engine.store.settle_ticket(
        run_id=run_id,
        ticket_id=ticket_id,
        rev=rev,
        role=str(ticket_row["role"]),
        instance_key=ticket_row["instance_key"],
        input_digest=str(ticket_row["input_digest"]),
        input_lineage=ticket_row["input_lineage"],
        data=out_data,
        artifacts={k: v.to_dict() for k, v in out_artifacts.items()},
        git_commit=merged_gc,
        session_id=None,
        invocation_id=f"subwf:{digest([run_id, ticket_id, rev])[:16]}",
    )


def execute_ticket(
    engine: WorkflowEngine,
    run_id: str,
    ticket_row: Mapping[str, Any],
    wf_def: WorkflowDefinition,
    cancel_ev: threading.Event | None = None,
) -> None:
    ticket_id = str(ticket_row["ticket_id"])
    rev = int(ticket_row["current_rev"])
    attempts = engine.store.increment_ticket_attempt(run_id, ticket_id)
    reopen_epoch = engine.store.get_reopen_epoch(run_id)

    if ticket_row["kind"] == "subworkflow":
        _execute_subworkflow(engine, run_id, ticket_row, cancel_ev)
        return

    callable_obj = definitions_for(run_id).callables[str(ticket_row["role"])]
    snaps_by_tid = load_lineage_snapshots(engine, run_id, ticket_row["input_lineage"])
    raw_args = list(ticket_row["payload"]["args"])
    raw_kwargs = dict(ticket_row["payload"]["kwargs"])
    decision_ctx = ticket_row["payload"].get("_sdk_decision_context")
    resolved_args_py = [
        _materialize_runtime_inputs(
            a, snapshots_by_tid=snaps_by_tid, for_agent_json=False, blob_store=engine.blobs, git_store=engine.git
        )
        for a in raw_args
    ]
    resolved_kwargs_py = {
        k: _materialize_runtime_inputs(
            v, snapshots_by_tid=snaps_by_tid, for_agent_json=False, blob_store=engine.blobs, git_store=engine.git
        )
        for k, v in raw_kwargs.items()
    }
    base_sha = resolve_base_sha(engine, ticket_row, resolved_args_py, resolved_kwargs_py)
    if getattr(callable_obj, "requires_git_commit", False) and base_sha is None:
        raise ContractError(f"{callable_obj.name} requires an upstream Git commit (requires_git_commit=True)")
    if callable_obj.input_schema is not None:
        candidate = (
            _unwrap_for_input_schema(resolved_args_py[0])
            if len(resolved_args_py) == 1 and not resolved_kwargs_py
            else (
                _unwrap_for_input_schema(resolved_kwargs_py)
                if resolved_kwargs_py and not resolved_args_py
                else (
                    {}
                    if not resolved_args_py and not resolved_kwargs_py
                    else {"args": _unwrap_for_input_schema(resolved_args_py), "kwargs": _unwrap_for_input_schema(resolved_kwargs_py)}
                )
            )
        )
        validate_schema(candidate, callable_obj.input_schema, path=f"{callable_obj.name}.input")

    upstream_artifacts: dict[str, ArtifactHandle] = {}
    _collect_artifacts(resolved_args_py, upstream_artifacts)
    _collect_artifacts(resolved_kwargs_py, upstream_artifacts)
    to_materialize: dict[str, tuple[ArtifactHandle, str]] = {}
    for art_name, dest_rel in callable_obj.consumed_artifacts.items():
        if art_name not in upstream_artifacts:
            raise ContractError(f"{callable_obj.name} requires consumed artifact {art_name!r}, not produced upstream")
        to_materialize[art_name] = (upstream_artifacts[art_name], dest_rel)

    engine.store.record_trace(
        run_id,
        "ticket_dispatched",
        ticket_id=ticket_id,
        rev=rev,
        payload={
            "role": ticket_row["role"],
            "instance_key": ticket_row["instance_key"],
            "kind": ticket_row["kind"],
            "base_sha": base_sha,
            "resume_from": ticket_row["last_invocation_id"],
            "session_id": ticket_row["last_session_id"],
        },
    )

    handler_fn = engine._resolve_handler(ticket_row, callable_obj)
    run_deadline = wf_def.supervision.deadline if wf_def.supervision is not None else None
    cancel_check = engine._make_cancel_check(run_id, run_deadline, cancel_ev=cancel_ev)
    attempt_uid = uuid4().hex[:12]
    if handler_fn is not None:
        ws_dir = (
            engine.sdk_dir
            / "workspaces"
            / f"{digest([run_id, ticket_id, ticket_row['instance_key'] or '', str(rev)])[:20]}-{attempt_uid}"
            / "workspace"
        )
        resolved_base, input_hashes = engine.git.checkout_workspace(
            ws_dir,
            base_sha,
            artifacts_to_materialize=to_materialize,
            blob_store=engine.blobs,
            cache_mounts=callable_obj.cache_mounts,
        )
        step_timeout = getattr(callable_obj, "timeout_seconds", None)
        init_sess = (
            (ticket_row["last_session_id"] or f"sdk-sess:{digest([run_id, ticket_id])[:16]}")
            if callable_obj.session_mode == "keyed"
            else None
        )
        step_ctx = StepContext(
            ticket_id=ticket_id,
            rev=rev,
            workspace=ws_dir,
            blobs=engine.blobs,
            git=engine.git,
            base_sha=resolved_base,
            rework_feedback=ticket_row["rework_feedback"],
            session_id=init_sess,
            declared_artifacts=callable_obj.declared_artifacts,
            decision_context=decision_ctx,
            role=str(ticket_row["role"]),
            ticket_kind=str(ticket_row["kind"]),
            instance_key=ticket_row["instance_key"],
            timeout_seconds=step_timeout,
            cancel_check=cancel_check,
        )
        try:
            t0 = time.monotonic()
            if isinstance(handler_fn, StepHandle) and handler_fn.isolate_process:
                eff_iso_timeout = step_timeout
                if run_deadline is not None:
                    rem_dl = max(0.05, run_deadline - time.time())
                    eff_iso_timeout = rem_dl if eff_iso_timeout is None else min(eff_iso_timeout, rem_dl)
                iso_out = run_isolated_step(
                    handler_fn,
                    tuple(resolved_args_py),
                    resolved_kwargs_py,
                    step_meta={
                        "ticket_id": ticket_id,
                        "rev": rev,
                        "workspace": str(ws_dir),
                        "blobs_dir": str(engine.blobs.root),
                        "git_dir": str(engine.git.repo_path),
                        "base_sha": resolved_base,
                        "rework_feedback": ticket_row["rework_feedback"],
                        "session_id": step_ctx.session_id,
                        "declared_artifacts": dict(callable_obj.declared_artifacts),
                        "decision_context": decision_ctx,
                        "role": str(ticket_row["role"]),
                        "ticket_kind": str(ticket_row["kind"]),
                        "instance_key": ticket_row["instance_key"],
                        "timeout_seconds": step_timeout,
                        "wants_ctx": handler_fn._wants_ctx,
                    },
                    timeout_seconds=eff_iso_timeout,
                    cancel_check=cancel_check,
                )
                raw_out = _rebind_triad_refs(iso_out["value"], engine.blobs, engine.git)
                for k, art_dict in (iso_out.get("published_artifacts") or {}).items():
                    step_ctx._published_artifacts[k] = ArtifactHandle.from_dict(art_dict, blob_store=engine.blobs)
                if iso_out.get("bound_session_id"):
                    step_ctx._bound_session_id = str(iso_out["bound_session_id"])
            elif isinstance(handler_fn, StepHandle):
                raw_out = handler_fn.invoke_direct(step_ctx, *resolved_args_py, **resolved_kwargs_py)
            else:
                wants = StepHandle._detect_wants_ctx(handler_fn)
                raw_out = (
                    handler_fn(step_ctx, *resolved_args_py, **resolved_kwargs_py)
                    if wants
                    else handler_fn(*resolved_args_py, **resolved_kwargs_py)
                )
                if inspect.isawaitable(raw_out):
                    raw_out = _run_awaitable_sync(raw_out)
            if step_timeout is not None and (time.monotonic() - t0) > step_timeout:
                raise StepTimeoutError(f"@step {callable_obj.name!r} exceeded timeout_seconds={step_timeout}")

            out_data = raw_out.to_dict() if isinstance(raw_out, Decision) else raw_out
            if callable_obj.output_schema is not None and ticket_row["kind"] != "decision":
                out_data = validate_schema(out_data, callable_obj.output_schema, path=f"{callable_obj.name}.output")
            else:
                out_data = validate_schema(out_data, None, path=f"{callable_obj.name}.output")

            rem_decls = {k: d for k, d in callable_obj.declared_artifacts.items() if k not in step_ctx._published_artifacts}
            pub_ignored = [
                callable_obj.declared_artifacts[k].path
                for k in step_ctx._published_artifacts
                if k in callable_obj.declared_artifacts and callable_obj.declared_artifacts[k].path
            ]
            eff_ignored = (*callable_obj.ignored_paths, *pub_ignored)
            cache_rels = [m.target_rel for m in callable_obj.cache_mounts]
            harvested, git_ref = engine.git.harvest_and_commit(
                ws_dir,
                resolved_base,
                ticket_id=f"{ticket_id}/{attempt_uid}",
                rev=rev,
                run_id=run_id,
                declared_artifacts=rem_decls,
                blob_store=engine.blobs,
                produces_git_commit=callable_obj.produces_git_commit,
                writable_paths=callable_obj.writable_paths,
                forbidden_paths=callable_obj.forbidden_paths,
                ignored_paths=eff_ignored,
                input_artifact_hashes=input_hashes,
                cache_mount_rels=cache_rels,
                message=f"sdk: settle {ticket_id} v{rev}",
                keep_empty_ws_dir=False,
            )
            all_arts = {**harvested, **step_ctx._published_artifacts}
            session_id = step_ctx._bound_session_id
            if session_id is None and callable_obj.session_mode == "keyed":
                session_id = ticket_row["last_session_id"] or f"sdk-sess:{digest([run_id, ticket_id])[:16]}"
            inv_id = f"step:{digest([run_id, ticket_id, rev])[:16]}"
            engine.store.settle_ticket(
                run_id=run_id,
                ticket_id=ticket_id,
                rev=rev,
                role=str(ticket_row["role"]),
                instance_key=ticket_row["instance_key"],
                input_digest=str(ticket_row["input_digest"]),
                input_lineage=ticket_row["input_lineage"],
                data=out_data,
                artifacts={k: v.to_dict() for k, v in all_arts.items()},
                git_commit=None if git_ref is None else git_ref.to_dict(),
                session_id=session_id,
                invocation_id=inv_id,
            )
        except BaseException:
            engine.git.wipe_workspace(
                ws_dir,
                cache_mount_rels=[m.target_rel for m in callable_obj.cache_mounts],
                keep_empty_dir=False,
            )
            raise

    elif engine.agent_app is not None:
        payload, ephem_cfg = build_agent_input_payload(
            engine,
            run_id=run_id,
            ticket_row=ticket_row,
            callable_obj=callable_obj,
            raw_args=raw_args,
            raw_kwargs=raw_kwargs,
            snaps_by_tid=snaps_by_tid,
            base_sha=base_sha,
            to_materialize=to_materialize,
            decision_ctx=decision_ctx,
        )
        resume_inv: str | None = None
        last_inv = ticket_row.get("last_invocation_id")
        if callable_obj.session_mode == "keyed" and last_inv:
            prior = engine.agent_app.get_invocation(last_inv)
            if prior is not None and prior.get("session_id"):
                resume_inv = str(last_inv)
        if cancel_check():
            if run_deadline is not None and time.time() >= run_deadline:
                raise StepTimeoutError("workflow deadline exceeded", reaped=True, timed_out=True)
            raise WorkflowExecutionError("workflow cancelled", ticket_id=ticket_id, error_type="Cancelled")
        inv_timeout = None if run_deadline is None else max(0.05, run_deadline - time.time())
        inv_meta: dict[str, Any] = {"_sdk_internal_ephemeral": ephem_cfg, "_sdk_internal_allow_prompt_file": False}
        if decision_ctx is not None:
            inv_meta["decision_context"] = decision_ctx
        inv = engine._invoke_agent(
            run_id, str(ticket_row["role"]),
            payload,
            request_id=f"wf:{run_id}:{ticket_id}:e{reopen_epoch}:v{rev}:a{attempts}",
            root_run_id=run_id,
            session_key=f"{run_id}:{ticket_id}",
            session_mode=callable_obj.session_mode,
            resume_from=resume_inv,
            timeout=inv_timeout,
            metadata=inv_meta,
        )
        raw_out = None
        while True:
            if cancel_check():
                inv.cancel()
                try:
                    inv.wait(timeout=5.0)
                except Exception:
                    pass
                if run_deadline is not None and time.time() >= run_deadline:
                    raise StepTimeoutError("workflow deadline exceeded", reaped=True, timed_out=True)
                raise WorkflowExecutionError("workflow cancelled", ticket_id=ticket_id, error_type="Cancelled")
            try:
                raw_out = inv.wait(timeout=0.05)
                break
            except TimeoutError:
                continue
            except Exception as inv_exc:
                inv_row = engine.agent_app.get_invocation(inv.invocation_id) or {}
                inv_err = inv_row.get("error") or {}
                if isinstance(inv_err, Mapping) and inv_err and type(inv_exc).__name__ == "AgentExecutionError":
                    raise WorkflowExecutionError(str(inv_exc), ticket_id=ticket_id, error_type=str(inv_err.get("error_type") or inv_err.get("type") or type(inv_exc).__name__), details=dict(inv_err)) from inv_exc
                raise
        inv_row = engine.agent_app.get_invocation(inv.invocation_id) or {}
        settlement = engine._read_settlement(inv.invocation_id)
        out_data = raw_out.to_dict() if isinstance(raw_out, Decision) else raw_out
        if callable_obj.output_schema is not None and ticket_row["kind"] != "decision":
            out_data = validate_schema(out_data, callable_obj.output_schema, path=f"{callable_obj.name}.output")
        else:
            out_data = validate_schema(out_data, None, path=f"{callable_obj.name}.output")
        engine.store.settle_ticket(
            run_id=run_id,
            ticket_id=ticket_id,
            rev=rev,
            role=str(ticket_row["role"]),
            instance_key=ticket_row["instance_key"],
            input_digest=str(ticket_row["input_digest"]),
            input_lineage=ticket_row["input_lineage"],
            data=out_data,
            artifacts=settlement.get("artifacts") or {},
            git_commit=settlement.get("git_commit"),
            session_id=settlement.get("session_id") or inv_row.get("session_id"),
            invocation_id=inv.invocation_id,
        )
        engine._delete_settlement(inv.invocation_id)

    elif engine._ephemeral_adapter is not None:
        payload, ephem_cfg = build_agent_input_payload(
            engine,
            run_id=run_id,
            ticket_row=ticket_row,
            callable_obj=callable_obj,
            raw_args=raw_args,
            raw_kwargs=raw_kwargs,
            snaps_by_tid=snaps_by_tid,
            base_sha=base_sha,
            to_materialize=to_materialize,
            decision_ctx=decision_ctx,
        )
        ws_dir = (
            engine.sdk_dir
            / "workspaces"
            / f"{digest([run_id, ticket_id, ticket_row['instance_key'] or '', str(rev)])[:20]}-{attempt_uid}"
            / "workspace"
        )
        ws_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        inv_id = f"wfadp:{digest([run_id, ticket_id, reopen_epoch, rev, attempts])[:16]}"
        session_id = ticket_row["last_session_id"] if callable_obj.session_mode == "keyed" else None
        if session_id is None and callable_obj.session_mode == "keyed":
            session_id = f"sdk-sess:{digest([run_id, ticket_id])[:16]}"
        host_port = DirectWorkflowHostPort(
            invocation_id=inv_id,
            agent=str(ticket_row["role"]),
            run_id=run_id,
            workspace=ws_dir,
            deadline=run_deadline if run_deadline is not None else time.time() + 3600.0,
            declared_artifacts=ephem_cfg["declared_artifacts"],
            cancel_check=cancel_check,
        )
        try:
            if engine._ephemeral_adapter.capabilities().needs_process_guard:
                host_port.start_http()
            req_meta: dict[str, Any] = {"_sdk_internal_ephemeral": ephem_cfg, "_sdk_internal_allow_prompt_file": False}
            if decision_ctx is not None:
                req_meta["decision_context"] = decision_ctx
            req = RuntimeRequest(
                invocation_id=inv_id,
                agent=str(ticket_row["role"]),
                config=getattr(callable_obj, "agent_config", {}),
                prompt="",
                input=payload,
                workspace=ws_dir,
                state_dir=engine.state_dir,
                session_id=session_id,
                deadline=host_port._deadline,
                metadata=req_meta,
            )
            res = engine._ephemeral_adapter.execute(req, host_port)
            settlement = engine._read_settlement(inv_id)
            out_data = res.output.to_dict() if isinstance(res.output, Decision) else res.output
            if callable_obj.output_schema is not None and ticket_row["kind"] != "decision":
                out_data = validate_schema(out_data, callable_obj.output_schema, path=f"{callable_obj.name}.output")
            else:
                out_data = validate_schema(out_data, None, path=f"{callable_obj.name}.output")
            engine.store.settle_ticket(
                run_id=run_id,
                ticket_id=ticket_id,
                rev=rev,
                role=str(ticket_row["role"]),
                instance_key=ticket_row["instance_key"],
                input_digest=str(ticket_row["input_digest"]),
                input_lineage=ticket_row["input_lineage"],
                data=out_data,
                artifacts=settlement.get("artifacts") or {},
                git_commit=settlement.get("git_commit"),
                session_id=settlement.get("session_id") or res.session_id or session_id,
                invocation_id=inv_id,
            )
            engine._delete_settlement(inv_id)
        finally:
            host_port.close()
            engine.git.wipe_workspace(
                ws_dir,
                cache_mount_rels=[m.target_rel for m in callable_obj.cache_mounts],
                keep_empty_dir=False,
            )
    else:
        raise WorkflowExecutionError(
            f"no handler, AgentApp, or RuntimeAdapter configured for role {ticket_row['role']!r}",
            ticket_id=ticket_id,
        )


__all__ = ["execute_ticket"]
