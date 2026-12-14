"""Zero-token static/dynamic dry-run workflow verifier (`testrun_workflow`, `roles_from_spec`, `load_workflow_target`)."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
import importlib
import importlib.util
from pathlib import Path
import sys
import tempfile
from typing import Any
from uuid import uuid4

from ..agents.spec import ApplicationSpec
from ..core.errors import digest
from ..workspace.git_store import BuildCacheMount, normalize_relative_path
from .contracts import (
    ArtifactDecl,
    ContractError,
    Decision,
    synthesize_mock,
)
from .engine import Role, StepContext, StepHandle, WorkflowDefinition, WorkflowEngine
from .testrun_render import (
    HandoffEdge,
    HandoffNode,
    TestrunDiagnostic,
    TestrunResult,
)


def roles_from_spec(spec: ApplicationSpec | Mapping[str, Any] | str | Path) -> dict[str, Role]:
    """Build declarative `Role` handles directly from an `ApplicationSpec` or `agents.yaml`."""
    if isinstance(spec, ApplicationSpec):
        raw = spec.to_dict()
    elif isinstance(spec, (str, Path)):
        raw = ApplicationSpec.from_yaml(spec).to_dict()
    elif isinstance(spec, Mapping):
        raw = ApplicationSpec.from_mapping(spec).to_dict()
    else:
        raise ContractError(f"unsupported spec type for roles_from_spec: {type(spec).__name__}")

    roles: dict[str, Role] = {}
    for name, cfg in raw.get("agents", {}).items():
        inp_schema = (cfg.get("input") or {}).get("schema")
        out_cfg = cfg.get("output") or {}
        out_schema = out_cfg.get("schema")
        declared = out_cfg.get("declared")
        consumed = cfg.get("consumed_artifacts")
        session_cfg = cfg.get("session") or {}
        session_mode = cfg.get("session_mode") or session_cfg.get("mode") or "keyed"
        if session_mode not in ("keyed", "new"):
            session_mode = "keyed"
        raw_mounts = cfg.get("cache_mounts") or ()
        mounts = [
            m
            if isinstance(m, BuildCacheMount)
            else BuildCacheMount(
                source_dir=Path(m["source_dir"]),
                target_rel=str(m["target_rel"]),
                read_only=bool(m.get("read_only", True)),
                strategy=m.get("strategy", "copy"),
            )
            for m in raw_mounts
        ]
        roles[name] = Role(
            name,
            input_schema=inp_schema,
            output_schema=out_schema,
            declared_artifacts=declared,
            consumed_artifacts=consumed,
            produces_git_commit=bool(cfg.get("produces_git_commit", False)),
            requires_git_commit=bool(cfg.get("requires_git_commit", False)),
            writable_paths=cfg.get("writable_paths"),
            forbidden_paths=cfg.get("forbidden_paths"),
            ignored_paths=cfg.get("ignored_paths"),
            reworkable=bool(cfg.get("reworkable", True)),
            session_mode=session_mode,
            agent_config=cfg,
            sync_settled_peers_on_rework=cfg.get("sync_settled_peers_on_rework", False),
            rework_conflict_policy=cfg.get("rework_conflict_policy", "auto_by_cause"),
            cache_mounts=mounts,
        )
    return roles


def load_workflow_target(target: str | Path, *, workflow_name: str | None = None) -> WorkflowDefinition:
    """Load a `@workflow` definition from `path/to/file.py[:attr]` or `package.module[:attr]`."""
    raw = str(target)
    module_or_path = raw
    attr_name = workflow_name
    if ":" in raw and not (len(raw) >= 2 and raw[1] == ":" and Path(raw).exists()):
        left, right = raw.rsplit(":", 1)
        if left:
            module_or_path = left
            if attr_name is None:
                attr_name = right

    p = Path(module_or_path)
    if p.exists() and p.is_file():
        mod_name = f"_dispatcher_testrun_{abs(hash(str(p.resolve())))}"
        spec = importlib.util.spec_from_file_location(mod_name, str(p.resolve()))
        if spec is None or spec.loader is None:
            raise ContractError(f"failed to load workflow module from {p}")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
    else:
        mod = importlib.import_module(module_or_path)

    if attr_name is not None:
        obj = getattr(mod, attr_name, None)
        if not isinstance(obj, WorkflowDefinition):
            raise ContractError(f"attribute {attr_name!r} in {module_or_path!r} is not a @workflow")
        return obj

    found = [v for v in vars(mod).values() if isinstance(v, WorkflowDefinition)]
    if len(found) == 1:
        return found[0]
    if not found:
        raise ContractError(f"no @workflow found in {module_or_path!r}")
    raise ContractError(
        f"multiple @workflow definitions found in {module_or_path!r}: {[w.name for w in found]!r}; pass --workflow"
    )


def _choose_mock_git_path(callable_obj: Role | StepHandle, ticket_id: str = "") -> str:
    fname = f"mock_{digest(ticket_id)[:8]}.txt" if ticket_id else "mock_change.txt"
    wp = callable_obj.writable_paths
    if wp:
        pat = str(wp[0]).replace("\\", "/")
        while pat.startswith("./"):
            pat = pat[2:]
        pat = pat.lstrip("/")
        if pat.endswith("/**"):
            return normalize_relative_path(f"{pat[:-3]}/{fname}")
        if pat.endswith("/*"):
            return normalize_relative_path(f"{pat[:-2]}/{fname}")
        if "*" not in pat and not pat.endswith("/"):
            return normalize_relative_path(pat)
        return normalize_relative_path(pat.replace("**", "mock").replace("*", fname))
    return f".sdk_{fname}" if ticket_id else ".sdk_mock_commit.txt"


def _write_mock_artifact_file(ws: Path, decl: ArtifactDecl, name: str) -> None:
    if not decl.path:
        return
    dest = ws / normalize_relative_path(decl.path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if decl.kind == "json" or dest.suffix == ".json":
        dest.write_text(f'{{"mock_artifact": "{name}"}}\n', encoding="utf-8")
    elif decl.kind == "bytes":
        dest.write_bytes(f"mock:{name}".encode("utf-8"))
    else:
        dest.write_text(f"mock artifact {name}\n", encoding="utf-8")


class _TestrunEngine(WorkflowEngine):
    def __init__(
        self,
        state_dir: str | Path,
        *,
        seed_fixtures: Mapping[str, Any] | None = None,
        exercise_rework: bool = True,
        mock_steps: bool = False,
    ) -> None:
        super().__init__(state_dir, enable_dbos=False)
        self.seed_fixtures = dict(seed_fixtures or {})
        self.exercise_rework = exercise_rework
        self.mock_steps = mock_steps
        self._skip_external_cache_mounts = bool(mock_steps)
        self._is_testrun = True
        self._exercised_reworks: set[tuple[str, str]] = set()
        self._session_observations: dict[str, list[tuple[int, str | None]]] = {}

    def _resolve_handler(self, ticket_row: Mapping[str, Any], callable_obj: Role | StepHandle) -> Callable[..., Any]:
        if isinstance(callable_obj, StepHandle) and not self.mock_steps and ticket_row["kind"] != "decision":
            return callable_obj

        tid = str(ticket_row["ticket_id"])
        role_name = str(ticket_row["role"])
        inst = ticket_row.get("instance_key")
        kind = str(ticket_row["kind"])

        def _mock_handler(step_ctx: StepContext, *args: Any, **kwargs: Any) -> Any:
            if callable_obj.session_mode == "keyed":
                sess = step_ctx.session_id or f"mock-sess:{role_name}:{inst or 'default'}"
            else:
                sess = f"mock-new:{tid}:v{step_ctx.rev}"
            step_ctx.bind_session(sess)
            self._session_observations.setdefault(tid, []).append((step_ctx.rev, sess))

            if kind == "decision":
                dctx = step_ctx.decision_context or {}
                loop_key = str(dctx.get("loop_key") or "")
                allowed = list(dctx.get("allowed_rework_targets") or ())
                cur_round = int(dctx.get("round") or 1)
                max_rounds = dctx.get("max_rounds")
                max_per_tgt = dctx.get("max_rounds_per_target")
                max_stag = dctx.get("max_stagnant_rounds")
                has_metric = bool(dctx.get("has_progress_metric"))
                can_rework = (
                    bool(dctx.get("can_rework", True))
                    and (max_rounds is None or cur_round < int(max_rounds))
                    and (max_per_tgt is None or int(max_per_tgt) > 1)
                    and (max_stag is None or int(max_stag) > 1 or has_metric)
                )
                r_key = (loop_key, tid)
                if self.exercise_rework and can_rework and allowed and r_key not in self._exercised_reworks:
                    self._exercised_reworks.add(r_key)
                    return Decision.rework(allowed[0]["ticket_id"], instructions="[testrun] verify rework back-edge")
                return Decision.ok("[testrun] ok")

            for art_name, decl in callable_obj.declared_artifacts.items():
                if decl.path:
                    _write_mock_artifact_file(step_ctx.workspace, decl, art_name)
                elif decl.kind == "json":
                    step_ctx.publish_artifact(art_name, {"mock_artifact": art_name, "rev": step_ctx.rev})
                elif decl.kind == "bytes":
                    step_ctx.publish_artifact(art_name, b"mock")
                else:
                    step_ctx.publish_artifact(art_name, f"mock-{art_name}")

            if callable_obj.produces_git_commit and not any(
                d.path and d.include_in_git for d in callable_obj.declared_artifacts.values()
            ):
                rel = _choose_mock_git_path(callable_obj, ticket_id=tid)
                p = step_ctx.workspace / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(f"mock commit {tid} v{step_ctx.rev}\n", encoding="utf-8")

            for key_cand in (tid, f"{role_name}[{inst}]" if inst is not None else "", role_name):
                if key_cand and key_cand in self.seed_fixtures:
                    return self.seed_fixtures[key_cand]
            if callable_obj.output_schema is not None:
                return synthesize_mock(callable_obj.output_schema)
            return {"mock": role_name, "rev": step_ctx.rev}

        return _mock_handler


def _build_handoff_graph(engine: _TestrunEngine, run_id: str, callables: Mapping[str, Role | StepHandle]) -> tuple[list[HandoffNode], list[HandoffEdge]]:
    tickets = engine.store.list_tickets(run_id)
    decisions = engine.store.list_decisions(run_id)
    nodes: list[HandoffNode] = []
    edges: list[HandoffEdge] = []
    by_id = {t["ticket_id"]: t for t in tickets}

    for t in tickets:
        tid = t["ticket_id"]
        c_base = callables.get(t["role"])
        c_obj = c_base.for_instance(t.get("instance_key")) if isinstance(c_base, Role) else c_base
        sess_mode = c_obj.session_mode if c_obj is not None else ("keyed" if t["kind"] == "role" else "new")
        snap = engine.store.get_snapshot(run_id, tid, t["settled_rev"]) if t["settled_rev"] > 0 else None
        arts = tuple(sorted((snap or {}).get("artifacts", {}).keys()))
        has_git = bool((snap or {}).get("git_commit"))
        nodes.append(
            HandoffNode(
                node_id=tid,
                ticket_id=tid,
                role=t["role"],
                instance_key=t["instance_key"],
                kind=t["kind"],
                reworkable=bool(t["reworkable"]),
                session_mode=sess_mode,
                session_id=t.get("last_session_id"),
                rev=int(t["current_rev"]),
                scope_path=t["scope_path"],
                artifacts=arts,
                has_git_commit=has_git,
                state=t["state"],
            )
        )
        for up_tid, _up_rev in t.get("input_lineage") or ():
            if up_tid in by_id:
                up_snap = engine.store.get_snapshot(run_id, up_tid)
                up_arts = tuple(sorted((up_snap or {}).get("artifacts", {}).keys()))
                edges.append(
                    HandoffEdge(
                        source=up_tid,
                        target=tid,
                        kind="lineage",
                        label=", ".join(up_arts) if up_arts else "data",
                        artifacts=up_arts,
                        has_git=bool((up_snap or {}).get("git_commit")),
                    )
                )

    for d in decisions:
        if d["action"] == "rework" and d.get("target_ticket_id"):
            rev_tid = d["reviewer_ticket_id"]
            tgt_tid = str(d["target_ticket_id"])
            obs = engine._session_observations.get(tgt_tid, [])
            preserved = len({s for _r, s in obs if s}) == 1 and len(obs) >= 2
            edges.append(
                HandoffEdge(
                    source=rev_tid,
                    target=tgt_tid,
                    kind="rework",
                    label=f"rework (r{d.get('round_num') or 1})",
                    session_preserved=preserved if obs else None,
                )
            )
    return nodes, edges


def _collect_diagnostics(
    engine: _TestrunEngine,
    run_id: str,
    *,
    callables: Mapping[str, Role | StepHandle],
    expected_roles: set[str],
    run_error: dict[str, Any] | None,
    parked_report: dict[str, Any] | None,
    status: str,
) -> list[TestrunDiagnostic]:
    diags: list[TestrunDiagnostic] = []
    tickets = engine.store.list_tickets(run_id)
    decisions = engine.store.list_decisions(run_id)
    invoked_roles = {
        t["role"] for t in tickets if not (t["state"] == "pending" and int(t["settled_rev"] or 0) == 0)
    }

    for dead in sorted(expected_roles - invoked_roles):
        diags.append(
            TestrunDiagnostic(
                severity="error",
                code="dead_agent",
                role=dead,
                message=f"Expected role {dead!r} was never invoked during workflow dry-run",
            )
        )
    if status == "succeeded":
        seen_unawaited_roles: set[str] = set(expected_roles)
        for t in tickets:
            if t["state"] == "pending" and int(t["settled_rev"] or 0) == 0 and t["role"] not in seen_unawaited_roles:
                seen_unawaited_roles.add(str(t["role"]))
                diags.append(
                    TestrunDiagnostic(
                        severity="error",
                        code="dead_agent",
                        role=t["role"],
                        ticket_id=t["ticket_id"],
                        message=f"Spawned ticket {t['ticket_id']!r} ({t['role']!r}) remained pending without being awaited",
                    )
                )

    for t in tickets:
        c_base = callables.get(t["role"])
        c_obj = c_base.for_instance(t.get("instance_key")) if isinstance(c_base, Role) else c_base
        if t["kind"] == "decision":
            dctx = (t.get("payload") or {}).get("_sdk_decision_context") or {}
            allowed = dctx.get("allowed_rework_targets") or []
            if not allowed:
                diags.append(
                    TestrunDiagnostic(
                        severity="error",
                        code="empty_rework_targets",
                        role=t["role"],
                        ticket_id=t["ticket_id"],
                        message=f"Converge decision {t['role']!r} has no reachable reworkable upstream targets",
                    )
                )
            for tgt in allowed:
                tgt_row = next((x for x in tickets if x["ticket_id"] == tgt.get("ticket_id")), None)
                tgt_base = callables.get(tgt_row["role"]) if tgt_row else None
                tgt_c = tgt_base.for_instance(tgt_row.get("instance_key")) if (tgt_row and isinstance(tgt_base, Role)) else tgt_base
                if tgt_c is not None and tgt_c.reworkable and tgt_c.session_mode == "new":
                    diags.append(
                        TestrunDiagnostic(
                            severity="error",
                            code="lost_session_continuity",
                            role=tgt_c.name,
                            ticket_id=tgt.get("ticket_id"),
                            message=f"Reworkable role {tgt_c.name!r} uses session_mode='new' and loses session context across reworks",
                        )
                    )

        if t["state"] == "settled" and int(t["current_rev"]) > 1 and c_obj is not None and c_obj.reworkable:
            obs = [s for _r, s in engine._session_observations.get(t["ticket_id"], []) if s]
            if len(set(obs)) > 1:
                if not any(d.code == "lost_session_continuity" and d.ticket_id == t["ticket_id"] for d in diags):
                    diags.append(
                        TestrunDiagnostic(
                            severity="error",
                            code="lost_session_continuity",
                            role=t["role"],
                            ticket_id=t["ticket_id"],
                            message=f"Ticket {t['ticket_id']!r} switched session_id across rework revisions: {obs!r}",
                        )
                    )

    reworked_tids = {d["target_ticket_id"] for d in decisions if d["action"] == "rework" and d.get("target_ticket_id")}
    for tid in reworked_tids:
        t_row = engine.store.get_ticket(run_id, str(tid))
        if t_row and t_row.get("instance_key") is None and t_row.get("owner_loop_key") is None:
            pass

    if status != "succeeded":
        msg = (run_error or {}).get("message") or (parked_report or {}).get("reason") or f"workflow ended with {status!r}"
        diags.append(
            TestrunDiagnostic(
                severity="error",
                code="broken_handoff",
                ticket_id=(run_error or {}).get("ticket_id"),
                message=str(msg),
                details={"status": status, "error": run_error, "parked_report": parked_report},
            )
        )
    return diags


def testrun_workflow(
    wf: WorkflowDefinition | Callable[..., Any],
    request: Any = None,
    *,
    expected_roles: Iterable[str] | None = None,
    spec: ApplicationSpec | Mapping[str, Any] | str | Path | None = None,
    seed_fixtures: Mapping[str, Any] | None = None,
    exercise_rework: bool = True,
    mock_steps: bool = False,
    state_dir: str | Path | None = None,
    run_id: str | None = None,
) -> TestrunResult:
    """Dry-run a `@workflow` using zero tokens, validating Triad contracts, rework back-edges, and role coverage."""
    if run_id is None:
        run_id = f"testrun-{uuid4().hex}"
    wf_def = wf if isinstance(wf, WorkflowDefinition) else WorkflowDefinition(wf)
    exp_set: set[str] = {str(r) for r in (expected_roles or ())}
    if spec is not None:
        exp_set.update(roles_from_spec(spec).keys())
    if isinstance(wf_def.roles, Mapping):
        exp_set.update(str(k) for k in wf_def.roles.keys())
    elif isinstance(wf_def.roles, Sequence):
        exp_set.update(str(getattr(r, "name", r)) for r in wf_def.roles)

    req_val = request if wf_def.accepts_request else None
    temp_ctx = tempfile.TemporaryDirectory(prefix="sdk-testrun-") if state_dir is None else None
    root_dir = Path(temp_ctx.name) if temp_ctx is not None else Path(state_dir)  # type: ignore[arg-type]

    try:
        engine = _TestrunEngine(
            root_dir,
            seed_fixtures=seed_fixtures,
            exercise_rework=exercise_rework,
            mock_steps=mock_steps,
        )
        try:
            try:
                wf_run = engine.run(wf_def, req_val, run_id=run_id, raise_on_park=False)
                callables = wf_run._definitions.callables if wf_run._definitions is not None else {}
                status = wf_run.status
                final_val = wf_run.value
                run_err = wf_run.error
                parked = wf_run.parked_report
                app_state = wf_run.application_state or {}
            except Exception as exc:
                callables = {}
                status = "failed"
                final_val = None
                run_err = {"type": type(exc).__name__, "message": str(exc)}
                parked = None
                app_state = {}

            nodes, edges = _build_handoff_graph(engine, run_id, callables)
            events = engine.store.trace_events(run_id)
            rework_count = sum(1 for e in events if e["event_type"] == "rework_triggered")
            cache_hits = sum(1 for e in events if e["event_type"] == "ticket_cache_hit")
            diags = _collect_diagnostics(
                engine,
                run_id,
                callables=callables,
                expected_roles=exp_set,
                run_error=run_err,
                parked_report=parked,
                status=status,
            )
            return TestrunResult(
                workflow_name=wf_def.name,
                status=status,
                run_id=run_id,
                value=final_val,
                nodes=nodes,
                edges=edges,
                diagnostics=diags,
                rework_count=rework_count,
                cache_hits=cache_hits,
                trace_events=events,
                application_state=app_state,
            )
        finally:
            engine.close()
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()


testrun_workflow.__test__ = False  # type: ignore[attr-defined]


__all__ = [
    "HandoffEdge",
    "HandoffNode",
    "TestrunDiagnostic",
    "TestrunResult",
    "load_workflow_target",
    "roles_from_spec",
    "testrun_workflow",
]
