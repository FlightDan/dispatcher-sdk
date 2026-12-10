"""Ticket base SHA resolution, payload compaction, and completed-invocation adoption helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import sqlalchemy as sa

from ..agents._runtime_support import Invocation
from ..core.db import sdk_invocations
from ..core.errors import MAX_DB_HANDLE_BYTES, canonical_json
from ._dsl import Role, StepHandle, _collect_git_commits, _materialize_runtime_inputs
from ._runtime_bridge import settlement_path
from .contracts import ArtifactHandle, GitCommitRef, Snapshot

if TYPE_CHECKING:
    from .engine import WorkflowEngine


def _is_git_ancestor(engine: WorkflowEngine, anc: str, desc: str) -> bool:
    return anc == desc or engine.git._run_git(["merge-base", "--is-ancestor", anc, desc], check=False).returncode == 0


def _infer_prior_upstream_lca(
    engine: WorkflowEngine,
    run_id: str | None,
    ticket_row: Mapping[str, Any],
    prior_sha: str,
) -> str | None:
    """Recover prior upstream commit SHA from the ticket's previous settled snapshot lineage."""
    if not run_id:
        return None
    settled_rev = int(ticket_row.get("settled_rev") or 0)
    if settled_rev <= 0:
        return None
    prev_snap = engine.store.get_snapshot(run_id, str(ticket_row["ticket_id"]), settled_rev)
    if not isinstance(prev_snap, Mapping):
        return None
    cur_lineage: dict[str, int] = {}
    for dep in ticket_row.get("input_lineage") or ():
        if isinstance(dep, (list, tuple)) and len(dep) >= 2:
            cur_lineage[str(dep[0])] = int(dep[1])
    all_heads: list[str] = []
    changed_heads: list[str] = []
    for dep in prev_snap.get("input_lineage") or ():
        if not (isinstance(dep, (list, tuple)) and len(dep) >= 2):
            continue
        dep_tid = str(dep[0])
        dep_rev = int(dep[1])
        dep_snap = engine.store.get_snapshot(run_id, dep_tid, dep_rev)
        if not isinstance(dep_snap, Mapping):
            continue
        gc = dep_snap.get("git_commit")
        if not isinstance(gc, Mapping):
            continue
        cand_sha = gc.get("head_sha")
        if not (isinstance(cand_sha, str) and len(cand_sha) == 40 and _is_git_ancestor(engine, cand_sha, prior_sha)):
            continue
        if cand_sha not in all_heads:
            all_heads.append(cand_sha)
        if cur_lineage.get(dep_tid) != dep_rev and cand_sha not in changed_heads:
            changed_heads.append(cand_sha)
    if not all_heads:
        return None
    if len(all_heads) == 1:
        return all_heads[0]
    maximal_heads = [
        h for h in all_heads if not any(h != h2 and _is_git_ancestor(engine, h, h2) for h2 in all_heads)
    ]
    if len(maximal_heads) == 1:
        return maximal_heads[0]
    if len(maximal_heads) > 1:
        merged = engine.git.merge_commits(
            None,
            maximal_heads,
            ref_name=f"refs/sdk/lca/{uuid4().hex[:12]}",
            raise_on_conflict=False,
        )
        if merged.ok and merged.merged_commit is not None:
            return merged.merged_commit.head_sha
    return changed_heads[0] if len(changed_heads) == 1 else None


def resolve_base_sha(
    engine: WorkflowEngine,
    ticket_row: Mapping[str, Any],
    resolved_args: Sequence[Any],
    resolved_kwargs: Mapping[str, Any],
    *,
    produces_git_commit: bool = False,
    run_id: str | None = None,
) -> str | None:
    explicit = resolved_kwargs.get("base_commit") or resolved_kwargs.get("base_sha")
    if isinstance(explicit, Snapshot) and explicit.git_commit is not None:
        upstream_sha: str | None = explicit.git_commit.head_sha
    elif isinstance(explicit, GitCommitRef):
        upstream_sha = explicit.head_sha
    elif isinstance(explicit, str) and len(explicit) == 40:
        upstream_sha = explicit
    else:
        commits: list[GitCommitRef] = []
        _collect_git_commits(list(resolved_args), commits)
        _collect_git_commits(dict(resolved_kwargs), commits)
        unique_heads = list(dict.fromkeys(c.head_sha for c in commits))
        if not unique_heads:
            upstream_sha = None
        elif len(unique_heads) == 1:
            upstream_sha = unique_heads[0]
        else:
            res = engine.git.merge_commits(None, unique_heads, ref_name=f"refs/sdk/merge-inputs/{uuid4().hex[:12]}", raise_on_conflict=True)
            assert res.merged_commit is not None
            upstream_sha = res.merged_commit.head_sha

    fb = ticket_row.get("rework_feedback")
    is_direct_rework = isinstance(fb, dict) and fb.get("prior_rev") == ticket_row["current_rev"] - 1
    if ticket_row["reworkable"] and ticket_row["current_rev"] > 1 and ticket_row["last_head_sha"] and (is_direct_rework or produces_git_commit):
        prior_sha = str(ticket_row["last_head_sha"])
        if upstream_sha is None or _is_git_ancestor(engine, upstream_sha, prior_sha):
            return prior_sha
        if _is_git_ancestor(engine, prior_sha, upstream_sha):
            return upstream_sha
        lca_sha = _infer_prior_upstream_lca(engine, run_id, ticket_row, prior_sha)
        mres = engine.git.merge_commits(
            lca_sha,
            [prior_sha, upstream_sha],
            ref_name=f"refs/sdk/rework-merge/{uuid4().hex[:12]}",
            raise_on_conflict=False,
        )
        if mres.ok and mres.merged_commit is not None:
            return mres.merged_commit.head_sha
        primary_sha = prior_sha if is_direct_rework else upstream_sha
        secondary_sha = upstream_sha if is_direct_rework else prior_sha
        overlay_commit = engine.git.merge_nonconflicting_overlay(
            primary_sha,
            secondary_sha,
            lca_sha=lca_sha,
            ref_name=f"refs/sdk/rework-overlay/{uuid4().hex[:12]}",
        )
        if overlay_commit is not None:
            return overlay_commit.head_sha
        return primary_sha
    return upstream_sha


def _compact_agent_payload_value(value: Any, *, max_list: int = 8, max_str: int = 512, depth: int = 0) -> Any:
    if isinstance(value, str):
        return value if len(value) <= max_str else f"{value[:max_str]}...(+{len(value) - max_str} chars)"
    if isinstance(value, list):
        if depth >= 4:
            items = [_compact_agent_payload_value(x, max_list=max_list, max_str=max_str, depth=depth + 1) for x in value[:2]]
            if len(value) > 2:
                items.append(f"...(+{len(value) - 2} more)")
            return items
        items = [_compact_agent_payload_value(x, max_list=max_list, max_str=max_str, depth=depth + 1) for x in value[:max_list]]
        if len(value) > max_list:
            items.append(f"...(+{len(value) - max_list} more)")
        return items
    if isinstance(value, dict):
        if value.get("_sdk_triad_snapshot") and isinstance(value.get("git_commit"), dict):
            gc = value["git_commit"]
            compact_snap = {
                k: _compact_agent_payload_value(v, max_list=max_list, max_str=max_str, depth=depth + 1)
                for k, v in value.items()
                if k != "git_commit"
            }
            compact_snap["git_commit"] = {
                "repo_id": gc.get("repo_id"),
                "base_sha": gc.get("base_sha"),
                "head_sha": gc.get("head_sha"),
                "changed_path_count": gc.get("changed_path_count", len(gc.get("changed_paths") or ())),
            }
            return compact_snap
        return {
            k: (
                v
                if k in ("_sdk_decision_context", "_sdk_rework_feedback")
                else _compact_agent_payload_value(v, max_list=max_list, max_str=max_str, depth=depth + 1)
            )
            for k, v in value.items()
        }
    return value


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

    input_artifacts = {k: {"handle": h.to_dict(), "dest": dest} for k, (h, dest) in to_materialize.items()}
    if len(canonical_json(payload).encode("utf-8")) >= MAX_DB_HANDLE_BYTES:
        full_handle = engine.blobs.put_json(payload, name="_sdk_full_input", source_path=".sdk/inputs/full-input.json")
        input_artifacts["_sdk_full_input"] = {"handle": full_handle.to_dict(), "dest": ".sdk/inputs/full-input.json"}
        compacted = _compact_agent_payload_value(payload, max_list=8, max_str=512)
        compacted["_sdk_full_input_artifact"] = ".sdk/inputs/full-input.json"
        if len(canonical_json(compacted).encode("utf-8")) >= MAX_DB_HANDLE_BYTES:
            compacted = _compact_agent_payload_value(payload, max_list=3, max_str=160)
            compacted["_sdk_full_input_artifact"] = ".sdk/inputs/full-input.json"
        if len(canonical_json(compacted).encode("utf-8")) >= MAX_DB_HANDLE_BYTES:
            fallback: dict[str, Any] = {
                "_sdk_full_input_artifact": ".sdk/inputs/full-input.json",
                "_sdk_compacted_keys": sorted(k for k in payload if not k.startswith("_sdk_"))[:64],
            }
            if "_sdk_rework_feedback" in payload:
                fallback["_sdk_rework_feedback"] = payload["_sdk_rework_feedback"]
            if "_sdk_decision_context" in payload:
                fallback["_sdk_decision_context"] = payload["_sdk_decision_context"]
            compacted = fallback
        payload = compacted

    decls_json = {
        k: {"path": d.path, "required": d.required, "media_type": d.media_type, "kind": d.kind, "include_in_git": d.include_in_git}
        for k, d in callable_obj.declared_artifacts.items()
    }
    active_mounts = tuple(callable_obj.cache_mounts)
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
        "input_artifacts": input_artifacts,
        "cache_mounts": [
            {
                "source_dir": str(m.source_dir),
                "target_rel": m.target_rel,
                "read_only": m.read_only,
                "strategy": m.strategy,
            }
            for m in active_mounts
        ],
        "session_mode": callable_obj.session_mode,
        "resume_session_id": ticket_row.get("last_session_id"),
    }
    return payload, ephem_cfg


def _find_completed_ticket_invocation(
    engine: WorkflowEngine,
    *,
    run_id: str,
    ticket_id: str,
    role: str,
    reopen_epoch: int,
    rev: int,
    callable_obj: Role | StepHandle,
) -> Invocation | None:
    if engine.agent_app is None:
        return None
    req_prefix = f"wf:{run_id}:{ticket_id}:e{reopen_epoch}:v{rev}:a"
    with engine.agent_app.db.connect() as conn:
        rows = conn.execute(
            sa.select(sdk_invocations.c.invocation_id, sdk_invocations.c.request_id)
            .where(
                sdk_invocations.c.run_id == run_id,
                sdk_invocations.c.agent == role,
                sdk_invocations.c.request_id.startswith(req_prefix, autoescape=True),
                sdk_invocations.c.state.in_(("succeeded", "resolved_succeeded")),
            )
            .order_by(sdk_invocations.c.created_at.desc())
        ).mappings().all()
    needs_settlement = bool(getattr(callable_obj, "produces_git_commit", False)) or any(
        d.required for d in callable_obj.declared_artifacts.values()
    )
    for row in rows:
        inv_id = str(row["invocation_id"])
        if not needs_settlement or settlement_path(engine.sdk_dir, inv_id).is_file():
            return Invocation(
                app=engine.agent_app,
                invocation_id=inv_id,
                request_id=str(row["request_id"]),
                run_id=run_id,
            )
    return None
