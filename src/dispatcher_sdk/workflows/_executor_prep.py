"""Lineage hydration, Git base SHA resolution, and bounded payload assembly for WorkflowEngine."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
import re
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import sqlalchemy as sa

from ..core.db import sdk_sessions, wf_snapshots
from ..agents._runtime_support import Invocation
from ..core.db import sdk_invocations
from ..core.errors import MAX_DB_HANDLE_BYTES, RecoveryRequiredError, canonical_json, digest
from ..workspace._blob_catalog import publication
from ._runtime_bridge import settlement_path
from ._dsl import (
    Role,
    StepHandle,
    Ticket,
    WorkflowContext,
    _collect_git_commits,
    _materialize_runtime_inputs,
)
from .contracts import ArtifactHandle, GitCommitRef, GitMergeConflictError, Snapshot, WorkflowError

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
        if "__sdk_snapshot__" in value and set(value) == {"__sdk_snapshot__", "rev"}:
            tid = str(value["__sdk_snapshot__"])
            if tid not in snaps_by_tid:
                raise WorkflowError(f"upstream ticket {tid!r} snapshot is missing for subworkflow")
            return snaps_by_tid[tid]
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


def _resolve_own_and_upstream_base_sha(
    engine: WorkflowEngine,
    ticket_row: Mapping[str, Any],
    resolved_args: Sequence[Any],
    resolved_kwargs: Mapping[str, Any],
    *,
    produces_git_commit: bool = False,
    run_id: str | None = None,
    conflict_policy: str,
    merge_conflicts: list[str],
) -> str | None:
    explicit = resolved_kwargs.get("base_commit") or resolved_kwargs.get("base_sha")
    if explicit is None and str(ticket_row.get("kind") or "") == "decision":
        explicit = resolved_kwargs.get("candidate") or resolved_kwargs.get("cleaned")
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
        if conflict_policy == "fail":
            raise GitMergeConflictError("rework merge conflict", conflicts=mres.conflicts)
        merge_conflicts.extend(mres.conflicts)
        prefer_self = conflict_policy == "prefer_self" or (conflict_policy == "auto_by_cause" and is_direct_rework)
        primary_sha, secondary_sha = (prior_sha, upstream_sha) if prefer_self else (upstream_sha, prior_sha)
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


def resolve_base_sha(
    engine: WorkflowEngine,
    ticket_row: Mapping[str, Any],
    resolved_args: Sequence[Any],
    resolved_kwargs: Mapping[str, Any],
    *,
    produces_git_commit: bool = False,
    run_id: str | None = None,
    callable_obj: Role | StepHandle,
    merge_conflicts: list[str],
) -> str | None:
    conflict_policy = getattr(callable_obj, "rework_conflict_policy", "auto_by_cause")
    cur_base = _resolve_own_and_upstream_base_sha(
        engine,
        ticket_row,
        resolved_args,
        resolved_kwargs,
        produces_git_commit=produces_git_commit, run_id=run_id,
        conflict_policy=conflict_policy, merge_conflicts=merge_conflicts,
    )
    if (
        cur_base is not None
        and run_id
        and getattr(callable_obj, "sync_settled_peers_on_rework", False) is True
        and int(ticket_row.get("current_rev") or 0) > 1
    ):
        cur_tid = str(ticket_row.get("ticket_id") or "")
        cur_scope = str(ticket_row.get("scope_path") or "")
        raw_siblings: list[str] = []
        for row in engine.store.list_tickets(run_id):
            if (
                str(row.get("scope_path") or "") != cur_scope
                or str(row.get("ticket_id") or "") == cur_tid
                or row.get("role") != callable_obj.name
                or int(row.get("settled_rev") or 0) <= 0
            ):
                continue
            sib_sha = row.get("last_head_sha")
            if (
                isinstance(sib_sha, str)
                and len(sib_sha) == 40
                and sib_sha not in raw_siblings
                and not _is_git_ancestor(engine, sib_sha, cur_base)
            ):
                raw_siblings.append(sib_sha)
        sibling_heads = [
            h for h in raw_siblings if not any(h != h2 and _is_git_ancestor(engine, h, h2) for h2 in raw_siblings)
        ]
        if sibling_heads:
            mres = engine.git.merge_commits(
                None,
                [cur_base, *sibling_heads],
                ref_name=f"refs/sdk/peer-sync/{uuid4().hex[:12]}",
                raise_on_conflict=False,
            )
            if mres.ok and mres.merged_commit is not None:
                return mres.merged_commit.head_sha
            acc_sha = cur_base
            for sib_sha in sibling_heads:
                if _is_git_ancestor(engine, sib_sha, acc_sha):
                    continue
                single_res = engine.git.merge_commits(
                    None,
                    [acc_sha, sib_sha],
                    ref_name=f"refs/sdk/peer-sync/{uuid4().hex[:12]}",
                    raise_on_conflict=False,
                )
                if single_res.ok and single_res.merged_commit is not None:
                    acc_sha = single_res.merged_commit.head_sha
                    continue
                if conflict_policy == "fail":
                    raise GitMergeConflictError("settled peer merge conflict", conflicts=single_res.conflicts)
                merge_conflicts.extend(single_res.conflicts)
                primary, secondary = (sib_sha, acc_sha) if conflict_policy == "prefer_upstream" else (acc_sha, sib_sha)
                ov = engine.git.merge_nonconflicting_overlay(
                    primary,
                    secondary,
                    ref_name=f"refs/sdk/peer-overlay/{uuid4().hex[:12]}",
                )
                acc_sha = ov.head_sha if ov is not None else primary
            return acc_sha
    return cur_base


_ROLLOVER_RE = re.compile(r":ro(\d+)$")


def resolve_keyed_session_rollover(
    engine: WorkflowEngine,
    *,
    run_id: str,
    ticket_row: Mapping[str, Any],
    callable_obj: Any = None,
    max_rounds_per_session: int | None = 6,
    max_session_bytes: int | None = 650_000,
    max_session_messages: int | None = 240,
) -> tuple[str, str | None, str | None, dict[str, Any] | None]:
    """Enforce bounded keyed session continuity across milestones/reworks, rolling over on token/message watermarks."""
    agent_cfg = getattr(callable_obj, "agent_config", None)
    app_cfg = getattr(engine.agent_app, "_agents", {}) if engine.agent_app is not None else {}
    spec = app_cfg.get(ticket_row.get("role"), {}) if isinstance(app_cfg, Mapping) else {}
    session = dict(spec.get("session") or {})
    if isinstance(agent_cfg, Mapping):
        session.update(agent_cfg.get("session") or {})
    raw_shared_key = session.get("key")
    max_rounds_per_session = session.get("max_rounds", max_rounds_per_session)
    max_session_bytes = session.get("max_bytes", max_session_bytes)
    max_session_messages = session.get("max_messages", max_session_messages)
    shared_key = str(raw_shared_key).strip() if isinstance(raw_shared_key, str) and str(raw_shared_key).strip() else None
    ticket_id = str(ticket_row["ticket_id"])
    base_key = f"{run_id}:shared:{shared_key}" if shared_key else f"{run_id}:{ticket_id}"
    direct_base = f"sdk-sess:{digest([run_id, f'shared:{shared_key}'])[:16]}" if shared_key else None
    last_sess = ticket_row.get("last_session_id")
    last_inv = ticket_row.get("last_invocation_id")
    if (not isinstance(last_sess, str) or not last_sess) and shared_key:
        with engine.store.transaction(read_only=True) as conn:
            prior_rows = conn.execute(
                sa.select(wf_snapshots.c.session_id, wf_snapshots.c.invocation_id)
                .where(
                    wf_snapshots.c.run_id == run_id,
                    wf_snapshots.c.session_id.is_not(None),
                )
                .order_by(wf_snapshots.c.created_at.desc())
            ).all()
            for cand_sess, cand_inv in prior_rows:
                if not isinstance(cand_sess, str) or not cand_sess:
                    continue
                if (
                    cand_sess == base_key
                    or cand_sess.startswith(f"{base_key}:ro")
                    or cand_sess.endswith(f":keyed:{base_key}")
                    or f":keyed:{base_key}:ro" in cand_sess
                    or (direct_base is not None and (cand_sess == direct_base or cand_sess.startswith(f"{direct_base}:ro")))
                ):
                    last_sess = cand_sess
                    last_inv = cand_inv
                    break
    if not isinstance(last_sess, str) or not last_sess:
        return base_key, None, None, None

    m = _ROLLOVER_RE.search(last_sess)
    cur_ro = int(m.group(1)) if m is not None else 0

    with engine.store.transaction(read_only=True) as conn:
        snap_where = [
            wf_snapshots.c.run_id == run_id,
            wf_snapshots.c.session_id == last_sess,
        ]
        if not shared_key:
            snap_where.append(wf_snapshots.c.ticket_id == ticket_id)
        settled_on_sess = int(
            conn.execute(
                sa.select(sa.func.count())
                .select_from(wf_snapshots)
                .where(*snap_where)
            ).scalar()
            or 0
        )

    sess_db = engine.agent_app.db if engine.agent_app is not None else engine.db
    msg_count = 0
    msg_bytes = 0
    with sess_db.connect() as sconn:
        row = sconn.execute(
            sa.select(sdk_sessions.c.messages_json).where(sdk_sessions.c.session_key == last_sess)
        ).first()
        if row is not None and row[0] is not None:
            raw_msgs = row[0]
            if isinstance(raw_msgs, list):
                msg_count = len(raw_msgs)
                msg_bytes = len(json.dumps(raw_msgs, ensure_ascii=False).encode("utf-8"))
            elif isinstance(raw_msgs, str):
                msg_bytes = len(raw_msgs.encode("utf-8"))
                try:
                    parsed = json.loads(raw_msgs)
                    if isinstance(parsed, list):
                        msg_count = len(parsed)
                except ValueError:
                    msg_count = 0

    if (
        (max_rounds_per_session is not None and settled_on_sess >= max_rounds_per_session)
        or (max_session_bytes is not None and msg_bytes > max_session_bytes)
        or (max_session_messages is not None and msg_count > max_session_messages)
    ):
        next_ro = cur_ro + 1
        next_key = f"{base_key}:ro{next_ro}"
        rollover_info = {
            "previous_session_id": last_sess,
            "rollover_index": next_ro,
            "settled_on_session": settled_on_sess,
            "messages_bytes": msg_bytes,
            "message_count": msg_count,
        }
        return next_key, None, None, rollover_info

    cur_key = f"{base_key}:ro{cur_ro}" if cur_ro > 0 else base_key
    resume_inv: str | None = None
    if engine.agent_app is not None and last_inv:
        prior = engine.agent_app.get_invocation(str(last_inv))
        if prior is not None and prior.get("session_id") == last_sess:
            resume_inv = str(last_inv)
    return cur_key, resume_inv, last_sess, None


def _compact_agent_payload_value(value: Any, *, max_list: int = 8, max_str: int = 512, depth: int = 0) -> Any:
    if isinstance(value, str):
        return value if len(value) <= max_str else f"{value[:max_str]}...(+{len(value) - max_str} chars)"
    if isinstance(value, list):
        cap = 2 if depth >= 4 else max_list
        items = [_compact_agent_payload_value(x, max_list=max_list, max_str=max_str, depth=depth + 1) for x in value[:cap]]
        if len(value) > cap:
            items.append(f"...(+{len(value) - cap} more)")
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
                if k in ("_sdk_decision_context", "_sdk_rework_feedback", "_sdk_rework_merge_conflicts")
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
    merge_conflicts: Sequence[str] = (),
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

    if merge_conflicts:
        payload["_sdk_rework_merge_conflicts"] = list(dict.fromkeys(merge_conflicts))
    if ticket_row.get("rework_feedback") is not None:
        payload["_sdk_rework_feedback"] = ticket_row["rework_feedback"]
    if decision_ctx is not None:
        payload["_sdk_decision_context"] = decision_ctx
    settled_rev = int(ticket_row.get("settled_rev") or 0)
    if settled_rev > 0 and int(ticket_row.get("current_rev") or 0) > 1:
        prev_snap = engine.store.get_snapshot(run_id, str(ticket_row["ticket_id"]), settled_rev)
        prev_arts = prev_snap.get("artifacts") if isinstance(prev_snap, Mapping) else None
        if isinstance(prev_arts, Mapping):
            for name, decl in callable_obj.declared_artifacts.items():
                if not decl.handoff_on_rework:
                    continue
                raw_h = prev_arts.get(name)
                if isinstance(raw_h, Mapping):
                    try:
                        txt = ArtifactHandle.from_dict(raw_h, blob_store=engine.blobs).read_text()
                        if txt.strip():
                            payload["_sdk_prior_handoff_report"] = txt[:decl.handoff_max_chars]
                            break
                    except Exception:
                        pass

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
            if merge_conflicts:
                fallback["_sdk_rework_merge_conflicts"] = payload["_sdk_rework_merge_conflicts"]
            compacted = fallback
        payload = compacted

    decls_json = {
        k: {"path": d.path, "required": d.required, "media_type": d.media_type, "kind": d.kind, "include_in_git": d.include_in_git}
        for k, d in callable_obj.declared_artifacts.items()
    }
    active_mounts = tuple(callable_obj.cache_mounts)
    ephem_cfg = {
        "blob_dir": str(engine.blobs.root),
        "blob_publication": publication.get(),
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
    if rows:
        raise RecoveryRequiredError(
            "completed invocation is missing its artifact settlement",
            intent_key=str(rows[0]["invocation_id"]),
        )
    return None
