"""Bare-repository commit merge and non-conflicting overlay operations for GitStore."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
import re
from typing import TYPE_CHECKING
from uuid import uuid4

from ..workflows.contracts import GitCommitRef, GitMergeConflictError

if TYPE_CHECKING:
    from .git_store import GitStore

_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def _split_nul_paths(raw: bytes | str) -> list[str]:
    if isinstance(raw, str):
        return [p for p in raw.split("\0") if p]
    return [p.decode("utf-8", errors="replace") for p in raw.split(b"\0") if p]


@dataclass(frozen=True, slots=True)
class MergeResult:
    """Outcome of a zero-workdir three-way / multi-way commit merge in the bare store."""

    merged_commit: GitCommitRef | None
    conflicts: tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        return self.merged_commit is not None and not self.conflicts


def merge_commits(
    store: GitStore,
    base_sha: str | None,
    head_shas: Sequence[str],
    *,
    ref_name: str | None = None,
    message: str | None = None,
    raise_on_conflict: bool = True,
) -> MergeResult:
    """Three-way / sequential multi-way merge directly in the bare Git object store."""
    if base_sha is not None:
        store.validate_sha(base_sha, "base_sha")
    unique_heads: list[str] = []
    seen: set[str] = set()
    for sha in head_shas:
        store.validate_sha(sha, "head_sha")
        if (base_sha is None or sha != base_sha) and sha not in seen:
            seen.add(sha)
            unique_heads.append(sha)

    if not unique_heads:
        resolved_empty = base_sha if base_sha is not None else store.ensure_empty_root_commit()
        return MergeResult(
            merged_commit=GitCommitRef(
                repo_id=store.repo_id,
                base_sha=resolved_empty,
                head_sha=resolved_empty,
                ref_name=ref_name,
                changed_paths=(),
                _git_store=store,
            )
        )
    if len(unique_heads) == 1:
        only = unique_heads[0]
        resolved_single_base = base_sha
        if resolved_single_base is None:
            p_proc = store._run_git(["rev-parse", f"{only}^"], check=False)
            resolved_single_base = p_proc.stdout.strip() if p_proc.returncode == 0 else store.ensure_empty_root_commit()
        if ref_name is not None:
            store._run_git(["update-ref", ref_name, only])
        return MergeResult(
            merged_commit=GitCommitRef(
                repo_id=store.repo_id,
                base_sha=resolved_single_base,
                head_sha=only,
                ref_name=ref_name,
                changed_paths=store.changed_paths(resolved_single_base, only),
                _git_store=store,
            )
        )

    current = unique_heads[0]
    resolved_base = base_sha
    for next_sha in unique_heads[1:]:
        if base_sha is not None:
            cmd = ["merge-tree", "--write-tree", "--name-only", f"--merge-base={base_sha}", current, next_sha]
        else:
            mb_proc = store._run_git(["merge-base", current, next_sha], check=False)
            if mb_proc.returncode == 0 and mb_proc.stdout.strip():
                lca = mb_proc.stdout.strip()
                if resolved_base is None:
                    resolved_base = lca
                cmd = ["merge-tree", "--write-tree", "--name-only", current, next_sha]
            else:
                cmd = ["merge-tree", "--write-tree", "--name-only", "--allow-unrelated-histories", current, next_sha]
        proc = store._run_git(cmd, check=False)
        raw_lines = [line.strip() for line in proc.stdout.splitlines()]
        non_empty = [line for line in raw_lines if line]
        if proc.returncode != 0:
            conflict_paths: list[str] = []
            for line in raw_lines[1:]:
                if not line:
                    break
                if not _SHA_RE.fullmatch(line) and line not in conflict_paths:
                    conflict_paths.append(line)
            conflicts = tuple(conflict_paths) if conflict_paths else (
                tuple(
                    line
                    for line in non_empty[1:]
                    if not line.startswith("CONFLICT") and not line.startswith("Auto-merging") and not _SHA_RE.fullmatch(line)
                )
                or ("merge conflict",)
            )
            if raise_on_conflict:
                base_tag = base_sha[:12] if base_sha else "auto"
                raise GitMergeConflictError(
                    f"git merge conflict merging {next_sha[:12]} onto {current[:12]} (base={base_tag}): {conflicts!r}",
                    conflicts=conflicts,
                )
            return MergeResult(merged_commit=None, conflicts=conflicts)
        tree_sha = non_empty[0]
        merge_msg = message or f"sdk: three-way merge {current[:12]} + {next_sha[:12]}"
        current = store._run_git(["commit-tree", tree_sha, "-p", current, "-p", next_sha, "-m", merge_msg]).stdout.strip()

    final_base = resolved_base if resolved_base is not None else store.ensure_empty_root_commit()
    if ref_name is not None:
        with store._ref_lock:
            store._run_git(["update-ref", ref_name, current])
    return MergeResult(
        merged_commit=GitCommitRef(
            repo_id=store.repo_id,
            base_sha=final_base,
            head_sha=current,
            ref_name=ref_name,
            changed_paths=store.changed_paths(final_base, current),
            _git_store=store,
        )
    )


def merge_nonconflicting_overlay(
    store: GitStore,
    primary_sha: str,
    secondary_sha: str,
    *,
    lca_sha: str | None = None,
    ref_name: str | None = None,
    message: str | None = None,
) -> GitCommitRef | None:
    """Overlay non-conflicting secondary changes onto primary_sha, keeping primary on conflicts."""
    resolved_primary = store.validate_sha(primary_sha, "primary_sha")
    resolved_secondary = store.validate_sha(secondary_sha, "secondary_sha")
    if resolved_primary == resolved_secondary:
        return None
    resolved_lca: str | None
    if lca_sha is not None:
        resolved_lca = store.validate_sha(lca_sha, "lca_sha")
    else:
        mb_proc = store._run_git(["merge-base", resolved_primary, resolved_secondary], check=False)
        resolved_lca = mb_proc.stdout.strip() if mb_proc.returncode == 0 and mb_proc.stdout.strip() else None
    if resolved_lca is None:
        resolved_lca = store.ensure_empty_root_commit()
    if resolved_secondary == resolved_lca:
        return None

    primary_changed = set(store.changed_paths(resolved_lca, resolved_primary))
    status_proc = store._run_git(
        ["diff-tree", "--no-commit-id", "--no-renames", "--name-status", "-r", "-z", resolved_lca, resolved_secondary],
        text=False,
    )
    tokens = [tok.decode("utf-8", errors="replace") for tok in status_proc.stdout.split(b"\0") if tok]
    primary_tree_proc = store._run_git(["ls-tree", "-r", "--name-only", "-z", resolved_primary], text=False)
    primary_tree_paths = set(_split_nul_paths(primary_tree_proc.stdout))

    def _ancestors(path: str) -> list[str]:
        parts = path.split("/")
        return ["/".join(parts[:idx_part]) for idx_part in range(1, len(parts))]

    primary_changed_ancestors = {anc for pc in primary_changed for anc in _ancestors(pc)}

    def _collides_with_primary_changed(rel_path: str) -> bool:
        if rel_path in primary_changed or rel_path in primary_changed_ancestors:
            return True
        return any(anc in primary_changed for anc in _ancestors(rel_path))

    delete_paths: list[str] = []
    raw_update_paths: list[str] = []
    for idx_tok in range(0, len(tokens) - 1, 2):
        status = tokens[idx_tok]
        rel_path = tokens[idx_tok + 1]
        if _collides_with_primary_changed(rel_path):
            continue
        if status.startswith("D"):
            if rel_path in primary_tree_paths:
                delete_paths.append(rel_path)
        else:
            raw_update_paths.append(rel_path)

    effective_primary_paths = primary_tree_paths - set(delete_paths)
    effective_ancestors = {anc for ep in effective_primary_paths for anc in _ancestors(ep)}
    update_paths = {
        rel_path
        for rel_path in raw_update_paths
        if rel_path not in effective_ancestors
        and not any(anc in effective_primary_paths for anc in _ancestors(rel_path))
    }
    if not delete_paths and not update_paths:
        return None

    idx = store._index_dir / f"overlay-{uuid4().hex}"
    try:
        store._run_git(["read-tree", resolved_primary], index_file=idx)
        for start in range(0, len(delete_paths), 200):
            chunk = delete_paths[start : start + 200]
            store._run_git(
                ["--literal-pathspecs", "rm", "--cached", "--ignore-unmatch", "--force", "--", *chunk],
                index_file=idx,
                check=False,
            )
        if update_paths:
            sec_tree_proc = store._run_git(["ls-tree", "-r", "-z", resolved_secondary], text=False)
            filtered_records = [
                rec
                for rec in sec_tree_proc.stdout.split(b"\0")
                if rec and b"\t" in rec and rec.split(b"\t", 1)[1].decode("utf-8", errors="replace") in update_paths
            ]
            if filtered_records:
                store._run_git(
                    ["update-index", "-z", "--index-info"],
                    index_file=idx,
                    input_bytes=b"\0".join(filtered_records) + b"\0",
                    text=False,
                )
        tree_sha = store._run_git(["write-tree"], index_file=idx).stdout.strip()
    finally:
        idx.unlink(missing_ok=True)

    primary_tree_sha = store._run_git(["rev-parse", f"{resolved_primary}^{{tree}}"]).stdout.strip()
    if tree_sha == primary_tree_sha:
        return None

    head_sha = store._run_git(
        [
            "commit-tree",
            tree_sha,
            "-p",
            resolved_primary,
            "-p",
            resolved_secondary,
            "-m",
            message or f"sdk: overlay non-conflicting changes {resolved_secondary[:8]} onto {resolved_primary[:8]}",
        ]
    ).stdout.strip()
    if ref_name is not None:
        with store._ref_lock:
            store._run_git(["update-ref", ref_name, head_sha])
    final_base = store.ensure_empty_root_commit()
    return GitCommitRef(
        repo_id=store.repo_id,
        base_sha=final_base,
        head_sha=head_sha,
        ref_name=ref_name,
        changed_paths=store.changed_paths(final_base, head_sha),
        _git_store=store,
    )
