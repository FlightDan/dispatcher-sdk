"""Run-shared bare Git store (`.sdk/git/repo.git`) and ephemeral workspace lifecycle with build-cache mounts."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import subprocess
import threading
from typing import Any, Mapping, Sequence
from uuid import uuid4

from ..workflows.contracts import (
    ArtifactDecl,
    ArtifactHandle,
    ContractError,
    DirtyWorkspaceError,
    GitCommitRef,
    GitMergeConflictError,
    UndeclaredArtifactError,
)
from ._paths import (
    BuildCacheMount,
    _assert_no_symlinks,
    _force_rmtree,
    _matches_any_glob,
    mount_build_caches,
    normalize_relative_path,
    resolve_confined_file,
)
from .blobs import BlobStore

_DETERMINISTIC_GIT_ENV = {
    "GIT_AUTHOR_NAME": "dispatcher-sdk",
    "GIT_AUTHOR_EMAIL": "sdk@dispatcher.local",
    "GIT_COMMITTER_NAME": "dispatcher-sdk",
    "GIT_COMMITTER_EMAIL": "sdk@dispatcher.local",
    "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z",
    "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z",
    "GIT_TERMINAL_PROMPT": "0",
}

_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def _safe_ref_component(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("._-")
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]
    prefix = cleaned[:48] if cleaned else "ticket"
    return f"{prefix}-{digest}"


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


class GitStore:
    """Run-shared bare Git object store and SDK-managed ephemeral workspace lifecycle."""

    def __init__(self, repo_path: str | Path) -> None:
        self.repo_path = Path(repo_path).resolve()
        self._index_dir = self.repo_path.parent / "_tmp_indexes"
        self._ref_lock = threading.RLock()
        self.init_bare()

    def init_bare(self) -> None:
        with self._ref_lock:
            if not (self.repo_path / "HEAD").is_file():
                self.repo_path.mkdir(parents=True, exist_ok=True, mode=0o700)
                self._run_git(["init", "--bare", str(self.repo_path)], use_git_dir=False)
            self._index_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            id_file = self.repo_path / "sdk-repo-id"
            if not id_file.is_file():
                id_file.write_text(uuid4().hex + "\n", encoding="ascii")
            self._repo_id = id_file.read_text(encoding="ascii").strip()

    @property
    def repo_id(self) -> str:
        return self._repo_id

    def _run_git(
        self,
        args: Sequence[str],
        *,
        use_git_dir: bool = True,
        work_tree: Path | None = None,
        index_file: Path | None = None,
        input_bytes: bytes | None = None,
        check: bool = True,
        text: bool = True,
    ) -> subprocess.CompletedProcess[Any]:
        env = os.environ.copy()
        env.update(_DETERMINISTIC_GIT_ENV)
        if use_git_dir:
            env["GIT_DIR"] = str(self.repo_path)
        else:
            env.pop("GIT_DIR", None)
        if work_tree is not None:
            env["GIT_WORK_TREE"] = str(work_tree)
        else:
            env.pop("GIT_WORK_TREE", None)
        if index_file is not None:
            env["GIT_INDEX_FILE"] = str(index_file)
        else:
            env.pop("GIT_INDEX_FILE", None)

        proc = subprocess.run(
            ["git", "-c", "core.quotePath=false", "-c", "diff.renames=false", *args],
            env=env,
            input=input_bytes if not text else (input_bytes.decode("utf-8") if input_bytes is not None else None),
            capture_output=True,
            text=text,
            check=False,
        )
        if check and proc.returncode != 0:
            stderr = proc.stderr if isinstance(proc.stderr, str) else proc.stderr.decode("utf-8", errors="replace")
            stdout = proc.stdout if isinstance(proc.stdout, str) else proc.stdout.decode("utf-8", errors="replace")
            raise ContractError(f"git {' '.join(args)} failed (rc={proc.returncode}): {stderr.strip() or stdout.strip()}")
        return proc

    @staticmethod
    def validate_sha(sha: str, label: str = "sha") -> str:
        if not isinstance(sha, str) or not _SHA_RE.fullmatch(sha):
            raise ContractError(f"{label} must be a 40-char hex git SHA, got {sha!r}")
        return sha

    def ensure_empty_root_commit(self) -> str:
        with self._ref_lock:
            ref_check = self._run_git(["rev-parse", "--verify", "--quiet", "refs/sdk/root"], check=False)
            if ref_check.returncode == 0:
                return ref_check.stdout.strip()
            mktree = self._run_git(["mktree"], input_bytes=b"", text=False)
            empty_tree = mktree.stdout.decode("ascii").strip()
            root_sha = self._run_git(["commit-tree", empty_tree, "-m", "sdk: initial empty root"]).stdout.strip()
            self._run_git(["update-ref", "refs/sdk/root", root_sha])
            return root_sha

    def import_directory(
        self,
        src_dir: str | Path,
        *,
        message: str = "sdk: initial source import",
        ref_name: str = "refs/sdk/base",
        parent_sha: str | None = None,
    ) -> GitCommitRef:
        source = Path(src_dir).resolve()
        if not source.is_dir():
            raise ContractError(f"import_directory source does not exist: {src_dir}")
        _assert_no_symlinks(source)
        idx = self._index_dir / f"import-{uuid4().hex}"
        try:
            self._run_git(["add", "-A"], work_tree=source, index_file=idx)
            self._run_git(["rm", "-rf", "--cached", "--ignore-unmatch", ".git"], work_tree=source, index_file=idx, check=False)
            tree_sha = self._run_git(["write-tree"], index_file=idx).stdout.strip()
            cmd = ["commit-tree", tree_sha]
            if parent_sha is not None:
                self.validate_sha(parent_sha, "parent_sha")
                cmd.extend(["-p", parent_sha])
            cmd.extend(["-m", message])
            head_sha = self._run_git(cmd).stdout.strip()
            with self._ref_lock:
                self._run_git(["update-ref", ref_name, head_sha])
            base_sha = parent_sha or head_sha
            changed = self.changed_paths(parent_sha, head_sha) if parent_sha else tuple(self.list_files(head_sha))
            return GitCommitRef(
                repo_id=self.repo_id,
                base_sha=base_sha,
                head_sha=head_sha,
                ref_name=ref_name,
                changed_paths=changed,
                _git_store=self,
            )
        finally:
            idx.unlink(missing_ok=True)

    def import_repo(
        self,
        src_repo: str | Path,
        *,
        ref: str = "HEAD",
        dest_ref: str = "refs/sdk/base",
    ) -> GitCommitRef:
        src = Path(src_repo).resolve()
        if not src.exists():
            raise ContractError(f"source git repo does not exist: {src_repo}")
        self._run_git(["fetch", "--no-tags", str(src), f"{ref}:{dest_ref}"])
        head_sha = self._run_git(["rev-parse", dest_ref]).stdout.strip()
        return GitCommitRef(
            repo_id=self.repo_id,
            base_sha=head_sha,
            head_sha=head_sha,
            ref_name=dest_ref,
            changed_paths=(),
            _git_store=self,
        )

    def _tree_has_entries(self, commit_sha: str) -> bool:
        return bool(self._run_git(["ls-tree", "-r", "--name-only", commit_sha]).stdout.strip())

    def checkout_workspace(
        self,
        ws_dir: str | Path,
        base_sha: str | None,
        *,
        artifacts_to_materialize: Mapping[str, tuple[ArtifactHandle, str]] | None = None,
        blob_store: BlobStore | None = None,
        cache_mounts: Sequence[BuildCacheMount] = (),
        preserve_workspace_id: bool = False,
    ) -> tuple[str | None, dict[str, str]]:
        """Wipe and check out ``base_sha`` into an isolated ephemeral workspace directory."""
        workspace = Path(ws_dir)
        self.wipe_workspace(workspace, keep_empty_dir=True, preserve_workspace_id=preserve_workspace_id)
        workspace.mkdir(parents=True, exist_ok=True, mode=0o700)

        resolved_base = self.ensure_empty_root_commit() if base_sha is None else self.validate_sha(base_sha, "base_sha")
        if self._tree_has_entries(resolved_base):
            idx = self._index_dir / f"checkout-{uuid4().hex}"
            try:
                self._run_git(["read-tree", resolved_base], index_file=idx)
                self._run_git(["checkout-index", "-a", "-f"], work_tree=workspace, index_file=idx)
            finally:
                idx.unlink(missing_ok=True)

        input_hashes: dict[str, str] = {}
        if artifacts_to_materialize:
            if blob_store is None:
                raise ContractError("BlobStore is required to materialize input artifacts")
            for _name, (handle, dest_rel) in artifacts_to_materialize.items():
                norm_rel = normalize_relative_path(dest_rel)
                target = resolve_confined_file(workspace, norm_rel)
                blob_store.materialize(handle, target, workspace_root=workspace, read_only=True)
                input_hashes[norm_rel] = handle.sha256

        if cache_mounts:
            mount_build_caches(workspace, cache_mounts)

        return resolved_base, input_hashes

    def wipe_workspace(
        self,
        ws_dir: str | Path,
        *,
        index_path: Path | None = None,
        keep_empty_dir: bool = False,
        preserve_workspace_id: bool = False,
        cache_mount_rels: Sequence[str] = (),
    ) -> None:
        workspace = Path(ws_dir)
        if index_path is not None:
            index_path.unlink(missing_ok=True)
        for rel in cache_mount_rels:
            mount_pt = workspace / normalize_relative_path(rel)
            if mount_pt.is_symlink():
                mount_pt.unlink(missing_ok=True)
        if keep_empty_dir:
            if workspace.exists() or workspace.is_symlink():
                if workspace.is_symlink() or workspace.is_file():
                    _force_rmtree(workspace)
                    workspace.mkdir(parents=True, exist_ok=True, mode=0o700)
                else:
                    for child in list(workspace.iterdir()):
                        if (
                            preserve_workspace_id
                            and child.name in (".sdk-workspace-id", ".AgentAppinfo")
                            and not child.is_symlink()
                            and child.is_file()
                        ):
                            continue
                        _force_rmtree(child, unmount_rels=cache_mount_rels)
            else:
                workspace.mkdir(parents=True, exist_ok=True, mode=0o700)
        else:
            _force_rmtree(workspace, unmount_rels=cache_mount_rels)

    def harvest_and_commit(
        self,
        ws_dir: str | Path,
        base_sha: str | None,
        *,
        ticket_id: str,
        rev: int,
        run_id: str | None = None,
        declared_artifacts: Mapping[str, ArtifactDecl] | None,
        blob_store: BlobStore,
        produces_git_commit: bool = True,
        writable_paths: Sequence[str] | None = None,
        forbidden_paths: Sequence[str] | None = None,
        ignored_paths: Sequence[str] | None = None,
        input_artifact_hashes: Mapping[str, str] | None = None,
        cache_mount_rels: Sequence[str] = (),
        message: str | None = None,
        keep_empty_ws_dir: bool = False,
        preserve_workspace_id: bool = False,
    ) -> tuple[dict[str, ArtifactHandle], GitCommitRef | None]:
        """Harvest whitelist artifacts, validate dirty-file gate, commit code changes, and wipe workspace."""
        workspace = Path(ws_dir)
        idx = self._index_dir / f"settle-{uuid4().hex}"
        resolved_base = self.validate_sha(base_sha, "base_sha") if base_sha is not None else self.ensure_empty_root_commit()
        decls = declared_artifacts or {}
        cache_globs = [f"{normalize_relative_path(r).rstrip('/')}/**" for r in cache_mount_rels] + [
            normalize_relative_path(r) for r in cache_mount_rels
        ]
        ignored = [".sdk-workspace-id", ".AgentAppinfo", *cache_globs, *(ignored_paths or ())]
        forbidden = list(forbidden_paths or ())
        input_hashes = dict(input_artifact_hashes or {})

        try:
            if workspace.exists():
                _assert_no_symlinks(workspace, allowed_mount_rels=cache_mount_rels)

            harvested: dict[str, ArtifactHandle] = {}
            declared_non_git_paths: set[str] = set()
            declared_git_paths: list[str] = []
            declared_all_paths: set[str] = set()
            for name, decl in decls.items():
                norm_rel = normalize_relative_path(decl.path)
                declared_all_paths.add(norm_rel)
                if not decl.include_in_git:
                    declared_non_git_paths.add(norm_rel)
                target = resolve_confined_file(workspace, norm_rel)
                if target.exists():
                    if decl.include_in_git:
                        declared_git_paths.append(norm_rel)
                    harvested[name] = blob_store.put_file(
                        target,
                        name=name,
                        media_type=decl.media_type,
                        source_path=norm_rel,
                        kind=decl.kind,
                    )
                elif decl.required:
                    raise UndeclaredArtifactError(f"required declared artifact {name!r} missing at {norm_rel!r}")

            self._run_git(["read-tree", resolved_base], index_file=idx)
            ignored_untracked: list[str] = []
            if workspace.exists():
                self._run_git(["add", "-A"], work_tree=workspace, index_file=idx)
                for norm_rel in declared_git_paths:
                    self._run_git(["--literal-pathspecs", "add", "-f", "--", norm_rel], work_tree=workspace, index_file=idx)
                ign_proc = self._run_git(
                    ["ls-files", "--others", "--ignored", "--exclude-standard", "-z"],
                    work_tree=workspace,
                    index_file=idx,
                    text=False,
                )
                ignored_untracked = _split_nul_paths(ign_proc.stdout)
            diff_proc = self._run_git(
                ["diff", "--cached", "--no-renames", "--name-only", "-z", resolved_base],
                index_file=idx,
                text=False,
            )
            all_changed = _split_nul_paths(diff_proc.stdout)
            changed_set = set(all_changed)

            untouched_inputs: set[str] = set()
            for rel_in, expected_sha in input_hashes.items():
                in_target = resolve_confined_file(workspace, rel_in)
                if in_target.is_file() and hashlib.sha256(in_target.read_bytes()).hexdigest() == expected_sha:
                    untouched_inputs.add(rel_in)

            dirty_violations: list[str] = []
            reset_to_base_paths: list[str] = []
            for rel_p in all_changed:
                if rel_p in untouched_inputs:
                    reset_to_base_paths.append(rel_p)
                    continue
                if rel_p in declared_all_paths:
                    if rel_p in declared_non_git_paths:
                        reset_to_base_paths.append(rel_p)
                    continue
                if _matches_any_glob(rel_p, ignored):
                    reset_to_base_paths.append(rel_p)
                    continue
                if forbidden and _matches_any_glob(rel_p, forbidden):
                    dirty_violations.append(rel_p)
                    continue
                if writable_paths is not None and not _matches_any_glob(rel_p, writable_paths):
                    dirty_violations.append(rel_p)
                    continue
            for rel_p in ignored_untracked:
                if rel_p in changed_set or rel_p in untouched_inputs or rel_p in declared_all_paths or _matches_any_glob(rel_p, ignored):
                    continue
                if (forbidden and _matches_any_glob(rel_p, forbidden)) or (writable_paths is not None and not _matches_any_glob(rel_p, writable_paths)):
                    dirty_violations.append(rel_p)

            if dirty_violations:
                raise DirtyWorkspaceError(
                    f"ticket {ticket_id!r} produced undeclared or forbidden workspace files: {dirty_violations!r}",
                    dirty_paths=dirty_violations,
                )

            git_ref: GitCommitRef | None = None
            if produces_git_commit:
                for rel_p in reset_to_base_paths:
                    self._run_git(
                        ["--literal-pathspecs", "rm", "-r", "--cached", "--ignore-unmatch", "--force", "--", rel_p],
                        index_file=idx,
                        check=False,
                    )
                    ls_proc = self._run_git(
                        ["--literal-pathspecs", "ls-tree", "-r", "-z", resolved_base, "--", rel_p],
                        text=False,
                        check=False,
                    )
                    if ls_proc.returncode == 0 and ls_proc.stdout:
                        self._run_git(
                            ["update-index", "-z", "--index-info"],
                            index_file=idx,
                            input_bytes=ls_proc.stdout,
                            text=False,
                        )
                tree_sha = self._run_git(["write-tree"], index_file=idx).stdout.strip()
                changed_proc = self._run_git(
                    ["diff-tree", "--no-commit-id", "--no-renames", "--name-only", "-r", "-z", resolved_base, tree_sha],
                    text=False,
                )
                changed_tuple = tuple(_split_nul_paths(changed_proc.stdout))
                if changed_tuple:
                    head_sha = self._run_git(
                        ["commit-tree", tree_sha, "-p", resolved_base, "-m", message or f"sdk: settle {ticket_id} v{rev}"]
                    ).stdout.strip()
                else:
                    head_sha = resolved_base
                ref_name = (
                    f"refs/sdk/runs/{_safe_ref_component(run_id)}/tickets/{_safe_ref_component(ticket_id)}/v{rev}"
                    if run_id
                    else f"refs/sdk/tickets/{_safe_ref_component(ticket_id)}/v{rev}"
                )
                with self._ref_lock:
                    self._run_git(["update-ref", ref_name, head_sha])
                git_ref = GitCommitRef(
                    repo_id=self.repo_id,
                    base_sha=resolved_base,
                    head_sha=head_sha,
                    ref_name=ref_name,
                    changed_paths=changed_tuple,
                    _git_store=self,
                )
            return harvested, git_ref
        finally:
            self.wipe_workspace(
                workspace,
                index_path=idx,
                keep_empty_dir=keep_empty_ws_dir,
                preserve_workspace_id=preserve_workspace_id,
                cache_mount_rels=cache_mount_rels,
            )

    def commit_synthetic(
        self,
        *,
        base_sha: str | None,
        files: Mapping[str, bytes | str] | None = None,
        ticket_id: str,
        rev: int,
        run_id: str | None = None,
        message: str | None = None,
    ) -> GitCommitRef:
        resolved_base = self.validate_sha(base_sha, "base_sha") if base_sha is not None else self.ensure_empty_root_commit()
        idx = self._index_dir / f"synth-{uuid4().hex}"
        try:
            self._run_git(["read-tree", resolved_base], index_file=idx)
            if files:
                for rel_path, content in sorted(files.items()):
                    norm_rel = normalize_relative_path(rel_path)
                    raw = content.encode("utf-8") if isinstance(content, str) else bytes(content)
                    blob_sha = self._run_git(["hash-object", "-w", "--stdin"], input_bytes=raw, text=False).stdout.decode("ascii").strip()
                    self._run_git(["update-index", "--add", "--cacheinfo", f"100644,{blob_sha},{norm_rel}"], index_file=idx)
            tree_sha = self._run_git(["write-tree"], index_file=idx).stdout.strip()
            head_sha = self._run_git(
                ["commit-tree", tree_sha, "-p", resolved_base, "-m", message or f"sdk: commit {ticket_id} v{rev}"]
            ).stdout.strip()
            ref_name = (
                f"refs/sdk/runs/{_safe_ref_component(run_id)}/tickets/{_safe_ref_component(ticket_id)}/v{rev}"
                if run_id
                else f"refs/sdk/tickets/{_safe_ref_component(ticket_id)}/v{rev}"
            )
            with self._ref_lock:
                self._run_git(["update-ref", ref_name, head_sha])
            return GitCommitRef(
                repo_id=self.repo_id,
                base_sha=resolved_base,
                head_sha=head_sha,
                ref_name=ref_name,
                changed_paths=self.changed_paths(resolved_base, head_sha),
                _git_store=self,
            )
        finally:
            idx.unlink(missing_ok=True)

    def merge_commits(
        self,
        base_sha: str | None,
        head_shas: Sequence[str],
        *,
        ref_name: str | None = None,
        message: str | None = None,
        raise_on_conflict: bool = True,
    ) -> MergeResult:
        """Three-way / sequential multi-way merge directly in the bare Git object store."""
        if base_sha is not None:
            self.validate_sha(base_sha, "base_sha")
        unique_heads: list[str] = []
        seen: set[str] = set()
        for sha in head_shas:
            self.validate_sha(sha, "head_sha")
            if (base_sha is None or sha != base_sha) and sha not in seen:
                seen.add(sha)
                unique_heads.append(sha)

        if not unique_heads:
            resolved_empty = base_sha if base_sha is not None else self.ensure_empty_root_commit()
            return MergeResult(
                merged_commit=GitCommitRef(
                    repo_id=self.repo_id,
                    base_sha=resolved_empty,
                    head_sha=resolved_empty,
                    ref_name=ref_name,
                    changed_paths=(),
                    _git_store=self,
                )
            )
        if len(unique_heads) == 1:
            only = unique_heads[0]
            resolved_single_base = base_sha
            if resolved_single_base is None:
                p_proc = self._run_git(["rev-parse", f"{only}^"], check=False)
                resolved_single_base = p_proc.stdout.strip() if p_proc.returncode == 0 else self.ensure_empty_root_commit()
            if ref_name is not None:
                self._run_git(["update-ref", ref_name, only])
            return MergeResult(
                merged_commit=GitCommitRef(
                    repo_id=self.repo_id,
                    base_sha=resolved_single_base,
                    head_sha=only,
                    ref_name=ref_name,
                    changed_paths=self.changed_paths(resolved_single_base, only),
                    _git_store=self,
                )
            )

        current = unique_heads[0]
        resolved_base = base_sha
        for next_sha in unique_heads[1:]:
            if base_sha is not None:
                cmd = ["merge-tree", "--write-tree", "--name-only", f"--merge-base={base_sha}", current, next_sha]
            else:
                mb_proc = self._run_git(["merge-base", current, next_sha], check=False)
                if mb_proc.returncode == 0 and mb_proc.stdout.strip():
                    lca = mb_proc.stdout.strip()
                    if resolved_base is None:
                        resolved_base = lca
                    cmd = ["merge-tree", "--write-tree", "--name-only", current, next_sha]
                else:
                    cmd = ["merge-tree", "--write-tree", "--name-only", "--allow-unrelated-histories", current, next_sha]
            proc = self._run_git(cmd, check=False)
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
            current = self._run_git(["commit-tree", tree_sha, "-p", current, "-p", next_sha, "-m", merge_msg]).stdout.strip()

        final_base = resolved_base if resolved_base is not None else self.ensure_empty_root_commit()
        if ref_name is not None:
            with self._ref_lock:
                self._run_git(["update-ref", ref_name, current])
        return MergeResult(
            merged_commit=GitCommitRef(
                repo_id=self.repo_id,
                base_sha=final_base,
                head_sha=current,
                ref_name=ref_name,
                changed_paths=self.changed_paths(final_base, current),
                _git_store=self,
            )
        )

    def read_bytes(self, commit_sha: str, rel_path: str) -> bytes:
        self.validate_sha(commit_sha, "commit_sha")
        norm = normalize_relative_path(rel_path)
        proc = self._run_git(["show", f"{commit_sha}:{norm}"], text=False, check=False)
        if proc.returncode != 0:
            err = proc.stderr.decode("utf-8", errors="replace").strip()
            raise ContractError(f"path {norm!r} not found in commit {commit_sha[:12]}: {err}")
        return bytes(proc.stdout)

    def read_file(self, commit_sha: str, rel_path: str, *, encoding: str = "utf-8") -> str:
        return self.read_bytes(commit_sha, rel_path).decode(encoding)

    def list_files(self, commit_sha: str, rel_path: str = "") -> list[str]:
        self.validate_sha(commit_sha, "commit_sha")
        args = ["ls-tree", "-r", "--name-only", "-z", commit_sha]
        if rel_path:
            args = ["--literal-pathspecs", *args, "--", normalize_relative_path(rel_path)]
        proc = self._run_git(args, text=False)
        return _split_nul_paths(proc.stdout)

    def changed_paths(self, base_sha: str, head_sha: str) -> tuple[str, ...]:
        self.validate_sha(base_sha, "base_sha")
        self.validate_sha(head_sha, "head_sha")
        if base_sha == head_sha:
            return ()
        proc = self._run_git(
            ["diff-tree", "--no-commit-id", "--no-renames", "--name-only", "-r", "-z", base_sha, head_sha],
            text=False,
        )
        return tuple(_split_nul_paths(proc.stdout))


__all__ = ["BuildCacheMount", "GitStore", "MergeResult"]
