"""Confinement, glob matching, symlink checks, and build-cache mount helpers for ephemeral workspaces."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
import functools
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
from typing import Any, Literal

from pathspec import PathSpec
from pathspec.patterns.gitignore.basic import GitIgnoreBasicPattern

from ..workflows.contracts import ContractError, TriadBoundaryError


def _is_link_or_junction(path: Path) -> bool:
    if path.is_symlink():
        return True
    is_junc = getattr(path, "is_junction", None)
    return bool(is_junc()) if callable(is_junc) else False


def _unlink_link_or_junction(path: Path) -> None:
    if path.is_symlink():
        path.unlink(missing_ok=True)
    elif _is_link_or_junction(path):
        try:
            os.rmdir(path)
        except FileNotFoundError:
            pass


@dataclass(frozen=True, slots=True)
class BuildCacheMount:
    """Declarative shared build/dependency cache mounted into an ephemeral workspace."""

    source_dir: Path
    target_rel: str
    read_only: bool = True
    strategy: Literal["copy", "symlink"] = "copy"

    def __post_init__(self) -> None:
        if self.strategy not in ("copy", "symlink"):
            raise ContractError(f"unsupported BuildCacheMount strategy: {self.strategy!r}")

    def normalized_target(self) -> str:
        return normalize_relative_path(self.target_rel)


def normalize_relative_path(rel_path: str | Path) -> str:
    """Validate and normalize a workspace-relative path without traversal or symlinks."""
    raw = os.fspath(rel_path)
    if not isinstance(raw, str) or not raw or "\x00" in raw or "\\" in raw:
        raise TriadBoundaryError(f"invalid relative workspace path: {rel_path!r}")
    p = PurePosixPath(raw)
    if p.is_absolute() or raw.startswith("//"):
        raise TriadBoundaryError(f"workspace path must be relative, got {rel_path!r}")
    parts = [part for part in p.parts if part not in (".", "/")]
    if not parts or ".." in raw.split("/") or any(part == ".." for part in parts):
        raise TriadBoundaryError(f"path traversal is forbidden: {rel_path!r}")
    return "/".join(parts)


def resolve_confined_file(root: Path, rel_path: str) -> Path:
    """Resolve ``rel_path`` inside ``root`` rejecting any symlink components."""
    norm = normalize_relative_path(rel_path)
    root_resolved = root.resolve()
    cur = root_resolved
    for part in norm.split("/"):
        cur = cur / part
        if cur.is_symlink():
            raise TriadBoundaryError(f"symbolic links are forbidden in artifact paths: {rel_path!r}")
    if not cur.resolve().is_relative_to(root_resolved):
        raise TriadBoundaryError(f"artifact path escapes workspace root: {rel_path!r}")
    return cur


def _normalize_glob_pattern(pattern: str) -> str:
    s = pattern.replace("\\", "/")
    while s.startswith("./"):
        s = s[2:]
    if not s.strip("/"):
        return ""
    if "*" not in s and "?" not in s and not s.startswith("!"):
        had_lead = s.startswith("/")
        had_trail = s.endswith("/")
        core = s.strip("/")
        escaped = "/".join(GitIgnoreBasicPattern.escape(seg) for seg in core.split("/"))
        return ("/" if had_lead else "") + escaped + ("/" if had_trail else "")
    return s


@functools.lru_cache(maxsize=256)
def _compile_pathspec(patterns: tuple[str, ...]) -> PathSpec:
    norm = [p for raw in patterns if (p := _normalize_glob_pattern(raw))]
    return PathSpec.from_lines("gitignore", norm)


def _matches_any_glob(rel_path: str, patterns: Sequence[str]) -> bool:
    if not patterns:
        return False
    return _compile_pathspec(tuple(patterns)).match_file(rel_path)


def _assert_no_symlinks(root: Path, *, allowed_mount_rels: Sequence[str] = ()) -> None:
    root_resolved = root.resolve()
    allowed = {normalize_relative_path(m) for m in allowed_mount_rels}
    for dirpath, dirnames, filenames in os.walk(root_resolved, followlinks=False):
        dp = Path(dirpath)
        for name in list(dirnames):
            candidate = dp / name
            rel = candidate.relative_to(root_resolved).as_posix()
            if _is_link_or_junction(candidate):
                if rel not in allowed:
                    raise TriadBoundaryError(f"symbolic links are forbidden in ephemeral workspaces: {rel}")
                dirnames.remove(name)
        for name in filenames:
            candidate = dp / name
            rel = candidate.relative_to(root_resolved).as_posix()
            if _is_link_or_junction(candidate) and rel not in allowed:
                raise TriadBoundaryError(f"symbolic links are forbidden in ephemeral workspaces: {rel}")


def _force_rmtree(target: Path, *, unmount_rels: Sequence[str] = ()) -> None:
    for rel in unmount_rels:
        mount_pt = target / normalize_relative_path(rel)
        if _is_link_or_junction(mount_pt):
            _unlink_link_or_junction(mount_pt)
    if not target.exists() and not _is_link_or_junction(target):
        return
    if _is_link_or_junction(target):
        _unlink_link_or_junction(target)
        return
    if target.is_file():
        try:
            target.unlink(missing_ok=True)
        except PermissionError:
            if os.name == "nt" and not target.is_symlink():
                os.chmod(target, stat.S_IWRITE)
                target.unlink(missing_ok=True)
            else:
                raise
        return

    def _on_error(func: Any, path_str: str, exc_info: Any) -> None:
        try:
            if os.name == "nt":
                os.chmod(path_str, stat.S_IWRITE)
            else:
                if os.path.isdir(path_str) and not os.path.islink(path_str):
                    os.chmod(path_str, 0o700)
                parent = os.path.dirname(path_str)
                if parent and os.path.isdir(parent) and not os.path.islink(parent):
                    os.chmod(parent, 0o700)
            func(path_str)
        except OSError:
            pass

    if os.name != "nt":
        for dirpath, dirnames, _filenames in os.walk(target, topdown=False, followlinks=False):
            for dname in dirnames:
                dp = os.path.join(dirpath, dname)
                if not os.path.islink(dp):
                    try:
                        os.chmod(dp, 0o700)
                    except OSError:
                        pass
    shutil.rmtree(target, onerror=_on_error)


def mount_build_caches(workspace: Path, mounts: Sequence[BuildCacheMount]) -> list[str]:
    """Attach declared shared build caches into ``workspace`` without exposing external mutation risk."""
    mounted_rels: list[str] = []
    for mount in mounts:
        src = Path(mount.source_dir).resolve()
        if not src.exists():
            if mount.read_only:
                raise ContractError(f"read-only build cache mount source does not exist: {src}")
            src.mkdir(parents=True, exist_ok=True, mode=0o700)
        rel = mount.normalized_target()
        dest = resolve_confined_file(workspace, rel)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if _is_link_or_junction(dest):
            _unlink_link_or_junction(dest)
        elif dest.exists():
            _force_rmtree(dest)
        if mount.read_only and mount.strategy == "copy":
            # Copy read-only files into workspace snapshot so target cache cannot be mutated
            _copy_readonly_tree(src, dest)
        else:
            try:
                os.symlink(src, dest, target_is_directory=src.is_dir())
            except OSError:
                if os.name == "nt" and src.is_dir():
                    import _winapi

                    getattr(_winapi, "CreateJunction")(str(src), str(dest))
                else:
                    raise
        mounted_rels.append(rel)
    return mounted_rels


def _copy_readonly_tree(src: Path, dest: Path) -> None:
    if src.is_file():
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dest)
        os.chmod(dest, 0o444)
        return
    dest.mkdir(parents=True, exist_ok=True)
    for item in src.iterdir():
        if item.is_symlink():
            continue
        _copy_readonly_tree(item, dest / item.name)


__all__ = [
    "BuildCacheMount",
    "_assert_no_symlinks",
    "_force_rmtree",
    "_matches_any_glob",
    "mount_build_caches",
    "normalize_relative_path",
    "resolve_confined_file",
]
