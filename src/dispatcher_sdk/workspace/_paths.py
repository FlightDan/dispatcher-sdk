"""Confinement, glob matching, symlink checks, and build-cache mount helpers for ephemeral workspaces."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
from typing import Any

from ..workflows.contracts import ContractError, TriadBoundaryError


@dataclass(frozen=True, slots=True)
class BuildCacheMount:
    """Declarative shared build/dependency cache mounted into an ephemeral workspace."""

    source_dir: Path
    target_rel: str
    read_only: bool = True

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


def _compile_glob(pattern: str) -> re.Pattern[str]:
    norm = pattern.replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    norm = norm.lstrip("/")
    if not norm:
        return re.compile(r"^$")
    has_slash = "/" in norm
    trailing_dir = norm.endswith("/")
    if trailing_dir:
        norm = norm + "**"
    i = 0
    parts: list[str] = []
    n = len(norm)
    while i < n:
        ch = norm[i]
        if ch == "*":
            if i + 1 < n and norm[i + 1] == "*":
                if i + 2 < n and norm[i + 2] == "/":
                    parts.append("(?:.+/)?")
                    i += 3
                else:
                    parts.append(".*")
                    i += 2
            else:
                parts.append("[^/]*")
                i += 1
        elif ch == "?":
            parts.append("[^/]")
            i += 1
        else:
            parts.append(re.escape(ch))
            i += 1
    body = "".join(parts)
    if not has_slash:
        if "*" not in norm and "?" not in norm:
            return re.compile(f"^(?:.+/)?{body}(?:/.*)?$")
        return re.compile(f"^(?:.+/)?{body}$")
    if not trailing_dir and "*" not in norm and "?" not in norm:
        return re.compile(f"^{body}(?:/.*)?$")
    return re.compile(f"^{body}$")


def _matches_any_glob(rel_path: str, patterns: Sequence[str]) -> bool:
    return any(_compile_glob(p).fullmatch(rel_path) is not None for p in patterns)


def _assert_no_symlinks(root: Path, *, allowed_mount_rels: Sequence[str] = ()) -> None:
    root_resolved = root.resolve()
    allowed = {normalize_relative_path(m) for m in allowed_mount_rels}
    for dirpath, dirnames, filenames in os.walk(root_resolved, followlinks=False):
        dp = Path(dirpath)
        for name in dirnames:
            candidate = dp / name
            rel = candidate.relative_to(root_resolved).as_posix()
            if candidate.is_symlink() and rel not in allowed:
                raise TriadBoundaryError(f"symbolic links are forbidden in ephemeral workspaces: {rel}")
        for name in filenames:
            candidate = dp / name
            rel = candidate.relative_to(root_resolved).as_posix()
            if candidate.is_symlink() and rel not in allowed:
                raise TriadBoundaryError(f"symbolic links are forbidden in ephemeral workspaces: {rel}")


def _force_rmtree(target: Path, *, unmount_rels: Sequence[str] = ()) -> None:
    for rel in unmount_rels:
        mount_pt = target / normalize_relative_path(rel)
        if mount_pt.is_symlink():
            mount_pt.unlink(missing_ok=True)
    if not target.exists() and not target.is_symlink():
        return
    if target.is_symlink() or target.is_file():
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
        if dest.is_symlink():
            dest.unlink(missing_ok=True)
        elif dest.exists():
            _force_rmtree(dest)
        if mount.read_only:
            # Copy read-only files into workspace snapshot so target cache cannot be mutated
            _copy_readonly_tree(src, dest)
        else:
            os.symlink(src, dest, target_is_directory=src.is_dir())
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
