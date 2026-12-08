"""Atomic `.AgentAppinfo` workspace marker guard and read-only superset workspace_roots validation."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import json
import os
from pathlib import Path, PurePosixPath
import socket
import stat
import sys
import time
from typing import Any

from ._workspace_win import _win_release_marker, _win_try_reclaim
from .errors import WorkspaceBusyError
from .machines import ReapMachine, ReapState

_MARKER_FILENAME = ".AgentAppinfo"
_MAX_MARKER_BYTES = 65_536


def _process_start_ticks(pid: int) -> int | None:
    if not os.name == "posix":
        return None
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        text = stat_path.read_text(encoding="ascii", errors="replace")
    except OSError:
        return None
    rparen = text.rfind(")")
    if rparen < 0:
        return None
    rest = text[rparen + 2 :].split()
    # Field 22 in /proc/<pid>/stat is index 19 after comm (field 2).
    if len(rest) <= 19:
        return None
    try:
        return int(rest[19])
    except ValueError:
        return None


def _is_pid_alive(pid: int, expected_start_ticks: int | None) -> bool:
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes

        kernel32 = getattr(ctypes, "WinDLL")("kernel32", use_last_error=True)
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    if expected_start_ticks is not None:
        actual = _process_start_ticks(pid)
        if actual is not None and actual != expected_start_ticks:
            return False
    # Treat Linux zombies ('Z') as dead
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        text = stat_path.read_text(encoding="ascii", errors="replace")
        rparen = text.rfind(")")
        if rparen >= 0:
            state_ch = text[rparen + 2 : rparen + 3]
            if state_ch == "Z":
                return False
    except OSError:
        pass
    return True


def _validate_canonical_dir(raw_path: str | Path, label: str = "path") -> tuple[Path, tuple[int, int]]:
    raw = os.fspath(raw_path)
    if not isinstance(raw, str) or not raw or "\x00" in raw:
        raise ValueError(f"{label} must be a non-empty path string")
    p = Path(raw)
    if not p.is_absolute():
        raise ValueError(f"{label} must be an absolute path: {raw!r}")
    if sys.platform != "win32":
        posix = PurePosixPath(raw)
        if ".." in raw.split("/") or raw != str(posix):
            raise ValueError(f"{label} must be canonical without '..' or redundant slashes: {raw!r}")
        cur = Path("/")
        for part in posix.parts[1:]:
            cur = cur / part
            try:
                st = cur.lstat()
            except OSError as exc:
                raise ValueError(f"{label} directory component missing or inaccessible: {cur}") from exc
            if stat.S_ISLNK(st.st_mode):
                raise ValueError(f"{label} cannot contain symbolic links: {cur}")
        final_st = cur.lstat()
        if not stat.S_ISDIR(final_st.st_mode):
            raise ValueError(f"{label} must be an existing directory: {raw!r}")
        return cur, (final_st.st_dev, final_st.st_ino)
    resolved = p.resolve()
    if not resolved.is_dir():
        raise ValueError(f"{label} must be an existing directory: {raw!r}")
    st = resolved.stat()
    return resolved, (st.st_dev, st.st_ino)


def _paths_overlap(a: Path, b: Path) -> bool:
    return a == b or a.is_relative_to(b) or b.is_relative_to(a)


def preflight_workspace_roots(
    new_roots: Sequence[str | Path],
    *,
    state_dir: str | Path,
    persisted_roots: Sequence[str | Path] | None = None,
    has_unfinished_runs: bool = False,
) -> tuple[Path, ...]:
    """Side-effect-free preflight of ``workspace_roots`` permitting non-overlapping superset expansion."""
    if not isinstance(new_roots, (list, tuple)):
        raise ValueError("workspace_roots must be a list or tuple")
    state_resolved = Path(state_dir).resolve()
    if state_resolved.exists():
        state_canonical, state_inode = _validate_canonical_dir(state_resolved, "state_dir")
    else:
        state_canonical, state_inode = state_resolved, (-1, -1)

    validated: list[tuple[Path, tuple[int, int]]] = []
    for item in new_roots:
        canon, inode = _validate_canonical_dir(item, "workspace_root")
        if canon == Path(canon.anchor):
            raise ValueError("filesystem root cannot be granted as workspace_root")
        if _paths_overlap(canon, state_canonical) or inode == state_inode:
            raise ValueError(f"workspace_root {canon} cannot overlap state_dir {state_canonical}")
        for prev_path, prev_inode in validated:
            if _paths_overlap(canon, prev_path) or inode == prev_inode:
                raise ValueError(f"workspace_roots overlap or alias: {canon} vs {prev_path}")
        validated.append((canon, inode))

    normalized = tuple(sorted((p for p, _ in validated), key=lambda x: str(x)))
    if persisted_roots and has_unfinished_runs:
        prev_set = {Path(p).resolve() for p in persisted_roots}
        new_set = set(normalized)
        if not prev_set.issubset(new_set):
            missing = sorted(str(p) for p in (prev_set - new_set))
            raise ValueError(
                f"cannot shrink workspace_roots while unfinished runs exist; missing roots: {missing!r}"
            )
    return normalized


def read_persisted_roots_readonly(state_dir: Path, database_url: str | None) -> tuple[tuple[str, ...] | None, bool]:
    """Read-only inspect persisted `workspace_roots` and whether unfinished runs exist."""
    from ..config import normalize_database_url, parse_sqlite_url_path

    raw_db = state_dir / "state.sqlite3"
    if database_url is not None:
        norm = normalize_database_url(database_url)
        if norm.startswith("sqlite:///"):
            raw_db = parse_sqlite_url_path(norm)
        elif norm.startswith("postgresql://") or norm.startswith("postgresql+"):
            import sqlalchemy as sa
            from sqlalchemy.exc import SQLAlchemyError

            eng = sa.create_engine(norm, pool_pre_ping=False)
            try:
                with eng.connect() as conn:
                    row = conn.execute(
                        sa.text("SELECT v FROM sdk_kv_meta WHERE namespace='host' AND k='workspace_roots'")
                    ).fetchone()
                    roots = tuple(json.loads(row[0])) if row else None
                    unfinished = (
                        conn.execute(
                            sa.text(
                                "SELECT 1 FROM sdk_invocations WHERE state NOT IN "
                                "('succeeded','failed','cancelled','resolved_succeeded','resolved_failed') LIMIT 1"
                            )
                        ).fetchone()
                        is not None
                    )
                    return roots, unfinished
            except SQLAlchemyError:
                return None, False
            finally:
                eng.dispose()
        else:
            return None, False

    if raw_db.is_symlink():
        raise PermissionError(f"SQLite state file must be a regular non-symlink file: {raw_db}")
    db_file = raw_db.parent.resolve() / raw_db.name
    for candidate in (db_file, *(db_file.with_name(db_file.name + s) for s in ("-wal", "-shm", "-journal"))):
        if candidate.is_symlink():
            raise PermissionError(f"SQLite state file must be a regular non-symlink file: {candidate}")
    if not db_file.is_file():
        return None, False
    import sqlite3

    sq_conn = sqlite3.connect(f"file:{db_file.as_posix()}?mode=ro", uri=True, timeout=1.0)
    try:
        row = sq_conn.execute("SELECT v FROM sdk_kv_meta WHERE namespace='host' AND k='workspace_roots'").fetchone()
        roots = tuple(json.loads(row[0])) if row else None
        unfinished = (
            sq_conn.execute(
                "SELECT 1 FROM sdk_invocations WHERE state NOT IN "
                "('succeeded','failed','cancelled','resolved_succeeded','resolved_failed') LIMIT 1"
            ).fetchone()
            is not None
        )
        return roots, unfinished
    except sqlite3.Error:
        return None, False
    finally:
        sq_conn.close()


def _in_allowed_roots(path: Path, allowed_roots: tuple[Path, ...] | None) -> bool:
    return allowed_roots is None or any(path == r or path.is_relative_to(r) for r in allowed_roots)


def _is_valid_git_dir(cand: Path, *, allow_worktree: bool = False) -> bool:
    if cand.is_symlink() or not cand.is_dir():
        return False
    head = cand / "HEAD"
    if head.is_symlink() or not head.is_file():
        return False
    objs, comm = cand / "objects", cand / "commondir"
    return (objs.is_dir() and not objs.is_symlink()) or (allow_worktree and comm.is_file() and not comm.is_symlink())


def _find_git_dir(directory: Path, *, allowed_roots: tuple[Path, ...] | None = None) -> Path | None:
    cur = directory
    while _in_allowed_roots(cur, allowed_roots):
        dot_git = cur / ".git"
        git_dir: Path | None = None
        if dot_git.is_symlink():
            return None
        if dot_git.is_dir():
            git_dir = dot_git if _is_valid_git_dir(dot_git) else None
        elif dot_git.is_file():
            try:
                content = dot_git.read_text(encoding="utf-8", errors="replace").strip()
                if content.startswith("gitdir:"):
                    raw_target = content[len("gitdir:") :].strip()
                    cand = Path(raw_target)
                    raw_cand = cand if cand.is_absolute() else (cur / cand)
                    if not raw_cand.is_symlink():
                        resolved_cand = raw_cand.resolve()
                        if _in_allowed_roots(resolved_cand, allowed_roots) and _is_valid_git_dir(resolved_cand, allow_worktree=True):
                            git_dir = resolved_cand
            except OSError:
                return None
        if git_dir is not None:
            commondir_file = git_dir / "commondir"
            if commondir_file.is_symlink():
                return None
            if commondir_file.is_file():
                try:
                    rel_common = commondir_file.read_text(encoding="utf-8", errors="replace").strip()
                    if rel_common:
                        common_raw = Path(rel_common)
                        common_cand = common_raw if common_raw.is_absolute() else (git_dir / common_raw)
                        if common_cand.is_symlink():
                            return None
                        resolved_common = common_cand.resolve()
                        if not _in_allowed_roots(resolved_common, allowed_roots) or not _is_valid_git_dir(resolved_common):
                            return None
                        git_dir = resolved_common
                except OSError:
                    return None
            return git_dir if (_in_allowed_roots(git_dir, allowed_roots) and _is_valid_git_dir(git_dir)) else None
        if cur.parent == cur:
            return None
        cur = cur.parent
    return None


def _ensure_git_info_exclude(workspace_dir: Path, *, allowed_roots: tuple[Path, ...] | None = None) -> None:
    git_dir = _find_git_dir(workspace_dir, allowed_roots=allowed_roots)
    if git_dir is None or git_dir.is_symlink() or not _in_allowed_roots(git_dir, allowed_roots):
        return
    info_dir, exclude_file = git_dir / "info", git_dir / "info" / "exclude"
    try:
        if info_dir.is_symlink() or (info_dir.exists() and not info_dir.is_dir()):
            return
        info_dir.mkdir(parents=False, exist_ok=True)
        if exclude_file.is_symlink() or (exclude_file.exists() and not exclude_file.is_file()):
            return
        existing = ""
        if exclude_file.is_file():
            rfd = os.open(exclude_file, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            with os.fdopen(rfd, "r", encoding="utf-8") as rstream:
                existing = rstream.read()
        if _MARKER_FILENAME not in {line.strip() for line in existing.splitlines()}:
            prefix = "" if (not existing or existing.endswith("\n")) else "\n"
            wfd = os.open(exclude_file, os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0), 0o600)
            with os.fdopen(wfd, "w", encoding="utf-8") as wstream:
                wstream.write(f"{prefix}{_MARKER_FILENAME}\n")
    except OSError:
        pass


@dataclass
class WorkspaceLockHandle:
    """Exclusive atomic lock handle backed by `<workspace_dir>/.AgentAppinfo`."""

    workspace_dir: Path
    marker_path: Path
    payload: dict[str, Any]
    _released: bool = False

    def release(self, *, reap_state: ReapState = "reaped") -> None:
        if self._released:
            return
        if not ReapMachine.can_release_workspace(reap_state):
            raise WorkspaceBusyError(
                f"cannot release {self.workspace_dir} before child process tree reap confirmation (state={reap_state!r})"
            )
        if sys.platform == "win32":
            _win_release_marker(self.marker_path, self.payload)
            self._released = True
            return
        import fcntl

        try:
            fd = os.open(self.marker_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        except FileNotFoundError:
            self._released = True
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            st = os.fstat(fd)
            raw = _read_fd_bytes(fd, _MAX_MARKER_BYTES + 1)
            try:
                current = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                current = None
            if (
                isinstance(current, dict)
                and current.get("invocation_id") == self.payload["invocation_id"]
                and current.get("attempt") == self.payload["attempt"]
                and current.get("fence") == self.payload["fence"]
            ):
                try:
                    cur_lstat = self.marker_path.lstat()
                except FileNotFoundError:
                    cur_lstat = None
                if cur_lstat is not None and (st.st_dev, st.st_ino) == (cur_lstat.st_dev, cur_lstat.st_ino):
                    self.marker_path.unlink(missing_ok=True)
        finally:
            os.close(fd)
        self._released = True


def _read_fd_bytes(fd: int, limit: int) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while total < limit:
        chunk = os.read(fd, limit - total)
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)


def _read_marker_raw_verify(marker_path: Path, expected_dev_ino: tuple[int, int]) -> bytes | None:
    try:
        cfd = os.open(marker_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError:
        return None
    try:
        cst = os.fstat(cfd)
        if (cst.st_dev, cst.st_ino) != expected_dev_ino:
            return None
        return _read_fd_bytes(cfd, _MAX_MARKER_BYTES + 1)
    finally:
        os.close(cfd)


def _assert_marker_reclaimable(
    existing: dict[str, Any],
    ws_canon: Path,
    payload: Mapping[str, Any],
    unrecovered_check: Callable[[str, str], bool] | None,
) -> None:
    holder_pid = int(existing.get("pid") or 0)
    holder_start = existing.get("process_start")
    holder_host = existing.get("host_id")
    holder_state = str(existing.get("state_dir") or "")
    holder_inv = str(existing.get("invocation_id") or "")
    same_host = holder_host == payload["host_id"]
    if not same_host or _is_pid_alive(holder_pid, holder_start):
        raise WorkspaceBusyError(
            f"workspace {ws_canon} is already locked by pid={holder_pid} "
            f"state_dir={holder_state!r} invocation={holder_inv!r}"
        )
    if unrecovered_check is not None and unrecovered_check(holder_state, holder_inv):
        raise WorkspaceBusyError(
            f"workspace {ws_canon} retains stale `.AgentAppinfo` for unrecovered invocation {holder_inv!r}"
        )


def acquire_workspace_lock(
    workspace_dir: str | Path,
    *,
    state_dir: str | Path,
    invocation_id: str,
    attempt: int = 1,
    fence: int = 1,
    unrecovered_check: Callable[[str, str], bool] | None = None,
    allowed_roots: Sequence[str | Path] | None = None,
) -> WorkspaceLockHandle:
    """Atomically acquire `<workspace_dir>/.AgentAppinfo` via `O_CREAT|O_EXCL|O_NOFOLLOW`."""
    ws_canon, _ = _validate_canonical_dir(workspace_dir, "workspace_dir")
    marker = ws_canon / _MARKER_FILENAME
    norm_roots = tuple(Path(r).resolve() for r in allowed_roots) if allowed_roots is not None else None
    _ensure_git_info_exclude(ws_canon, allowed_roots=norm_roots)

    pid = os.getpid()
    payload = {
        "host_id": socket.gethostname(),
        "pid": pid,
        "process_start": _process_start_ticks(pid),
        "state_dir": str(Path(state_dir).resolve()),
        "invocation_id": invocation_id,
        "attempt": int(attempt),
        "fence": int(fence),
        "acquired_at": time.time(),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")

    for retries_left in reversed(range(16)):
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(marker, flags, 0o600)
        except PermissionError:
            # Windows also reports EACCES while a contender's marker is pending deletion.
            if sys.platform != "win32" or not retries_left:
                raise
            time.sleep(0.005)
            continue
        except FileExistsError:
            if sys.platform == "win32":
                _win_try_reclaim(marker, ws_canon, payload, unrecovered_check, _assert_marker_reclaimable)
                continue
            import fcntl

            try:
                rfd = os.open(marker, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise WorkspaceBusyError(f"cannot inspect workspace marker {marker}: {exc}") from exc
            try:
                st = os.fstat(rfd)
                if not stat.S_ISREG(st.st_mode) or st.st_size > _MAX_MARKER_BYTES:
                    raise WorkspaceBusyError(f"invalid workspace marker file {marker}")
                if st.st_size == 0 and (time.time() - st.st_mtime) < 2.0:
                    time.sleep(0.005)
                    continue
                try:
                    fcntl.flock(rfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    time.sleep(0.005)
                    continue
                raw = _read_fd_bytes(rfd, _MAX_MARKER_BYTES + 1)
                if len(raw) > _MAX_MARKER_BYTES:
                    raise WorkspaceBusyError(f"invalid workspace marker file {marker}")
                if len(raw) == 0 and (time.time() - st.st_mtime) < 2.0:
                    time.sleep(0.005)
                    continue
                try:
                    existing = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, ValueError):
                    existing = None
                if not isinstance(existing, dict):
                    raise WorkspaceBusyError(f"workspace {ws_canon} holds unreadable `.AgentAppinfo` marker")
                _assert_marker_reclaimable(existing, ws_canon, payload, unrecovered_check)
                try:
                    cur_lstat = marker.lstat()
                except FileNotFoundError:
                    continue
                if (st.st_dev, st.st_ino) != (cur_lstat.st_dev, cur_lstat.st_ino):
                    continue
                if _read_marker_raw_verify(marker, (st.st_dev, st.st_ino)) != raw:
                    continue
                try:
                    marker.unlink(missing_ok=True)
                except OSError as exc:
                    raise WorkspaceBusyError(f"failed reclaiming stale `.AgentAppinfo`: {exc}") from exc
                continue
            finally:
                os.close(rfd)

        try:
            if sys.platform != "win32":
                import fcntl

                try:
                    fcntl.flock(fd, fcntl.LOCK_EX)
                except BaseException:
                    os.close(fd)
                    raise
            with os.fdopen(fd, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            return WorkspaceLockHandle(workspace_dir=ws_canon, marker_path=marker, payload=payload)
        except BaseException:
            marker.unlink(missing_ok=True)
            raise

    raise WorkspaceBusyError(f"contention acquiring `.AgentAppinfo` in {ws_canon}")


__all__ = [
    "WorkspaceLockHandle",
    "acquire_workspace_lock",
    "preflight_workspace_roots",
    "read_persisted_roots_readonly",
]
