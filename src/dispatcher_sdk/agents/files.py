"""Handle-relative SDK file tools using Linux openat2 BENEATH/NO_SYMLINKS confinement."""

from __future__ import annotations

import ctypes
import errno
import os
from pathlib import Path, PurePosixPath
import platform
import stat
import sys
from typing import Any

if sys.platform == "linux":
    from os import O_CLOEXEC, O_DIRECTORY, O_NONBLOCK
else:
    # The Linux backend rejects operations before using these flags.
    O_CLOEXEC = O_DIRECTORY = O_NONBLOCK = 0

_RESERVED_INTERNAL_FILES = frozenset({".sdk-workspace-id", ".agentappinfo"})


def validate_shared_roots(shared_roots: list[str | Path] | tuple[str | Path, ...] | None, state_dir: Path) -> tuple[Path, ...]:
    """Admit host-owned read-only roots, excluding all Agent state paths and symlinks."""
    if shared_roots is None:
        return ()
    if not isinstance(shared_roots, (list, tuple)):
        raise ValueError("shared roots must be a list or tuple of directories")
    if not shared_roots:
        return ()
    if not FileTools._linux_openat2_supported():
        raise NotImplementedError("safe shared roots are unavailable on this platform")

    def canonical(value: str | Path) -> tuple[str, ...]:
        try:
            raw = os.fspath(value)
        except TypeError as exc:
            raise ValueError("shared root and state paths must be absolute paths") from exc
        if not isinstance(raw, str):
            raise ValueError("shared root and state paths must be text")
        parts = FileTools._parts(raw, absolute=True)
        if raw != "/" + "/".join(parts):
            raise ValueError("shared root and state paths must be canonical")
        return parts

    state = canonical(state_dir)
    roots = []
    for path in shared_roots:
        root = canonical(path)
        if not root:
            raise ValueError("the filesystem root cannot be shared")
        if FileTools._under(root, state) or FileTools._under(state, root):
            raise ValueError("shared roots cannot overlap the Agent state directory")
        roots.append(root)
    for parts in (state, *roots):
        try:
            fd = FileTools._open_root(parts)
        except OSError as exc:
            raise ValueError("shared roots and state must be existing directories without symlinks") from exc
        os.close(fd)
    return tuple(Path("/" + "/".join(parts)) for parts in roots)


class FileTools:
    """Confined file read/list/write tools enforcing path grants and symlink immunity."""

    _MAX_READ_BYTES = 16 * 1024 * 1024

    def __init__(
        self,
        workspace: Path,
        policy: dict[str, Any],
        *,
        shared_roots: list[Path] | tuple[Path, ...] | None = None,
        writable_roots: list[Path] | tuple[Path, ...] | None = None,
    ) -> None:
        if not isinstance(policy, dict) or set(policy) - {"mode", "read", "write", "shared_read"}:
            raise ValueError("invalid file policy")
        self._mode = policy.get("mode", "tools")
        if self._mode not in ("tools", "strict"):
            raise ValueError("invalid file mode")
        self._workspace = self._root(workspace)
        self._shared = tuple(self._root(root) for root in (shared_roots or []))
        self._writable = tuple(self._root(root) for root in (writable_roots or []))
        self._grants: dict[str, tuple[tuple[str, ...], ...]] = {}
        for key in ("read", "write", "shared_read"):
            entries = policy.get(key, [])
            if not isinstance(entries, list) or any(not isinstance(x, str) for x in entries):
                raise ValueError(f"{key} must be a list of paths")
            if key == "shared_read":
                self._grants[key] = tuple(self._parts(x, absolute=True) for x in entries)
            else:
                self._grants[key] = tuple(self._parts(x, absolute=False) for x in entries if not x.startswith("/"))
                self._grants["absolute_" + key] = tuple(
                    self._parts(x, absolute=True) for x in entries if x.startswith("/")
                )
                for grant in self._grants["absolute_" + key]:
                    if not any(self._under(grant, root) for root in self._writable):
                        raise ValueError("absolute file grant is outside writable roots")
        for grant in self._grants["shared_read"]:
            if not any(self._under(grant, root) for root in self._shared):
                raise ValueError("shared_read grant is outside shared roots")

    @staticmethod
    def _root(path: Path) -> tuple[str, ...]:
        if os.name == "nt":
            raw = os.fspath(path)
            if not isinstance(raw, str) or not raw or any(ord(c) < 32 for c in raw):
                raise ValueError("invalid root path")
            root = Path(raw)
            if not root.is_absolute() or len(root.drive) != 2 or not root.drive[0].isalpha() or root.drive[1] != ":":
                raise ValueError("roots must be absolute drive paths")
            parts = raw.replace("\\", "/").split("/")[1:]
            if any(part == ".." or any(c in part for c in '<>:"|?*[]') for part in parts):
                raise ValueError("traversal and wildcards are not supported")
            return tuple(root.parts)
        if not Path(path).is_absolute():
            raise ValueError("roots must be absolute")
        return FileTools._parts(str(path), absolute=True)

    @staticmethod
    def _parts(path: str, *, absolute: bool) -> tuple[str, ...]:
        if not isinstance(path, str) or not path or "\x00" in path or "\\" in path:
            raise ValueError("invalid path")
        p = PurePosixPath(path)
        if p.is_absolute() != absolute or path.startswith("//"):
            raise ValueError("path has an invalid root")
        raw = path.split("/")
        if ".." in raw or any(any(c in part for c in "*?[]") for part in raw):
            raise ValueError("traversal and wildcards are not supported")
        return tuple(part for part in p.parts if part not in ("/", "."))

    @staticmethod
    def _under(path: tuple[str, ...], grant: tuple[str, ...]) -> bool:
        return path[: len(grant)] == grant

    @staticmethod
    def _supported() -> bool:
        return FileTools._linux_openat2_supported()

    @staticmethod
    def _linux_openat2_supported() -> bool:
        if sys.platform != "linux" or platform.machine().lower() not in ("x86_64", "amd64", "aarch64", "arm64"):
            return False
        try:
            fd = FileTools._open_beneath(-100, ".", os.O_RDONLY | O_DIRECTORY)
        except OSError:
            return False
        os.close(fd)
        return True

    @staticmethod
    def _open_beneath(dirfd: int, path: str, flags: int, mode: int = 0) -> int:
        if sys.platform != "linux":
            raise NotImplementedError("openat2 confinement requires Linux")

        class OpenHow(ctypes.Structure):
            _fields_ = [("flags", ctypes.c_uint64), ("mode", ctypes.c_uint64), ("resolve", ctypes.c_uint64)]

        how = OpenHow(flags | O_CLOEXEC, mode, 0x08 | 0x04 | 0x02)
        libc = ctypes.CDLL(None, use_errno=True)
        libc.syscall.restype = ctypes.c_long
        result = libc.syscall(
            ctypes.c_long(437),
            ctypes.c_int(dirfd),
            ctypes.c_char_p(os.fsencode(path)),
            ctypes.byref(how),
            ctypes.c_size_t(ctypes.sizeof(how)),
        )
        if result < 0:
            code = ctypes.get_errno()
            raise OSError(code, os.strerror(code), path)
        return int(result)

    def capabilities(self) -> dict[str, Any]:
        return {
            "mode": self._mode,
            "file_tools": self._supported(),
            "read": self._supported() and self._mode == "tools",
            "write": self._supported() and self._mode == "tools",
            "atomic_write": False,
            "strict_backend": False,
            "process_isolation": False,
        }

    def _resolve(self, path: str, write: bool) -> tuple[tuple[str, ...], tuple[str, ...]]:
        if not self._supported():
            raise NotImplementedError("safe handle-relative file tools are unavailable on this platform")
        if self._mode == "strict":
            raise NotImplementedError("strict mode requires a real isolation backend")
        absolute = path.startswith("/") if isinstance(path, str) else False
        parts = self._parts(path, absolute=absolute)
        if absolute:
            grants = self._grants["absolute_write"] if write else (self._grants["absolute_read"] + self._grants["absolute_write"])
            roots = [root for root in self._writable if self._under(parts, root)] if any(self._under(parts, g) for g in grants) else []
            if not write and any(self._under(parts, g) for g in self._grants["shared_read"]):
                roots += [root for root in self._shared if self._under(parts, root)]
            if not roots:
                raise PermissionError("absolute path is not authorized")
            root = max(roots, key=len)
            return root, parts[len(root) :]
        grants = self._grants["write"] if write else self._grants["read"] + self._grants["write"]
        if not any(self._under(parts, g) for g in grants):
            raise PermissionError("workspace path is not authorized")
        return self._workspace, parts

    @classmethod
    def _open_root(cls, parts: tuple[str, ...]) -> int:
        if sys.platform != "linux":
            raise NotImplementedError("openat2 confinement requires Linux")
        slash = os.open("/", os.O_RDONLY | O_DIRECTORY | O_CLOEXEC)
        try:
            return cls._open_beneath(slash, "/".join(parts) or ".", os.O_RDONLY | O_DIRECTORY)
        finally:
            os.close(slash)

    @classmethod
    def _open_path(cls, root: tuple[str, ...], parts: tuple[str, ...], flags: int, mode: int = 0) -> int:
        root_fd = cls._open_root(root)
        try:
            return cls._open_beneath(root_fd, "/".join(parts) or ".", flags, mode)
        finally:
            os.close(root_fd)

    @staticmethod
    def _check_reserved(parts: tuple[str, ...]) -> None:
        for seg in parts:
            if seg.lower() in _RESERVED_INTERNAL_FILES:
                raise PermissionError(f"{seg} is reserved for SDK internal control")

    @staticmethod
    def _read_exact(fd: int, max_bytes: int) -> bytes:
        chunks: list[bytes] = []
        remaining = max_bytes
        while remaining > 0:
            piece = os.read(fd, min(65536, remaining))
            if not piece:
                break
            chunks.append(piece)
            remaining -= len(piece)
        return b"".join(chunks)

    def read_bounded(
        self,
        path: str,
        *,
        offset: int | None = None,
        limit: int | None = None,
        default_limit: int = 128 * 1024,
        max_limit: int = 256 * 1024,
    ) -> tuple[str, dict[str, Any]]:
        """Read a regular file within bounded byte limits, supporting head+tail or paginated slices."""
        if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or offset < 0):
            raise ValueError("offset must be a non-negative integer")
        if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
            raise ValueError("limit must be a positive integer")
        eff_limit = default_limit if limit is None else min(limit, max_limit)
        root, parts = self._resolve(path, False)
        if not parts:
            raise IsADirectoryError(path)
        self._check_reserved(parts)
        fd = self._open_path(root, parts, os.O_RDONLY | O_NONBLOCK)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ValueError("only regular files can be read")
            total_bytes = int(st.st_size)
            if offset is None:
                if total_bytes <= eff_limit:
                    raw = self._read_exact(fd, eff_limit)
                    return raw.decode("utf-8", errors="replace"), {
                        "truncated": False,
                        "total_bytes": total_bytes,
                        "offset": 0,
                        "returned_bytes": len(raw),
                    }
                head_len = max(1, eff_limit // 3)
                tail_len = max(1, eff_limit - head_len)
                head_raw = self._read_exact(fd, head_len)
                tail_offset = max(len(head_raw), total_bytes - tail_len)
                os.lseek(fd, tail_offset, os.SEEK_SET)
                tail_raw = self._read_exact(fd, total_bytes - tail_offset)
                omitted = max(0, tail_offset - len(head_raw))
                notice = (
                    f"\n... [TRUNCATED: omitted {omitted} bytes of {total_bytes} total bytes; "
                    f"use file_read(path={path!r}, offset=<byte>, limit=<bytes>) to inspect specific ranges] ...\n"
                )
                text = head_raw.decode("utf-8", errors="replace") + notice + tail_raw.decode("utf-8", errors="replace")
                return text, {
                    "truncated": True,
                    "mode": "head_tail",
                    "total_bytes": total_bytes,
                    "head_bytes": len(head_raw),
                    "tail_bytes": len(tail_raw),
                    "omitted_bytes": omitted,
                }
            if offset >= total_bytes:
                return "", {
                    "truncated": False,
                    "eof": True,
                    "total_bytes": total_bytes,
                    "offset": offset,
                    "returned_bytes": 0,
                    "next_offset": total_bytes,
                }
            os.lseek(fd, offset, os.SEEK_SET)
            raw = self._read_exact(fd, eff_limit)
            next_offset = offset + len(raw)
            truncated = next_offset < total_bytes
            text = raw.decode("utf-8", errors="replace")
            if truncated:
                text += (
                    f"\n... [TRUNCATED: offset={offset}, returned={len(raw)}, "
                    f"next_offset={next_offset}, total_bytes={total_bytes}] ..."
                )
            return text, {
                "truncated": truncated,
                "eof": not truncated,
                "total_bytes": total_bytes,
                "offset": offset,
                "returned_bytes": len(raw),
                "next_offset": next_offset,
            }
        finally:
            if fd >= 0:
                os.close(fd)

    def read(self, path: str) -> str:
        root, parts = self._resolve(path, False)
        if not parts:
            raise IsADirectoryError(path)
        self._check_reserved(parts)
        fd = self._open_path(root, parts, os.O_RDONLY | O_NONBLOCK)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ValueError("only regular files can be read")
            if st.st_size > self._MAX_READ_BYTES:
                raise ValueError("file exceeds maximum readable size")
            chunks: list[bytes] = []
            total = 0
            while True:
                piece = os.read(fd, min(65536, self._MAX_READ_BYTES - total + 1))
                if not piece:
                    break
                total += len(piece)
                if total > self._MAX_READ_BYTES:
                    raise ValueError("file exceeds maximum readable size")
                chunks.append(piece)
            return b"".join(chunks).decode("utf-8")
        finally:
            if fd >= 0:
                os.close(fd)

    def list(self, path: str = ".") -> list[str]:
        root, parts = self._resolve(path, False)
        self._check_reserved(parts)
        fd = self._open_path(root, parts, os.O_RDONLY | O_DIRECTORY)
        try:
            return [name for name in sorted(os.listdir(fd)) if name.lower() not in _RESERVED_INTERNAL_FILES]
        finally:
            os.close(fd)

    @classmethod
    def _ensure_parent_dirs(cls, root: tuple[str, ...], parent_parts: tuple[str, ...]) -> int:
        cur_fd = cls._open_root(root)
        try:
            for seg in parent_parts:
                try:
                    nxt = cls._open_beneath(cur_fd, seg, os.O_RDONLY | O_DIRECTORY)
                except OSError as exc:
                    if exc.errno != errno.ENOENT:
                        raise
                    try:
                        os.mkdir(seg, 0o700, dir_fd=cur_fd)
                    except FileExistsError:
                        pass
                    nxt = cls._open_beneath(cur_fd, seg, os.O_RDONLY | O_DIRECTORY)
                os.close(cur_fd)
                cur_fd = nxt
            return cur_fd
        except BaseException:
            os.close(cur_fd)
            raise

    def write(self, path: str, content: str) -> dict[str, Any]:
        if not isinstance(content, str):
            raise TypeError("content must be a string")
        root, parts = self._resolve(path, True)
        if not parts:
            raise IsADirectoryError(path)
        self._check_reserved(parts)
        flags = os.O_WRONLY | O_NONBLOCK
        parent_fd = self._ensure_parent_dirs(root, parts[:-1])
        fd = -1
        try:
            try:
                fd = self._open_beneath(parent_fd, parts[-1], flags | os.O_CREAT | os.O_EXCL, 0o600)
            except OSError as exc:
                if exc.errno != errno.EEXIST:
                    raise
                fd = self._open_beneath(parent_fd, parts[-1], flags)
        finally:
            os.close(parent_fd)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise PermissionError("destination must be a regular file without hard links")
            data = content.encode("utf-8")
            os.ftruncate(fd, 0)
            with os.fdopen(fd, "wb") as stream:
                fd = -1
                stream.write(data)
            return {"path": path, "bytes_written": len(data)}
        finally:
            if fd >= 0:
                os.close(fd)

    def delete(self, path: str) -> dict[str, Any]:
        root, parts = self._resolve(path, True)
        if not parts:
            raise IsADirectoryError(path)
        self._check_reserved(parts)
        parent_fd = self._open_path(root, parts[:-1], os.O_RDONLY | O_DIRECTORY)
        try:
            leaf_fd = self._open_beneath(parent_fd, parts[-1], os.O_RDONLY | O_NONBLOCK)
            try:
                info = os.fstat(leaf_fd)
                if stat.S_ISDIR(info.st_mode):
                    raise IsADirectoryError(path)
                if not stat.S_ISREG(info.st_mode):
                    raise PermissionError("only regular files can be deleted")
            finally:
                os.close(leaf_fd)
            os.unlink(parts[-1], dir_fd=parent_fd)
            return {"path": path, "deleted": True}
        finally:
            os.close(parent_fd)


__all__ = ["FileTools", "validate_shared_roots"]
