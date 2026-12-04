"""Handle-relative SDK file tools; these do not confine other tools or processes.

Workspace grants are relative paths, granting the named file or directory and
its descendants. Absolute read/write grants require a host-resolved writable
root. Separate shared_read grants are bounded by read-only shared roots.
Neither grants nor requests accept wildcards,
``..`` or symlinks. The host must prevent untrusted rename or replacement of each root and its
ancestors. Each read, list, or write opens the entire relative path beneath
that root in one Linux openat2 lookup; the returned handle pins the object
opened at that instant. Writes are not atomic and do not create parent
directories. This is a file-tool guarantee, not process isolation.
"""
from __future__ import annotations

import ctypes
import errno
import os
import platform
from pathlib import Path, PurePosixPath
import stat


def validate_shared_roots(shared_roots, state_dir: Path) -> tuple[Path, ...]:
    """Admit host-owned read-only roots, excluding all Agent state paths.

    Roots and the Agent state directory must be canonical absolute paths with
    no symbolic-link components. The host is responsible for keeping roots and
    their ancestors stable and for allowing only intended, nonsecret inputs.
    An empty sequence grants nothing and needs no platform-specific backend.
    """
    if shared_roots is None:
        return ()
    if not isinstance(shared_roots, (list, tuple)):
        raise ValueError("shared roots must be a list or tuple of directories")
    if not shared_roots:
        return ()
    if not FileTools._linux_openat2_supported():
        raise NotImplementedError("safe shared roots are unavailable on this platform")

    def canonical(value):
        try:
            raw = os.fspath(value)
        except TypeError as exc:
            raise ValueError("shared root and state paths must be absolute paths") from exc
        if not isinstance(raw, str):
            raise ValueError("shared root and state paths must be text")
        parts = FileTools._parts(raw, absolute=True)
        if raw != '/' + '/'.join(parts):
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
    # Open each whole path from / under openat2 NO_SYMLINKS. This rejects
    # symlinks at every component, including ancestors of either boundary.
    for parts in (state, *roots):
        try:
            fd = FileTools._open_root(parts)
        except OSError as exc:
            raise ValueError("shared roots and state must be existing directories without symlinks") from exc
        os.close(fd)
    return tuple(Path('/' + '/'.join(parts)) for parts in roots)


class FileTools:
    def __init__(self, workspace: Path, policy: dict, *, shared_roots: list[Path] | None = None,
                 writable_roots: list[Path] | None = None):
        if not isinstance(policy, dict) or set(policy) - {"mode", "read", "write", "shared_read"}:
            raise ValueError("invalid file policy")
        self._mode = policy.get("mode", "tools")
        if self._mode not in ("tools", "strict"):
            raise ValueError("invalid file mode")
        self._workspace = self._root(workspace)
        self._shared = tuple(self._root(root) for root in (shared_roots or []))
        self._writable = tuple(self._root(root) for root in (writable_roots or []))
        self._grants = {}
        for key in ("read", "write", "shared_read"):
            entries = policy.get(key, [])
            if not isinstance(entries, list) or any(not isinstance(x, str) for x in entries):
                raise ValueError(f"{key} must be a list of paths")
            if key == 'shared_read':
                self._grants[key] = tuple(self._parts(x, absolute=True) for x in entries)
            else:
                self._grants[key] = tuple(self._parts(x, absolute=False) for x in entries if not x.startswith('/'))
                self._grants['absolute_' + key] = tuple(self._parts(x, absolute=True) for x in entries if x.startswith('/'))
                for grant in self._grants['absolute_' + key]:
                    if not any(self._under(grant, root) for root in self._writable):
                        raise ValueError("absolute file grant is outside writable roots")
        for grant in self._grants["shared_read"]:
            if not any(self._under(grant, root) for root in self._shared):
                raise ValueError("shared_read grant is outside shared roots")

    @staticmethod
    def _root(path: Path) -> tuple[str, ...]:
        if os.name == 'nt':
            # Windows has no handle-relative file backend here. Retain a
            # native private workspace identity so a default Agent can start;
            # all file operations still fail closed in _resolve.
            raw = os.fspath(path)
            if not isinstance(raw, str) or not raw or any(ord(c) < 32 for c in raw):
                raise ValueError("invalid root path")
            root = Path(raw)
            if (not root.is_absolute() or len(root.drive) != 2
                    or not root.drive[0].isalpha() or root.drive[1] != ':'):
                raise ValueError("roots must be absolute drive paths")
            parts = raw.replace('\\', '/').split('/')[1:]
            if any(part == '..' or any(c in part for c in '<>:"|?*[]') for part in parts):
                raise ValueError("traversal and wildcards are not supported")
            return tuple(root.parts)
        if not Path(path).is_absolute():
            raise ValueError("roots must be absolute")
        return FileTools._parts(str(path), absolute=True)

    @staticmethod
    def _parts(path: str, *, absolute: bool) -> tuple[str, ...]:
        if not isinstance(path, str) or not path or '\x00' in path or '\\' in path:
            raise ValueError("invalid path")
        p = PurePosixPath(path)
        if p.is_absolute() != absolute or path.startswith('//'):
            raise ValueError("path has an invalid root")
        raw = path.split('/')
        if '..' in raw or any(any(c in part for c in '*?[]') for part in raw):
            raise ValueError("traversal and wildcards are not supported")
        return tuple(part for part in p.parts if part not in ('/', '.'))

    @staticmethod
    def _under(path: tuple[str, ...], grant: tuple[str, ...]) -> bool:
        return path[:len(grant)] == grant

    @staticmethod
    def _supported() -> bool:
        return FileTools._linux_openat2_supported()

    @staticmethod
    def _linux_openat2_supported() -> bool:
        if (platform.system() != 'Linux' or platform.machine().lower() not in
                ('x86_64', 'amd64', 'aarch64', 'arm64')):
            return False
        try:
            fd = FileTools._open_beneath(-100, '.', os.O_RDONLY | os.O_DIRECTORY)
        except OSError:
            return False
        os.close(fd)
        return True

    @staticmethod
    def _open_beneath(dirfd: int, path: str, flags: int, mode: int = 0) -> int:
        # openat2 is syscall 437 on supported Linux x86-64 and arm64 ABIs.
        class OpenHow(ctypes.Structure):
            _fields_ = [('flags', ctypes.c_uint64), ('mode', ctypes.c_uint64),
                        ('resolve', ctypes.c_uint64)]
        # BENEATH | NO_SYMLINKS | NO_MAGICLINKS; no fallback on older kernels.
        how = OpenHow(flags | os.O_CLOEXEC, mode, 0x08 | 0x04 | 0x02)
        libc = ctypes.CDLL(None, use_errno=True)
        libc.syscall.restype = ctypes.c_long
        result = libc.syscall(ctypes.c_long(437), ctypes.c_int(dirfd),
                              ctypes.c_char_p(os.fsencode(path)), ctypes.byref(how),
                              ctypes.c_size_t(ctypes.sizeof(how)))
        if result < 0:
            code = ctypes.get_errno()
            raise OSError(code, os.strerror(code), path)
        return int(result)

    def capabilities(self) -> dict:
        return {"mode": self._mode, "file_tools": self._supported(),
                "read": self._supported() and self._mode == 'tools',
                "write": self._supported() and self._mode == 'tools', "atomic_write": False, "strict_backend": False, "process_isolation": False,
                "root_requirement": "host must prevent untrusted rename or replacement of roots and ancestors"}

    def _resolve(self, path: str, write: bool) -> tuple[tuple[str, ...], tuple[str, ...]]:
        if not self._supported():
            raise NotImplementedError("safe handle-relative file tools are unavailable on this platform")
        if self._mode == 'strict':
            raise NotImplementedError("strict mode requires a real isolation backend")
        absolute = path.startswith('/') if isinstance(path, str) else False
        parts = self._parts(path, absolute=absolute)
        if absolute:
            grants = self._grants['absolute_write'] if write else (
                self._grants['absolute_read'] + self._grants['absolute_write'])
            roots = ([root for root in self._writable if self._under(parts, root)]
                     if any(self._under(parts, grant) for grant in grants) else [])
            if not write and any(self._under(parts, grant) for grant in self._grants['shared_read']):
                roots += [root for root in self._shared if self._under(parts, root)]
            if not roots:
                raise PermissionError("absolute path is not authorized")
            root = max(roots, key=len)
            return root, parts[len(root):]
        grants = self._grants['write'] if write else self._grants['read'] + self._grants['write']
        if not any(self._under(parts, grant) for grant in grants):
            raise PermissionError("workspace path is not authorized")
        return self._workspace, parts

    @classmethod
    def _open_root(cls, parts: tuple[str, ...]) -> int:
        slash = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            return cls._open_beneath(slash, '/'.join(parts) or '.',
                                     os.O_RDONLY | os.O_DIRECTORY)
        finally:
            os.close(slash)

    @classmethod
    def _open_path(cls, root: tuple[str, ...], parts: tuple[str, ...], flags: int, mode: int = 0) -> int:
        root_fd = cls._open_root(root)
        try:
            return cls._open_beneath(root_fd, '/'.join(parts) or '.', flags, mode)
        finally:
            os.close(root_fd)

    _MAX_READ_BYTES = 16 * 1024 * 1024

    def read(self, path: str) -> str:
        root, parts = self._resolve(path, False)
        if not parts:
            raise IsADirectoryError(path)
        if root == self._workspace and len(parts) == 1 and parts[0].lower() == ".sdk-workspace-id":
            raise PermissionError(".sdk-workspace-id is reserved for SDK workspace identity")
        fd = self._open_path(root, parts, os.O_RDONLY | os.O_NONBLOCK)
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

    def list(self, path: str = '.') -> list[str]:
        root, parts = self._resolve(path, False)
        fd = self._open_path(root, parts, os.O_RDONLY | os.O_DIRECTORY)
        try:
            return [name for name in sorted(os.listdir(fd)) if name.lower() != ".sdk-workspace-id"]
        finally:
            os.close(fd)

    def write(self, path: str, content: str) -> dict:
        if not isinstance(content, str):
            raise TypeError("content must be a string")
        root, parts = self._resolve(path, True)
        if not parts:
            raise IsADirectoryError(path)
        if len(parts) == 1 and parts[0].lower() == ".sdk-workspace-id":
            raise PermissionError(".sdk-workspace-id is reserved for SDK workspace identity")
        # Open without truncation so non-regular files can be rejected before
        # mutation. The exclusive create and existing-file open are each
        # separate, fully rooted lookups; a race can only change which lookup
        # succeeds, never bypass its constraints.
        flags = os.O_WRONLY | os.O_NONBLOCK
        try:
            fd = self._open_path(root, parts, flags | os.O_CREAT | os.O_EXCL, 0o600)
        except OSError as exc:
            if exc.errno != errno.EEXIST:
                raise
            fd = self._open_path(root, parts, flags)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise PermissionError("destination must be a regular file without hard links")
            data = content.encode('utf-8')
            os.ftruncate(fd, 0)
            with os.fdopen(fd, 'wb') as stream:
                fd = -1
                stream.write(data)
            return {"path": path, "bytes_written": len(data)}
        finally:
            if fd >= 0:
                os.close(fd)
