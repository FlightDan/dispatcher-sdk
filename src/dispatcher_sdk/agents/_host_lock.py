"""Process-owned exclusive lock shared by Agent hosts and upgrades."""
from __future__ import annotations

import errno
import os
from pathlib import Path


def acquire_lock_file(
    lock_path: str | os.PathLike[str],
    *,
    busy_message: str = "another agent host owns this state directory",
) -> int:
    """Return a non-inheritable exclusive lock descriptor on ``lock_path``."""
    path = Path(lock_path)
    if os.name == "posix":
        import fcntl

        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise RuntimeError(busy_message) from exc
            raise
        except BaseException:
            os.close(fd)
            raise
        return fd
    if os.name != "nt":
        raise NotImplementedError("host locking is unsupported on this platform")
    return _acquire_windows(path, busy_message=busy_message)


def acquire_host_lock(state_dir: str | os.PathLike[str]) -> int:
    """Return a non-inheritable descriptor; closing it releases the lock."""
    return acquire_lock_file(
        Path(state_dir) / "host.lock",
        busy_message="another agent host owns this state directory",
    )


def _acquire_windows(path: Path, *, busy_message: str = "another agent host owns this state directory") -> int:
    import ctypes
    from ctypes import wintypes
    import msvcrt

    class Overlapped(ctypes.Structure):
        _fields_ = [("Internal", ctypes.c_void_p), ("InternalHigh", ctypes.c_void_p),
                    ("Offset", wintypes.DWORD), ("OffsetHigh", wintypes.DWORD),
                    ("hEvent", wintypes.HANDLE)]

    class AttributeTag(ctypes.Structure):
        _fields_ = [("attributes", wintypes.DWORD), ("tag", wintypes.DWORD)]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    close = kernel.CloseHandle
    close.argtypes, close.restype = [wintypes.HANDLE], wintypes.BOOL
    info = kernel.GetFileInformationByHandleEx
    info.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    info.restype = wintypes.BOOL
    file_type = kernel.GetFileType
    file_type.argtypes, file_type.restype = [wintypes.HANDLE], wintypes.DWORD
    lock = kernel.LockFileEx
    lock.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD,
                     wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(Overlapped)]
    lock.restype = wintypes.BOOL

    # No delete sharing: all contenders refer to the same file until release.
    # NULL security attributes give a non-inheritable handle.
    handle = create(str(path), 0xC0000000, 0x1 | 0x2, None, 4,
                    0x80 | 0x00200000, None)  # OPEN_ALWAYS, OPEN_REPARSE_POINT
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        attributes = AttributeTag()
        if not info(handle, 9, ctypes.byref(attributes), ctypes.sizeof(attributes)):
            raise ctypes.WinError(ctypes.get_last_error())
        if attributes.attributes & (0x400 | 0x10) or file_type(handle) != 1:
            raise OSError("host lock must be a regular non-reparse file")
        overlapped = Overlapped()
        if not lock(handle, 0x1 | 0x2, 0, 0xFFFFFFFF, 0xFFFFFFFF, ctypes.byref(overlapped)):
            code = ctypes.get_last_error()
            if code == 33:  # ERROR_LOCK_VIOLATION: the range is already held.
                raise RuntimeError(busy_message)
            raise ctypes.WinError(code)
        # Ownership transfers to the descriptor; os.close releases the lock.
        fd = msvcrt.open_osfhandle(handle, os.O_RDWR | os.O_BINARY | os.O_NOINHERIT)
    except BaseException:
        close(handle)
        raise
    try:
        os.set_inheritable(fd, False)
    except BaseException:
        os.close(fd)
        raise
    return fd
