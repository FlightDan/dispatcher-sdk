"""Windows exclusive handle helpers for `.AgentAppinfo` workspace marker locking."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import json
from pathlib import Path
import time
from typing import Any

from .errors import WorkspaceBusyError

_MAX_MARKER_BYTES = 65_536


def _win_open_exclusive(marker_path: Path) -> tuple[Any, Any] | None:
    import ctypes
    from ctypes import wintypes

    kernel32 = getattr(ctypes, "WinDLL")("kernel32", use_last_error=True)
    kernel32.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    kernel32.CreateFileW.restype = wintypes.HANDLE
    kernel32.GetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.c_void_p]
    kernel32.GetFileInformationByHandle.restype = wintypes.BOOL
    kernel32.ReadFile.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p]
    kernel32.ReadFile.restype = wintypes.BOOL
    kernel32.SetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    kernel32.SetFileInformationByHandle.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = kernel32.CreateFileW(
        str(marker_path),
        0x80000000 | 0x00010000,  # GENERIC_READ | DELETE
        0,  # dwShareMode = 0 (exclusive)
        None,
        3,  # OPEN_EXISTING
        0x00200000,  # FILE_FLAG_OPEN_REPARSE_POINT
        None,
    )
    invalid = ctypes.c_void_p(-1).value
    if not handle or handle == invalid:
        get_last_error = getattr(ctypes, "get_last_error", None)
        err = get_last_error() if get_last_error is not None else 0
        if err == 2:  # ERROR_FILE_NOT_FOUND
            return None
        if err in (5, 32):  # ERROR_ACCESS_DENIED (delete pending) / ERROR_SHARING_VIOLATION
            return (kernel32, None)
        raise WorkspaceBusyError(f"cannot inspect workspace marker {marker_path}: winerror={err}")
    return (kernel32, handle)


def _win_read_and_check_handle(kernel32: Any, handle: Any, marker_path: Path) -> bytes:
    import ctypes
    from ctypes import wintypes

    class _BY_HANDLE_INFO(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD),
            ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME),
            ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD),
            ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD),
            ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD),
            ("nFileIndexLow", wintypes.DWORD),
        ]

    info = _BY_HANDLE_INFO()
    if not kernel32.GetFileInformationByHandle(handle, ctypes.byref(info)):
        raise WorkspaceBusyError(f"cannot stat workspace marker {marker_path}")
    if info.dwFileAttributes & 0x400:  # FILE_ATTRIBUTE_REPARSE_POINT
        raise WorkspaceBusyError(f"invalid workspace marker file {marker_path}")
    buf = ctypes.create_string_buffer(_MAX_MARKER_BYTES + 1)
    read_n = wintypes.DWORD(0)
    if not kernel32.ReadFile(handle, buf, _MAX_MARKER_BYTES + 1, ctypes.byref(read_n), None):
        raise WorkspaceBusyError(f"cannot read workspace marker {marker_path}")
    return buf.raw[: read_n.value]


def _win_delete_by_handle(kernel32: Any, handle: Any) -> None:
    import ctypes

    class _FILE_DISPOSITION_INFO(ctypes.Structure):
        _fields_ = [("DeleteFile", ctypes.c_ubyte)]

    disp = _FILE_DISPOSITION_INFO(1)
    if not kernel32.SetFileInformationByHandle(handle, 4, ctypes.byref(disp), ctypes.sizeof(disp)):
        raise WorkspaceBusyError("failed reclaiming stale `.AgentAppinfo` via SetFileInformationByHandle")


def _win_release_marker(marker_path: Path, payload: Mapping[str, Any]) -> None:
    for _ in range(16):
        opened = _win_open_exclusive(marker_path)
        if opened is None:
            return
        kernel32, handle = opened
        if handle is None:
            time.sleep(0.005)
            continue
        try:
            raw = _win_read_and_check_handle(kernel32, handle, marker_path)
            try:
                current = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                current = None
            if (
                isinstance(current, dict)
                and current.get("invocation_id") == payload["invocation_id"]
                and current.get("attempt") == payload["attempt"]
                and current.get("fence") == payload["fence"]
            ):
                _win_delete_by_handle(kernel32, handle)
            return
        finally:
            kernel32.CloseHandle(handle)


def _win_try_reclaim(
    marker: Path,
    ws_canon: Path,
    payload: Mapping[str, Any],
    unrecovered_check: Callable[[str, str], bool] | None,
    assert_reclaimable: Callable[[dict[str, Any], Path, Mapping[str, Any], Callable[[str, str], bool] | None], None],
) -> None:
    opened = _win_open_exclusive(marker)
    if opened is None:
        return
    kernel32, handle = opened
    if handle is None:
        time.sleep(0.005)
        return
    try:
        raw = _win_read_and_check_handle(kernel32, handle, marker)
        if len(raw) > _MAX_MARKER_BYTES:
            raise WorkspaceBusyError(f"invalid workspace marker file {marker}")
        if len(raw) == 0:
            try:
                mtime = marker.lstat().st_mtime
            except OSError:
                mtime = 0.0
            if (time.time() - mtime) < 2.0:
                time.sleep(0.005)
                return
            raise WorkspaceBusyError(f"workspace {ws_canon} holds unreadable `.AgentAppinfo` marker")
        try:
            existing = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            existing = None
        if not isinstance(existing, dict):
            raise WorkspaceBusyError(f"workspace {ws_canon} holds unreadable `.AgentAppinfo` marker")
        assert_reclaimable(existing, ws_canon, payload, unrecovered_check)
        _win_delete_by_handle(kernel32, handle)
    finally:
        kernel32.CloseHandle(handle)


__all__ = ["_win_release_marker", "_win_try_reclaim"]
