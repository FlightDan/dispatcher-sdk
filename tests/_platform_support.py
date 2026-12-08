"""Native launch and process observation helpers for integration tests."""

import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import sys

import pytest


def executable_python_script(path: Path) -> Path:
    if os.name != "nt":
        path.chmod(0o755)
        return path
    launcher = path.with_suffix(".cmd")
    launcher.write_text(f'@"{sys.executable}" "{path}" %*\n', encoding="utf-8")
    return launcher


def assert_process_exited(pid: int) -> None:
    if os.name != "nt":
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
        return
    dll = ctypes.WinDLL("kernel32", use_last_error=True)
    dll.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    dll.OpenProcess.restype = wintypes.HANDLE
    dll.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    dll.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = dll.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
    if not handle:
        assert ctypes.get_last_error() == 87  # ERROR_INVALID_PARAMETER for an absent PID
        return
    try:
        assert dll.WaitForSingleObject(handle, 0) == 0
    finally:
        dll.CloseHandle(handle)
