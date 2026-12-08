"""Windows Job Object containment helpers (no external dependencies)."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import ExitStack
import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
from typing import Any

from .machines import ReapMachine, ReapState
from .process_guard import ExecResult, _MAX_CAPTURE_BYTES

_KILL_ON_JOB_CLOSE = 0x2000
_JOB_LIST_ATTRIBUTE = 0x0002000D
_HANDLE_LIST_ATTRIBUTE = 0x00020002
_CREATE_SUSPENDED = 0x00000004
_EXTENDED_STARTUPINFO_PRESENT = 0x00080000
_CREATE_UNICODE_ENVIRONMENT = 0x00000400
_CREATE_NO_WINDOW = 0x08000000
_STARTF_USESTDHANDLES = 0x00000100
_DUPLICATE_SAME_ACCESS = 0x00000002


class _BasicLimits(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class _IOCounters(ctypes.Structure):
    _fields_ = [
        (name, ctypes.c_uint64)
        for name in (
            "ReadOperationCount",
            "WriteOperationCount",
            "OtherOperationCount",
            "ReadTransferCount",
            "WriteTransferCount",
            "OtherTransferCount",
        )
    ]


class _ExtendedLimits(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _BasicLimits),
        ("IoInfo", _IOCounters),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


class _Accounting(ctypes.Structure):
    _fields_ = [
        (name, ctypes.c_int64)
        for name in ("TotalUserTime", "TotalKernelTime", "ThisPeriodTotalUserTime", "ThisPeriodTotalKernelTime")
    ] + [
        (name, wintypes.DWORD)
        for name in ("TotalPageFaultCount", "TotalProcesses", "ActiveProcesses", "TotalTerminatedProcesses")
    ]


class _StartupInfo(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD),
        ("lpReserved", wintypes.LPWSTR),
        ("lpDesktop", wintypes.LPWSTR),
        ("lpTitle", wintypes.LPWSTR),
        ("dwX", wintypes.DWORD),
        ("dwY", wintypes.DWORD),
        ("dwXSize", wintypes.DWORD),
        ("dwYSize", wintypes.DWORD),
        ("dwXCountChars", wintypes.DWORD),
        ("dwYCountChars", wintypes.DWORD),
        ("dwFillAttribute", wintypes.DWORD),
        ("dwFlags", wintypes.DWORD),
        ("wShowWindow", wintypes.WORD),
        ("cbReserved2", wintypes.WORD),
        ("lpReserved2", ctypes.POINTER(ctypes.c_byte)),
        ("hStdInput", wintypes.HANDLE),
        ("hStdOutput", wintypes.HANDLE),
        ("hStdError", wintypes.HANDLE),
    ]


class _StartupInfoEx(ctypes.Structure):
    _fields_ = [("StartupInfo", _StartupInfo), ("lpAttributeList", ctypes.c_void_p)]


class _ProcessInformation(ctypes.Structure):
    _fields_ = [
        ("hProcess", wintypes.HANDLE),
        ("hThread", wintypes.HANDLE),
        ("dwProcessId", wintypes.DWORD),
        ("dwThreadId", wintypes.DWORD),
    ]


class _WinAPI:
    def __init__(self) -> None:
        if os.name != "nt":
            raise RuntimeError("Windows Job containment requires native Windows")
        self.dll = getattr(ctypes, "WinDLL")("kernel32", use_last_error=True)
        h, d, p, b = wintypes.HANDLE, wintypes.DWORD, ctypes.c_void_p, wintypes.BOOL
        signatures = {
            "CreateJobObjectW": ([p, wintypes.LPCWSTR], h),
            "SetInformationJobObject": ([h, ctypes.c_int, p, d], b),
            "QueryInformationJobObject": ([h, ctypes.c_int, p, d, p], b),
            "TerminateJobObject": ([h, wintypes.UINT], b),
            "CloseHandle": ([h], b),
            "InitializeProcThreadAttributeList": ([p, d, d, ctypes.POINTER(ctypes.c_size_t)], b),
            "UpdateProcThreadAttribute": ([p, d, ctypes.c_size_t, p, ctypes.c_size_t, p, p], b),
            "DeleteProcThreadAttributeList": ([p], None),
            "CreateProcessW": (
                [
                    wintypes.LPCWSTR,
                    wintypes.LPWSTR,
                    p,
                    p,
                    b,
                    d,
                    p,
                    wintypes.LPCWSTR,
                    p,
                    ctypes.POINTER(_ProcessInformation),
                ],
                b,
            ),
            "ResumeThread": ([h], d),
            "WaitForSingleObject": ([h, d], d),
            "OpenProcess": ([d, b, d], h),
            "GetExitCodeProcess": ([h, ctypes.POINTER(d)], b),
            "IsProcessInJob": ([h, h, ctypes.POINTER(b)], b),
            "GetCurrentProcess": ([], h),
            "DuplicateHandle": ([h, h, h, ctypes.POINTER(h), d, b, d], b),
        }
        for name, (arguments, result) in signatures.items():
            fn = getattr(self.dll, name)
            fn.argtypes, fn.restype = arguments, result

    def check(self, result: Any, operation: str) -> None:
        if not result:
            error = getattr(ctypes, "get_last_error")()
            format_err = getattr(ctypes, "FormatError")(error)
            raise OSError(error, f"{operation}: {format_err}")

    def accounting(self, job: Any) -> _Accounting:
        accounting = _Accounting()
        self.check(
            self.dll.QueryInformationJobObject(
                job, 1, ctypes.byref(accounting), ctypes.sizeof(accounting), None
            ),
            "QueryInformationJobObject",
        )
        return accounting

    def process_ids(self, job: Any, deadline: float) -> list[int]:
        capacity = 16
        while time.monotonic() < deadline:
            # JOBOBJECT_BASIC_PROCESS_ID_LIST has two DWORD counts followed by ULONG_PTR IDs.
            header = 2 * ctypes.sizeof(wintypes.DWORD)
            buffer = ctypes.create_string_buffer(header + capacity * ctypes.sizeof(ctypes.c_size_t))
            ok = self.dll.QueryInformationJobObject(job, 3, buffer, ctypes.sizeof(buffer), None)
            assigned, returned = (wintypes.DWORD * 2).from_buffer(buffer)
            if ok and returned == assigned:
                return list((ctypes.c_size_t * returned).from_buffer(buffer, header))
            if not ok and getattr(ctypes, "get_last_error")() not in (122, 234):  # insufficient buffer or more data
                self.check(False, "QueryInformationJobObject(process IDs)")
            capacity = max(capacity * 2, assigned)
        raise TimeoutError("timed out enumerating Windows Job processes")


class NativeJob:
    """Own an unnamed kill-on-close Windows Job and a suspended child assigned atomically."""

    def __init__(
        self, argv: list[str], *, env: Mapping[str, str], cwd: str, stdout_fd: int, stderr_fd: int,
    ) -> None:
        if os.name != "nt":
            raise RuntimeError("native Windows required")
        if not argv or not argv[0] or any(type(arg) is not str or "\x00" in arg for arg in argv):
            raise ValueError("argv must contain a non-empty executable and NUL-free strings")
        entries = {}
        for name, value in env.items():
            if not name or "=" in name or "\x00" in name or "\x00" in value:
                raise ValueError("invalid Windows environment entry")
            entries[name.upper()] = value
        env_block = ctypes.create_unicode_buffer("\x00".join(f"{k}={entries[k]}" for k in sorted(entries)) + "\x00")
        if not Path(argv[0]).is_absolute():
            resolved = shutil.which(argv[0], path=entries.get("PATH", ""))
            if resolved is None:
                raise FileNotFoundError(argv[0])
            argv = [resolved, *argv[1:]]
        batch_script = Path(argv[0]).suffix.lower() in (".cmd", ".bat")
        if batch_script:
            comspec = os.environ.get("COMSPEC") or shutil.which("cmd.exe")
            if not comspec:
                raise FileNotFoundError("Windows cmd.exe not found")
            argv = [str(Path(comspec).resolve()), "/d", "/s", "/c", *argv]
        import msvcrt

        api = self.api = _WinAPI()
        dll = api.dll
        self.job: Any = None
        self.process = _ProcessInformation()
        attributes = None
        initialized = False
        handles: list[Any] = []
        process_possibly_created = False
        try:
            self.job = dll.CreateJobObjectW(None, None)
            api.check(self.job, "CreateJobObjectW")
            limits = _ExtendedLimits()
            limits.BasicLimitInformation.LimitFlags = _KILL_ON_JOB_CLOSE
            api.check(
                dll.SetInformationJobObject(self.job, 9, ctypes.byref(limits), ctypes.sizeof(limits)),
                "SetInformationJobObject",
            )
            current = dll.GetCurrentProcess()
            with open(os.devnull, "rb") as null:
                for fd in (null.fileno(), stdout_fd, stderr_fd):
                    source = wintypes.HANDLE(getattr(msvcrt, "get_osfhandle")(fd))
                    duplicate = wintypes.HANDLE()
                    api.check(
                        dll.DuplicateHandle(
                            current, source, current, ctypes.byref(duplicate), 0, True, _DUPLICATE_SAME_ACCESS
                        ),
                        "DuplicateHandle",
                    )
                    handles.append(duplicate)
                size = ctypes.c_size_t()
                dll.InitializeProcThreadAttributeList(None, 2, 0, ctypes.byref(size))
                if not size.value:
                    api.check(False, "InitializeProcThreadAttributeList(size)")
                attributes = ctypes.create_string_buffer(size.value)
                api.check(
                    dll.InitializeProcThreadAttributeList(attributes, 2, 0, ctypes.byref(size)),
                    "InitializeProcThreadAttributeList",
                )
                initialized = True
                jobs = (wintypes.HANDLE * 1)(self.job)
                inherited = (wintypes.HANDLE * len(handles))(*(item.value for item in handles))
                api.check(
                    dll.UpdateProcThreadAttribute(
                        attributes, 0, _JOB_LIST_ATTRIBUTE, ctypes.byref(jobs), ctypes.sizeof(jobs), None, None
                    ),
                    "JOB_LIST",
                )
                api.check(
                    dll.UpdateProcThreadAttribute(
                        attributes,
                        0,
                        _HANDLE_LIST_ATTRIBUTE,
                        ctypes.byref(inherited),
                        ctypes.sizeof(inherited),
                        None,
                        None,
                    ),
                    "HANDLE_LIST",
                )
                startup = _StartupInfoEx()
                startup.StartupInfo.cb = ctypes.sizeof(startup)
                startup.StartupInfo.dwFlags = _STARTF_USESTDHANDLES
                startup.StartupInfo.hStdInput, startup.StartupInfo.hStdOutput, startup.StartupInfo.hStdError = handles
                startup.lpAttributeList = ctypes.cast(attributes, ctypes.c_void_p)
                if Path(argv[0]).name.lower() in ("cmd.exe", "cmd") and argv[1:4] == ["/d", "/s", "/c"]:
                    inner = argv[4] if len(argv) == 5 and not batch_script else subprocess.list2cmdline(argv[4:])
                    cmdline = f'"{argv[0]}" /d /s /c "{inner}"'
                else:
                    cmdline = subprocess.list2cmdline(argv)
                command = ctypes.create_unicode_buffer(cmdline)
                process_possibly_created = True
                created = dll.CreateProcessW(
                    argv[0],
                    command,
                    None,
                    None,
                    True,
                    _CREATE_SUSPENDED | _EXTENDED_STARTUPINFO_PRESENT | _CREATE_NO_WINDOW | _CREATE_UNICODE_ENVIRONMENT,
                    env_block,
                    cwd,
                    ctypes.byref(startup),
                    ctypes.byref(self.process),
                )
                if not created:
                    process_possibly_created = False
                api.check(created, "CreateProcessW")
            assigned = wintypes.BOOL()
            api.check(dll.IsProcessInJob(self.process.hProcess, self.job, ctypes.byref(assigned)), "IsProcessInJob")
            if not assigned.value:
                raise RuntimeError("native child was not assigned to its Job")
        except BaseException as exc:
            try:
                if not process_possibly_created:
                    setattr(exc, "_native_precreation_failure", True)
            except BaseException:
                pass
            self.close()
            raise
        finally:
            if initialized:
                dll.DeleteProcThreadAttributeList(attributes)
            for handle in handles:
                dll.CloseHandle(handle)

    def resume(self) -> None:
        result = self.api.dll.ResumeThread(self.process.hThread)
        if result == 0xFFFFFFFF:
            self.api.check(False, "ResumeThread")
        if result != 1:
            raise RuntimeError("unexpected suspend count")

    def running(self) -> bool:
        result = self.api.dll.WaitForSingleObject(self.process.hProcess, 0)
        if result == 258:
            return True
        if result == 0:
            return False
        self.api.check(False, "WaitForSingleObject")
        return False

    def exit_code(self) -> int:
        code = wintypes.DWORD()
        self.api.check(self.api.dll.GetExitCodeProcess(self.process.hProcess, ctypes.byref(code)), "GetExitCodeProcess")
        return int(code.value)

    def cleanup(self, deadline: float) -> bool:
        if not self.job:
            return False
        api, dll = self.api, self.api.dll
        with ExitStack() as stack:
            handles = [self.process.hProcess]
            total_before = api.accounting(self.job).TotalProcesses
            complete = True
            try:
                for pid in api.process_ids(self.job, deadline):
                    handle = dll.OpenProcess(0x00101000, False, pid)  # SYNCHRONIZE | QUERY_LIMITED_INFORMATION
                    if not handle:
                        if getattr(ctypes, "get_last_error")() != 87:  # PID already gone
                            complete = False
                        continue
                    stack.callback(dll.CloseHandle, handle)
                    member = wintypes.BOOL()
                    if not dll.IsProcessInJob(handle, self.job, ctypes.byref(member)):
                        complete = False
                    elif member.value:
                        handles.append(handle)
            finally:
                api.check(dll.TerminateJobObject(self.job, 1), "TerminateJobObject")
            # TerminateJobObject may return before the processes release inherited handles.
            for handle in handles:
                remaining_ms = max(0, int(1000 * (deadline - time.monotonic())))
                if dll.WaitForSingleObject(handle, remaining_ms) != 0:
                    return False
            final = api.accounting(self.job)
            return complete and final.ActiveProcesses == 0 and final.TotalProcesses == total_before

    def close(self) -> None:
        for handle in (self.process.hThread, self.process.hProcess, self.job):
            if handle:
                self.api.dll.CloseHandle(handle)
        self.process = _ProcessInformation()
        self.job = None


def run_windows_supervised(
    argv: list[str],
    *,
    cwd: str,
    env: Mapping[str, str],
    timeout_seconds: float | None,
    cancel_check: Callable[[], bool] | None,
) -> ExecResult:
    started = time.monotonic()
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        job = NativeJob(argv, env=env, cwd=cwd, stdout_fd=stdout.fileno(), stderr_fd=stderr.fileno())
        reap_state: ReapState = ReapMachine.transition("not_spawned", "spawned")
        timed_out = False
        cancelled = False
        deadline = None if timeout_seconds is None else started + timeout_seconds
        try:
            job.resume()
            while job.running():
                if cancel_check is not None and cancel_check():
                    cancelled = True
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    timed_out = True
                    break
                time.sleep(0.015)
            rc = -9 if (timed_out or cancelled) else job.exit_code()
            reaped = job.cleanup(time.monotonic() + 5.0)
            reap_state = ReapMachine.transition(reap_state, "reap_confirmed", verified_receipt=reaped)
        finally:
            job.close()
        stdout.seek(0)
        stderr.seek(0)
        return ExecResult(
            returncode=rc,
            stdout=stdout.read(_MAX_CAPTURE_BYTES).decode("utf-8", errors="replace"),
            stderr=stderr.read(_MAX_CAPTURE_BYTES).decode("utf-8", errors="replace"),
            duration_seconds=time.monotonic() - started,
            timed_out=timed_out,
            cancelled=cancelled,
            reaped=(reap_state == "reaped"),
            reap_state=reap_state,
        )


__all__ = ["NativeJob", "run_windows_supervised"]
