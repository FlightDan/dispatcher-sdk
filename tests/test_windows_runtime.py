"""Native Windows integration tests; skips never count as Win32 verification."""
from __future__ import annotations

import ctypes
from ctypes import wintypes
import json
import os
from pathlib import Path
from types import SimpleNamespace
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from tests._acceptance_evidence import retained_directory

from dispatcher_sdk.execution_kernel import ExecutionCommandV2, Kernel, RetryPolicy, SQLiteKernel, ScriptSpec, script_handler
from dispatcher_sdk.execution_kernel import _windows_runtime as windows_runtime
from dispatcher_sdk.execution_kernel._windows_runtime import invoke_windows_handler, _WinAPI, _ExtendedLimits
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, DeadlineConstraint, sample_clock


def _echo(payload, context):
    receipt = context.effects.execute_once("receipt", "test", payload, lambda: {"saved": payload})
    return {"receipt": receipt, "durability": context.effects._kernel.durability}


def _publish_pid(path, pid):
    path = Path(path)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(str(pid), encoding="ascii")
    os.replace(temporary, path)


def _read_pid(path):
    try:
        pid = int(Path(path).read_text(encoding="ascii"))
    except (FileNotFoundError, PermissionError, ValueError):
        # Windows can briefly deny a PID-file open while another process
        # inspects it. The caller's existing deadline still bounds this wait.
        return None
    return pid if pid > 0 else None


def _wait_pid(path, timeout=30):
    deadline = time.monotonic() + timeout
    while True:
        pid = _read_pid(path)
        if pid is not None:
            return pid
        if time.monotonic() >= deadline:
            raise TimeoutError(f"fixture did not publish a valid child PID: {path}")
        time.sleep(.01)


def _test_import_path():
    # Discovery imports this file as test_windows_runtime; package execution
    # uses tests.test_windows_runtime. Support both, and direct file execution.
    return [str(Path(__file__).resolve().parent), *sys.path]


_TEST_MODULE = __name__ if __name__ != "__main__" else "test_windows_runtime"


def _tree(payload, context):
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"],
                             creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    if payload.get("pidfile"):
        _publish_pid(payload["pidfile"], child.pid)
    if payload.get("block"):
        while True:
            time.sleep(.01)
    return {"child_pid": child.pid}


_tree.__execution_kernel_revision__ = "windows-test-tree-v1"


def _abrupt(payload, context):
    print("windows-worker-diagnostic", file=sys.stderr, flush=True)
    os._exit(23)


def _stream_failure(payload, context):
    sys.stdout.write("pythonw-stdout\n")
    sys.stderr.write("pythonw-stderr\n")
    raise RuntimeError("intentional stream probe")


def _final_flush_gate(payload, context):
    root = Path(payload["root"])
    close = context.close

    def flush():
        while not (root / "release-flush").exists():
            if not context.budget.remaining_work_seconds:
                raise TimeoutError("original worker budget expired before flush release")
            time.sleep(.01)
        receipt = close()
        (root / "flushed").write_text(str(os.getpid()), encoding="ascii")
        return receipt

    context.close = flush
    return {"worker_pid": os.getpid()}


def _venv_flush_host(directory):
    root = Path(directory)
    stopped = windows_runtime.WindowsProcessHandle.stop_descendants
    launcher = []

    def release_after_descendant_stop(handle, until):
        quiet = stopped(handle, until)
        (root / "release-flush").touch()
        return quiet

    with SQLiteKernel(root / "venv.db") as kernel:
        command = _command({"root": str(root)})
        kernel.submit(command)
        lease = kernel.claim_and_start("venv")
        kernel.prepare_execution_budget(lease)
        with patch.object(windows_runtime.WindowsProcessHandle, "stop_descendants", release_after_descendant_stop):
            outcome = invoke_windows_handler(db_path=str(kernel.db_path), handler=_final_flush_gate,
                command=command, lease=lease, now=None, start_timeout=30,
                on_started=lambda handle: launcher.append(handle.pid) or True)
    evidence = {"outcome": outcome, "launcher_pid": launcher[0], "interpreter": sys.executable,
                "sdk_import": windows_runtime.__file__, "flushed_pid": _read_pid(root / "flushed"),
                "host_pid": os.getpid()}
    (root / "venv-outcome.json").write_text(json.dumps(evidence), encoding="utf-8")


def _no_console_host(directory):
    # Remove OS standard handles before worker creation, even if the test
    # runner supplied redirected streams to this pythonw host.
    api = ctypes.WinDLL("kernel32", use_last_error=True)
    api.SetStdHandle.argtypes = [wintypes.DWORD, wintypes.HANDLE]
    api.SetStdHandle.restype = wintypes.BOOL
    for identifier in (-10, -11, -12):
        if not api.SetStdHandle(identifier, None):
            raise ctypes.WinError(ctypes.get_last_error())
    path = Path(directory) / "no-console.db"
    with SQLiteKernel(path) as kernel:
        command = _command({})
        kernel.submit(command)
        lease = kernel.claim_and_start("no-console")
        kernel.prepare_execution_budget(lease)
        outcome = invoke_windows_handler(db_path=str(path), handler=_stream_failure,
            command=command, lease=lease, now=None, start_timeout=20)
    (Path(directory) / "no-console-outcome.json").write_text(json.dumps(outcome), encoding="utf-8")


def _restore_handler(marker):
    api = _WinAPI()
    assigned = wintypes.BOOL()
    api.check(api.dll.IsProcessInJob(wintypes.HANDLE(-1), None, ctypes.byref(assigned)), "IsProcessInJob")
    Path(marker).write_text(str(bool(assigned.value)), encoding="ascii")
    return _echo


class _RestoredHandler:
    def __init__(self, marker):
        self.marker = marker

    def __reduce__(self):
        return _restore_handler, (self.marker,)


def _command(payload, timeout=20):
    return ExecutionCommandV2(execution_id="windows-test", idempotency_key="windows-test",
        registry_revision="windows-test", correlation_id="windows-test", causation_id=None,
        handler_id="test", handler_contract_version=1, retry_policy=RetryPolicy(max_attempts=2),
        timeout_seconds=timeout, payload=payload)


def _host_death(directory):
    path = Path(directory) / "host.db"
    with SQLiteKernel(path) as kernel:
        command = _command({"pidfile": str(Path(directory) / "child.pid"), "block": True}, 60)
        kernel.submit(command)
        lease = kernel.claim_and_start("host")
        kernel.prepare_execution_budget(lease)
        thread = threading.Thread(target=invoke_windows_handler, kwargs=dict(db_path=str(path),
            handler=_tree, command=command, lease=lease, now=None, start_timeout=30))
        thread.start()
        _wait_pid(Path(directory) / "child.pid")
        os._exit(0)


def _incompatible_outer_job(directory):
    api = _WinAPI()
    job = api.dll.CreateJobObjectW(None, None)
    api.check(job, "CreateJobObjectW(test outer)")
    limits = _ExtendedLimits()
    limits.BasicLimitInformation.LimitFlags = 0x8  # ACTIVE_PROCESS limit.
    limits.BasicLimitInformation.ActiveProcessLimit = 1
    api.check(api.dll.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits)),
              "SetInformationJobObject(test outer)")
    assign = api.dll.AssignProcessToJobObject
    assign.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    assign.restype = wintypes.BOOL
    api.check(assign(job, wintypes.HANDLE(-1)), "AssignProcessToJobObject(test host)")
    path = Path(directory) / "outer.db"
    marker = Path(directory) / "must-not-unpickle"
    try:
        with SQLiteKernel(path) as kernel:
            command = _command({})
            kernel.submit(command)
            lease = kernel.claim_and_start("outer")
            kernel.prepare_execution_budget(lease)
            try:
                invoke_windows_handler(db_path=str(path), handler=_RestoredHandler(str(marker)),
                    command=command, lease=lease, now=None, start_timeout=5)
            except OSError:
                if marker.exists():
                    raise AssertionError("user code executed outside the requested Job")
            else:
                raise AssertionError("outer active-process limit must prevent worker creation")
    finally:
        api.dll.CloseHandle(job)


def _pid_alive(pid):
    api = ctypes.WinDLL("kernel32", use_last_error=True)
    api.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    api.OpenProcess.restype = wintypes.HANDLE
    api.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    api.WaitForSingleObject.restype = wintypes.DWORD
    api.CloseHandle.argtypes = [wintypes.HANDLE]
    process = api.OpenProcess(0x00100000, False, pid)
    if not process:
        error = ctypes.get_last_error()
        if error == 87:  # ERROR_INVALID_PARAMETER: no such process.
            return False
        raise ctypes.WinError(error)
    try:
        result = api.WaitForSingleObject(process, 0)
        if result == 0:  # WAIT_OBJECT_0: acquired process handle is signaled.
            return False
        if result == 258:  # WAIT_TIMEOUT: acquired process is still active.
            return True
        if result == 0xFFFFFFFF:  # WAIT_FAILED cannot establish exit.
            raise ctypes.WinError(ctypes.get_last_error())
        raise RuntimeError(f"unexpected process wait result: {result}")
    finally:
        api.CloseHandle(process)


class UnsupportedWindowsBackendTests(unittest.TestCase):
    @unittest.skipIf(os.name == "nt", "non-Windows refusal path")
    def test_native_windows_is_required(self):
        with self.assertRaisesRegex(RuntimeError, "native Windows"):
            _WinAPI()


class WindowsDescendantContainmentTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "nt", "requires real native Windows Job Objects")
    def test_actual_exited_job_descendant_accepts_native_termination_error(self):
        root = retained_directory("sdk-windows-descendant-exit-race-")
        ready, parent_ready = root / "ready", root / "parent-ready"
        child = root / "child.py"
        child.write_text(
            "import os,sys,time\nfrom pathlib import Path\n"
            "ready=Path(sys.argv[1])\n"
            "ready.write_text(str(os.getpid()),encoding='ascii')\n"
            "while True: time.sleep(.002)\n", encoding="utf-8")
        parent = ("import os,subprocess,sys,time; from pathlib import Path; "
                  "Path(sys.argv[1]).write_text(str(os.getpid()),encoding='ascii'); "
                  "subprocess.Popen([sys._base_executable,*sys.argv[2:]]); time.sleep(30)")
        api = _WinAPI()
        job, info = windows_runtime._create_suspended(api,
            [sys.executable, "-c", parent, str(parent_ready), str(child), str(ready)])
        handle = windows_runtime.WindowsProcessHandle(api, job, info)
        evidence = {"test": self.id(), "python": sys.executable, "termination_calls": []}
        try:
            handle.resume()
            ready_deadline = time.monotonic() + 5
            descendant_pid, parent_pid = _read_pid(ready), _read_pid(parent_ready)
            while (descendant_pid is None or parent_pid is None) and time.monotonic() < ready_deadline:
                time.sleep(.01)
                descendant_pid, parent_pid = _read_pid(ready), _read_pid(parent_ready)
            self.assertIsNotNone(descendant_pid, "native descendant never reached its release gate")
            self.assertIsNotNone(parent_pid, "native parent never published its interpreter PID")
            evidence["launcher_pid"] = handle.pid
            evidence["parent_pid"] = parent_pid
            handle.preserve_worker(evidence["parent_pid"])
            evidence["descendant_pid"] = descendant_pid
            deadline = time.monotonic() + 1
            terminate = api.dll.TerminateProcess
            process_id = api.dll.GetProcessId
            process_id.argtypes, process_id.restype = [wintypes.HANDLE], wintypes.DWORD
            evidence["other_descendants"] = []

            def exit_before_termination(process, code):
                # The real stop loop has already observed this acquired handle
                # alive. A real native stop forces the exit race on that handle.
                pid = process_id(process)
                if pid != descendant_pid:
                    result = terminate(process, code)
                    error = ctypes.get_last_error()
                    evidence["other_descendants"].append({"pid": pid, "result": bool(result), "error": error})
                    ctypes.set_last_error(error)
                    return result
                call = {"handle": int(process), "pid": pid, "started_at": time.monotonic(),
                        "deadline": deadline}
                evidence["termination_calls"].append(call)
                first = terminate(process, 0)
                first_error = ctypes.get_last_error()
                call.update(first_termination=bool(first), first_error=first_error)
                self.assertTrue(first, call)
                wait = api.dll.WaitForSingleObject(process,
                    max(0, int((deadline - time.monotonic()) * 1000)))
                call.update(wait_result=wait, wait_finished_at=time.monotonic())
                self.assertEqual(wait, windows_runtime._WAIT_OBJECT_0, call)
                result = terminate(process, code)
                error = ctypes.get_last_error()
                call.update(result=bool(result), error=error)
                ctypes.set_last_error(error)
                return result

            with patch.object(api.dll, "TerminateProcess", side_effect=exit_before_termination):
                evidence["contained"] = handle.stop_descendants(deadline)
            self.assertTrue(evidence["contained"])
            self.assertEqual(len(evidence["termination_calls"]), 1)
            call = evidence["termination_calls"][0]
            self.assertIs(call["result"], False)
            self.assertEqual(call["error"], 5)
        finally:
            try:
                handle.close()
                evidence["job_closed"] = True
            finally:
                (root / "evidence.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
                print("windows_descendant_exit_race_evidence=" + str(root / "evidence.json"), flush=True)

    def test_termination_error_requires_signalled_original_handle(self):
        for termination_error, subsequent_wait, recovered in (
                (5, 0, True), (5, 258, False), (5, 0xFFFFFFFF, False),
                (5, 1, False), (6, 0, False)):
            with self.subTest(error=termination_error, wait=subsequent_wait):
                opened, waits, closed = [], [], []
                native_error = [termination_error]
                members = [7, 8]

                def open_process(rights, inherit, pid):
                    opened.append(pid)
                    return 108

                def membership(process, job, assigned):
                    assigned._obj.value = True
                    return True

                def wait(process, milliseconds):
                    waits.append((process, milliseconds))
                    if len(waits) == 1:
                        return 258
                    native_error[0] = 87
                    if subsequent_wait == 0:
                        members.remove(8)
                    elif subsequent_wait == 258 and milliseconds > 0:
                        # Model an API timeout that does not by itself end the
                        # cleanup window; the same acquired handle is polled.
                        time.sleep(milliseconds / 1000)
                    return subsequent_wait

                def check(result, operation):
                    if not result:
                        raise OSError(native_error[0], operation)

                api = SimpleNamespace(dll=SimpleNamespace(OpenProcess=open_process,
                    IsProcessInJob=membership, WaitForSingleObject=wait,
                    TerminateProcess=lambda process, code: False, CloseHandle=closed.append),
                    process_ids=lambda job: tuple(members),
                    check=check)
                handle = windows_runtime.WindowsProcessHandle(api, 99,
                    SimpleNamespace(dwProcessId=7, hProcess=107, hThread=None))
                with patch.object(ctypes, "get_last_error", side_effect=lambda: native_error[0], create=True), \
                        patch.object(ctypes, "FormatError", side_effect=lambda code: f"native error {code}", create=True):
                    deadline = time.monotonic() + .06
                    if recovered:
                        self.assertTrue(handle.stop_descendants(deadline))
                    else:
                        expected_type = (RuntimeError if termination_error == 5 and subsequent_wait == 1
                                         else OSError)
                        with self.assertRaises(expected_type) as caught:
                            handle.stop_descendants(deadline)
                        expected_error = (87 if termination_error == 5 and subsequent_wait == 0xFFFFFFFF
                                          else termination_error)
                        if isinstance(caught.exception, OSError):
                            self.assertEqual(caught.exception.errno, expected_error)
                        if isinstance(caught.exception, OSError) and expected_error == termination_error:
                            self.assertIn(f"native error {termination_error}", str(caught.exception))
                self.assertEqual(opened, [8])
                self.assertEqual(waits[0], (108, 0))
                self.assertTrue(all(process == 108 for process, _ in waits))
                if termination_error == 5:
                    self.assertGreater(len(waits), 1)
                    self.assertTrue(all(0 < duration <= 10 for _, duration in waits[1:]))
                    if subsequent_wait == 258:
                        self.assertGreater(len(waits), 2)
                else:
                    self.assertEqual(len(waits), 1)
                self.assertEqual(closed, [108])

    def test_pending_termination_access_denied_waits_on_same_acquired_handle(self):
        opened, waits, terminated, closed = [], [], [], []
        members = [7, 8]
        native_error = [0]

        def open_process(rights, inherit, pid):
            handle = 108 + len(opened)
            opened.append((pid, handle))
            return handle

        def membership(process, job, assigned):
            assigned._obj.value = True
            return True

        def wait(process, milliseconds):
            waits.append((process, milliseconds))
            if process in (108, 109) and milliseconds == 0:
                return 258
            self.assertEqual(process, 109)
            if sum(waited_process == 109 and duration > 0 for waited_process, duration in waits) == 1:
                return 258
            members.remove(8)
            return 0

        def terminate(process, code):
            terminated.append(process)
            if process == 108:
                native_error[0] = 122  # Success leaves the previous error unspecified.
                return True
            native_error[0] = 5
            return False

        def check(result, operation):
            if not result:
                raise OSError(native_error[0], operation)

        api = SimpleNamespace(dll=SimpleNamespace(OpenProcess=open_process,
            IsProcessInJob=membership, WaitForSingleObject=wait,
            TerminateProcess=terminate, CloseHandle=closed.append),
            process_ids=lambda job: tuple(members), check=check)
        handle = windows_runtime.WindowsProcessHandle(api, 99,
            SimpleNamespace(dwProcessId=7, hProcess=107, hThread=None))
        with patch.object(ctypes, "get_last_error", side_effect=lambda: native_error[0], create=True):
            self.assertTrue(handle.stop_descendants(time.monotonic() + 1))

        self.assertEqual(opened, [(8, 108), (8, 109)])
        self.assertEqual(terminated, [108, 109])
        self.assertEqual([process for process, _ in waits], [108, 109, 109, 109])
        self.assertEqual(waits[0][1], 0)
        self.assertEqual(waits[1][1], 0)
        self.assertTrue(all(0 < duration <= 10 for _, duration in waits[2:]))
        self.assertEqual(closed, [108, 109])

    def test_redirector_worker_handle_survives_flush_and_does_not_preserve_reused_pid(self):
        opened, killed, closed = [], [], []
        members = [7, 8, 9]
        replaced = [False]

        class DLL:
            def OpenProcess(self, rights, inherit, pid):
                opened.append(pid)
                return pid + (200 if replaced[0] else 100)

            def IsProcessInJob(self, process, job, assigned):
                assigned._obj.value = True
                return True

            def WaitForSingleObject(self, process, milliseconds):
                return 0 if process == 108 and replaced[0] else 258

            def TerminateProcess(self, process, code):
                killed.append(process)
                members.remove(process % 100)
                return True

            def CloseHandle(self, process):
                closed.append(process)
                return True

        api = SimpleNamespace(dll=DLL(), process_ids=lambda job: tuple(members),
                              check=lambda result, operation: self.assertTrue(result, operation))
        handle = windows_runtime.WindowsProcessHandle(api, 99,
            SimpleNamespace(dwProcessId=7, hProcess=107, hThread=None))
        handle.preserve_worker(8)
        self.assertTrue(handle.stop_descendants(time.monotonic() + 1))
        self.assertEqual(killed, [109], "actual interpreter was killed before its final flush")
        replaced[0] = True
        self.assertTrue(handle.stop_descendants(time.monotonic() + 1))
        self.assertEqual(killed, [109, 208], "a recycled worker PID inherited flush protection")
        self.assertEqual(opened, [8, 9, 8])
        handle._contained = True
        handle.close()
        self.assertEqual(closed, [109, 208, 108, 107, 99])

    def test_ready_worker_outside_job_is_rejected_and_acquired_handle_is_closed(self):
        closed = []

        def membership(process, job, assigned):
            assigned._obj.value = False
            return True

        api = SimpleNamespace(dll=SimpleNamespace(OpenProcess=lambda *args: 108,
            IsProcessInJob=membership, CloseHandle=closed.append),
            check=lambda result, operation: self.assertTrue(result, operation))
        handle = windows_runtime.WindowsProcessHandle(api, 99,
            SimpleNamespace(dwProcessId=7, hProcess=107, hThread=None))
        with self.assertRaisesRegex(RuntimeError, "outside its containment Job"):
            handle.preserve_worker(8)
        self.assertEqual(closed, [108])
        self.assertIsNone(handle._worker_process)

    def test_job_member_handles_are_verified_and_original_worker_is_preserved(self):
        opened, killed, closed = [], [], []
        members = [[7, 8, 9], [7, 10], [7], [7]]

        class API:
            def process_ids(self, job):
                return tuple(members.pop(0) if len(members) > 1 else members[0])

            def check(self, result, operation):
                if not result:
                    raise OSError(operation)

        class DLL:
            def OpenProcess(self, rights, inherit, pid):
                opened.append(pid)
                return pid + 100

            def IsProcessInJob(self, handle, job, assigned):
                # PID 9 was reused outside this Job before handle acquisition.
                assigned._obj.value = handle != 109
                return True

            def WaitForSingleObject(self, handle, milliseconds):
                return 258

            def TerminateProcess(self, handle, code):
                killed.append(handle)
                return True

            def CloseHandle(self, handle):
                closed.append(handle)
                return True

        api = API()
        api.dll = DLL()
        handle = windows_runtime.WindowsProcessHandle(api, 99,
            SimpleNamespace(dwProcessId=7, hProcess=107, hThread=None))
        self.assertTrue(handle.stop_descendants(time.monotonic() + 1))
        self.assertEqual([8, 9, 10], opened)
        self.assertEqual([108, 110], killed)
        self.assertEqual([108, 109, 110], closed)

    def test_job_enumeration_is_bounded_before_large_allocation(self):
        api = _WinAPI.__new__(_WinAPI)

        def query(job, information_class, listing, size, returned):
            listing._obj.assigned = windows_runtime._MAX_JOB_PROCESSES + 1
            return False

        api.dll = SimpleNamespace(QueryInformationJobObject=query)
        with patch.object(ctypes, "get_last_error", return_value=234, create=True):
            with self.assertRaisesRegex(RuntimeError, "bounded enumeration"):
                api.process_ids(99)


class WindowsPublicationRaceTests(unittest.TestCase):
    def test_directory_cleanup_preserves_primary_error(self):
        for failed_read in (False, True, "malformed", "runtime_failure", "multiple_cleanup"):
            with self.subTest(failed_read=failed_read), tempfile.TemporaryDirectory() as directory:
                root = Path(directory) / "worker"
                root.mkdir()
                original = PermissionError(13, "original publication read denial", "returned.json")
                if failed_read in ("malformed", "multiple_cleanup"):
                    original = json.JSONDecodeError("original malformed publication", "{", 1)
                elif failed_read == "runtime_failure":
                    original = RuntimeError("original runtime failure")
                cleanup = PermissionError(13, "secondary directory denial", str(root))
                cleanup.winerror = 5
                native_cleanup = RuntimeError("earlier native cleanup failure")
                if failed_read == "multiple_cleanup":
                    original.__cause__ = native_cleanup
                with patch.object(windows_runtime.tempfile, "mkdtemp", return_value=str(root)), \
                        patch.object(windows_runtime.shutil, "rmtree", side_effect=cleanup):
                    with self.assertRaises(type(original) if failed_read else PermissionError) as caught:
                        with windows_runtime._worker_directory():
                            if failed_read:
                                raise original
                self.assertIs(caught.exception, original if failed_read else cleanup)
                if failed_read:
                    self.assertIs(caught.exception.__cause__, cleanup)
                if failed_read == "multiple_cleanup":
                    self.assertIs(cleanup.__cause__, native_cleanup)
                self.assertTrue(root.exists())

    def test_publication_permission_conflicts_preserve_deadline_error_and_containment(self):
        # Keep the real poll loop, file protocol and deadline watchdog. Only
        # native process operations and the individual file-open refusal are
        # substituted; these checks do not establish native Windows sharing.
        for disposition, publication, winerror in (
            ("transient", "returned.json", None),
            ("transient", "outcome.json", 32),
            ("permanent", "returned.json", None),
            ("permanent", "outcome.json", None),
            ("permanent_cleanup", "returned.json", None),
            ("malformed", "returned.json", None),
            ("malformed_cleanup", "returned.json", None),
            ("runtime_failure_cleanup", "returned.json", None),
            ("access_denied", "returned.json", 5),
            ("cleared_after_cutoff", "returned.json", 33),
        ):
            with self.subTest(disposition=disposition, publication=publication):
                roots, reads, cleanup, phases, descendant_bounds, closed = [], [], [], [], [], []
                work_seconds = 2 if disposition in ("transient", "malformed", "malformed_cleanup") else .08
                decode_errors = []
                business_bounds, cleanup_bounds = [], []
                original_watchdog = windows_runtime._Watchdog

                class Watchdog(original_watchdog):
                    def business_deadline(self, seconds, **kwargs):
                        self_test.assertEqual(seconds, work_seconds)
                        deadline = super().business_deadline(seconds, **kwargs)
                        business_bounds.append(deadline)
                        return deadline

                    def cleanup_deadline(self, deadline):
                        cleanup_bounds.append(deadline)
                        super().cleanup_deadline(deadline)

                terminated = threading.Event()
                close_error = RuntimeError("secondary native close failure")
                expected = {"kind": "ok", "value": "original-publication", "effect_ids": []}
                error = PermissionError(13, "publication open denied", publication)
                if disposition == "runtime_failure_cleanup":
                    error = RuntimeError("original publication read failure")
                if winerror is not None:
                    error.winerror = winerror

                def create(api, arguments):
                    roots.append(Path(arguments[-1]))
                    return None, None

                class Handle:
                    revocation_reason = None
                    exitcode = 0

                    def __init__(self, *args):
                        pass

                    def resume(self):
                        windows_runtime._atomic_write(roots[0] / "ready", json.dumps({"worker_pid": 7}))
                        windows_runtime._atomic_write(roots[0] / "returned.json", json.dumps({
                            "completed_monotonic": time.monotonic(), "outcome_json": json.dumps(expected)}))
                        windows_runtime._atomic_write(roots[0] / "outcome.json", json.dumps(expected))
                        if disposition in ("malformed", "malformed_cleanup"):
                            windows_runtime._atomic_write(roots[0] / "returned.json", "{")

                    def preserve_worker(self, pid):
                        self_test.assertEqual(pid, 7)

                    def stop_descendants(self, deadline):
                        descendant_bounds.append(deadline)
                        return True

                    def exited(self):
                        return False

                    def terminate(self):
                        terminated.set()
                        return True

                    def close(self):
                        closed.append(True)
                        if disposition in ("permanent_cleanup", "malformed_cleanup", "runtime_failure_cleanup"):
                            raise close_error

                original_read = Path.read_text

                def read(path, *args, **kwargs):
                    if roots and path == roots[0] / publication:
                        reads.append(time.monotonic())
                        if disposition == "runtime_failure_cleanup":
                            raise error
                        denied = (disposition in ("permanent", "permanent_cleanup", "access_denied")
                            or (disposition in ("transient", "malformed", "malformed_cleanup") and len(reads) == 1)
                            or (disposition == "cleared_after_cutoff" and not terminated.is_set()))
                        if denied:
                            if len(reads) > 1:
                                raise PermissionError(13, "later publication open denied", publication)
                            raise error
                    return original_read(path, *args, **kwargs)

                original_loads = json.loads

                def loads(text, *args, **kwargs):
                    try:
                        return original_loads(text, *args, **kwargs)
                    except json.JSONDecodeError as exc:
                        decode_errors.append(exc)
                        raise

                def phase(name, details):
                    phases.append((name, details))
                    # Secondary diagnostic refusal must not replace the file
                    # error or interfere with successful factual recovery.
                    raise RuntimeError("diagnostic sink unavailable")

                self_test = self
                began = time.monotonic()
                with patch.object(windows_runtime, "_WinAPI", return_value=object()), \
                        patch.object(windows_runtime, "_create_suspended", side_effect=create), \
                        patch.object(windows_runtime, "WindowsProcessHandle", Handle), \
                        patch.object(windows_runtime, "_Watchdog", Watchdog), \
                        patch.object(Path, "read_text", read), \
                        patch.object(windows_runtime.json, "loads", loads):
                    arguments = dict(db_path="/unused/kernel.db", handler=_echo,
                        command=_command({}, timeout=work_seconds), lease=None, now=None, start_timeout=5,
                        on_cleanup_confirmed=lambda: cleanup.append(time.monotonic()), on_phase=phase)
                    if disposition in ("permanent", "permanent_cleanup", "access_denied"):
                        with self.assertRaises(PermissionError) as caught:
                            invoke_windows_handler(**arguments)
                        self.assertIs(caught.exception, error)
                    elif disposition in ("malformed", "malformed_cleanup"):
                        with self.assertRaises(json.JSONDecodeError) as caught:
                            invoke_windows_handler(**arguments)
                        self.assertEqual(len(reads), 2)
                        self.assertEqual(len(decode_errors), 1)
                        self.assertIs(caught.exception, decode_errors[0])
                        if disposition == "malformed_cleanup":
                            self.assertIs(caught.exception.__cause__, close_error)
                    elif disposition == "runtime_failure_cleanup":
                        with self.assertRaises(RuntimeError) as caught:
                            invoke_windows_handler(**arguments)
                        self.assertIs(caught.exception, error)
                        self.assertIs(caught.exception.__cause__, close_error)
                    else:
                        outcome = invoke_windows_handler(**arguments)
                        if disposition == "transient":
                            self.assertEqual(outcome, expected)
                            self.assertGreaterEqual(len(reads), 2)
                        else:
                            self.assertEqual(outcome["code"], "handler_completion_disposition_unknown")
                            self.assertFalse(outcome["completion_time_known"])
                self.assertTrue(terminated.is_set())
                self.assertEqual(closed, [True])
                self.assertEqual(len(cleanup), 1)
                self.assertLess(time.monotonic() - began, 5)
                self.assertEqual(len(business_bounds), 1)
                self.assertTrue(all(bound == business_bounds[0] for bound in cleanup_bounds))
                if disposition in ("access_denied", "runtime_failure_cleanup"):
                    self.assertEqual(len(reads), 1)
                    self.assertFalse(any(name == "worker_publication_read_deferred" for name, _ in phases))
                else:
                    deferred = [details for name, details in phases if name == "worker_publication_read_deferred"]
                    self.assertEqual(len(deferred), 1)
                    self.assertEqual(deferred[0]["publication"], publication)
                    self.assertEqual(deferred[0]["exception_type"], "PermissionError")
                    self.assertIn("publication open denied", deferred[0]["traceback"])
                if disposition == "permanent":
                    self.assertGreaterEqual(reads[-1], cleanup[0])
                if disposition in ("permanent_cleanup", "malformed_cleanup", "runtime_failure_cleanup"):
                    failed_cleanup = [details for name, details in phases
                                      if name == "worker_publication_cleanup_failed"]
                    self.assertEqual(len(failed_cleanup), 1)
                    self.assertEqual(failed_cleanup[0]["exception_type"], "RuntimeError")
                if descendant_bounds:
                    self.assertLessEqual(max(descendant_bounds), business_bounds[0])

    def test_bootstrap_restores_missing_python_streams_and_descriptors(self):
        # Exercise descriptor/Python stream setup in a disposable interpreter.
        # Only the two Windows-specific calls and actual worker are substituted;
        # this does not count as native Job or pythonw verification.
        code = """
import ctypes, os, sys, types
ctypes.WinDLL = lambda *args, **kwargs: types.SimpleNamespace(SetStdHandle=lambda *args: 1)
sys.modules['msvcrt'] = types.SimpleNamespace(get_osfhandle=lambda fd: fd)
worker = types.ModuleType('dispatcher_sdk.execution_kernel._windows_runtime')
def report(directory):
    sys.stdout.write('python stdout\\n')
    sys.stderr.write('python stderr\\n')
    os.write(2, b'native descriptor stderr\\n')
worker._worker_main = report
sys.modules[worker.__name__] = worker
sys.stdout = sys.__stdout__ = None
sys.stderr = sys.__stderr__ = None
for fd in (0, 1, 2):
    try:
        os.close(fd)
    except OSError:
        pass
""" + windows_runtime._BOOTSTRAP
        with tempfile.TemporaryDirectory() as directory:
            completed = subprocess.run([sys.executable, "-c", code, directory],
                                       timeout=15, capture_output=True)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertEqual((Path(directory) / "stdout.log").read_text(encoding="utf-8"),
                             "python stdout\n")
            self.assertEqual((Path(directory) / "stderr.log").read_text(encoding="utf-8"),
                             "python stderr\nnative descriptor stderr\n")

    def test_publication_between_file_check_and_exit_preserves_deadline_and_revocation(self):
        # Control the OS boundary only. The real invocation loop, file protocol
        # and final outcome selection run on every platform.
        for disposition in ("success", "timeout", "timeout_finalized", "timeout_pending", "cancelled"):
            with self.subTest(disposition=disposition), tempfile.TemporaryDirectory() as directory:
                roots = []
                contained = []
                expected = {"kind": "ok", "value": "published-on-exit", "effect_ids": []}
                if disposition == "timeout_finalized":
                    expected["telemetry_flush"] = {"state": "confirmed"}
                elif disposition == "timeout_pending":
                    expected["telemetry_flush"] = {"state": "unknown", "reason": "writer busy"}

                def create(api, arguments):
                    roots.append(Path(arguments[-1]))
                    return None, None

                class Handle:
                    revocation_reason = None
                    exitcode = 0

                    def __init__(self, *args):
                        pass

                    def resume(self):
                        (roots[0] / "ready").write_text(json.dumps({"worker_pid": 7}), encoding="ascii")

                    def preserve_worker(self, pid):
                        self_test.assertEqual(pid, 7)

                    def exited(self):
                        # The loop has already observed no outcome file.
                        self_test.assertFalse((roots[0] / "outcome.json").exists())
                        windows_runtime._atomic_write(roots[0] / "outcome.json", json.dumps(expected))
                        if disposition in ("timeout_finalized", "timeout_pending"):
                            windows_runtime._atomic_write(roots[0] / "returned.json",
                                json.dumps({"outcome_json": json.dumps(expected)}))
                        if disposition == "cancelled":
                            self.revocation_reason = "execution_cancelled"
                        return True

                    def terminate(self):
                        contained.append(True)
                        return True

                    def close(self):
                        pass

                class Watchdog:
                    expired = False

                    def __init__(self, *args):
                        pass

                    def business_deadline(self, seconds):
                        return time.monotonic() + (-1 if disposition.startswith("timeout") else 60)

                    def close(self):
                        pass

                self_test = self
                with patch.object(windows_runtime, "_WinAPI", return_value=object()), \
                        patch.object(windows_runtime, "_create_suspended", side_effect=create), \
                        patch.object(windows_runtime, "WindowsProcessHandle", Handle), \
                        patch.object(windows_runtime, "_Watchdog", Watchdog):
                    outcome = invoke_windows_handler(db_path=str(Path(directory) / "unused.db"),
                        handler=_echo, command=_command({}), lease=None, now=None, start_timeout=5)
                self.assertTrue(contained)
                if disposition == "success":
                    self.assertEqual(outcome, expected)
                elif disposition == "timeout":
                    self.assertEqual(outcome, {"kind": "timeout", "effect_ids": [],
                        "telemetry_flush": {"state": "unknown",
                            "reason": "worker_terminated_without_final_flush_receipt"}})
                elif disposition.startswith("timeout"):
                    self.assertEqual(outcome["code"], "handler_completion_disposition_unknown")
                    self.assertFalse(outcome["completion_time_known"])
                else:
                    self.assertEqual(outcome, {"kind": "authority_revoked",
                        "reason": "execution_cancelled", "effect_ids": []})


class WindowsStartupGuardTests(unittest.TestCase):
    def test_actual_watchdog_expiry_during_registration_preserves_startup_failure(self):
        for inherited, phase in ((False, "registration"), (True, "registration"),
                                 (False, "ready_identity"), (True, "ready_identity"),
                                 (False, "ready_revocation"), (True, "ready_revocation")):
            with self.subTest(inherited=inherited, phase=phase):
                terminated = threading.Event()
                roots = []
                self_test = self

                def create(api, arguments):
                    roots.append(Path(arguments[-1]))
                    return None, None

                class Handle:
                    revocation_reason = None
                    exitcode = 70

                    def __init__(self, *args):
                        pass

                    def terminate(self):
                        terminated.set()
                        return True

                    def resume(self):
                        (roots[0] / "ready").write_text(json.dumps({"worker_pid": 7}), encoding="ascii")

                    def preserve_worker(self, pid):
                        if phase == "ready_revocation":
                            self.revocation_reason = "execution_cancelled"
                            self_test.assertFalse((roots[0] / "go").exists())
                            raise OSError("worker was cancelled before its ready handle could be acquired")
                        self_test.assertTrue(terminated.wait(1), "startup watchdog did not stop during ready acquisition")
                        self_test.assertFalse((roots[0] / "go").exists())
                        raise OSError("worker was stopped before its ready handle could be acquired")

                    def close(self):
                        pass

                envelope = None
                if inherited:
                    sample = sample_clock()
                    envelope = BudgetEnvelope((DeadlineConstraint("parent:original", "parent", sample.wall_at + 60),), sample)

                def registered(handle):
                    if phase == "registration":
                        self.assertTrue(terminated.wait(1), "actual startup watchdog did not independently stop")
                    return True

                with patch.object(windows_runtime, "_WinAPI", return_value=object()), \
                        patch.object(windows_runtime, "_create_suspended", side_effect=create), \
                        patch.object(windows_runtime, "WindowsProcessHandle", Handle):
                    outcome = invoke_windows_handler(db_path="/unused/kernel.db", handler=_echo,
                        command=_command({}), lease=None, now=None, start_timeout=.1,
                        on_started=registered, budget_envelope=envelope)
                if phase == "ready_revocation":
                    self.assertEqual(outcome.get("kind"), "authority_revoked", outcome)
                    self.assertEqual(outcome.get("reason"), "execution_cancelled", outcome)
                else:
                    self.assertEqual(outcome.get("kind"), "error", outcome)
                    self.assertEqual(outcome.get("code"), "handler_process_start_failure", outcome)
                    self.assertTrue(outcome["details"]["startup_window_elapsed"])
                    self.assertFalse(outcome["details"]["invocation_permitted"])
                if envelope is not None:
                    retained = BudgetEnvelope.from_dict(outcome["budget_envelope"])
                    self.assertEqual(retained.constraints, envelope.constraints)
                    self.assertGreater(retained.view(sample=retained.checkpoint).remaining_work_seconds, 0)


@unittest.skipUnless(os.name == "nt", "requires real Windows file sharing")
class WindowsDirectoryCleanupTests(unittest.TestCase):
    def lock_file(self, path):
        path.write_text("diagnostic", encoding="utf-8")
        process = subprocess.Popen(
            [sys.executable, "-u", "-c",
             "import sys\nwith open(sys.argv[1], 'rb') as stream:\n"
             " print('locked', flush=True)\n sys.stdin.readline()\n", str(path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(self.close_locker, process)
        self.assertEqual(process.stdout.readline().strip(), "locked")
        return process

    @staticmethod
    def close_locker(process):
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=10)
        for stream in (process.stdin, process.stdout, process.stderr):
            stream.close()

    def test_external_log_lock_is_retried_until_directory_is_removed(self):
        cleanup = shutil.rmtree
        observed = []
        locker = None

        def release_after_sharing_error(directory):
            try:
                cleanup(directory)
            except PermissionError as error:
                if not observed:
                    observed.append(error.winerror)
                    locker.stdin.write("release\n")
                    locker.stdin.flush()
                raise

        with patch.object(shutil, "rmtree", release_after_sharing_error):
            with windows_runtime._worker_directory() as directory:
                root = Path(directory)
                locker = self.lock_file(root / "stderr.log")
        self.assertEqual(observed, [32])
        self.assertFalse(root.exists())
        self.assertEqual(locker.wait(timeout=10), 0)

    @staticmethod
    def _remove_directory(root: Path) -> None:
        deadline = time.monotonic() + max(5.0, windows_runtime._CLEANUP_SECONDS)
        while root.exists():
            try:
                shutil.rmtree(root)
                return
            except PermissionError as error:
                if getattr(error, "winerror", None) in (32, 33) and time.monotonic() < deadline:
                    time.sleep(windows_runtime._POLL_SECONDS)
                    continue
                raise

    def test_persistent_log_lock_propagates_cleanup_failure(self):
        root = None
        locker = None
        try:
            with patch.object(windows_runtime, "_CLEANUP_SECONDS", 0):
                with self.assertRaises(PermissionError) as raised:
                    with windows_runtime._worker_directory() as directory:
                        root = Path(directory)
                        locker = self.lock_file(root / "stderr.log")
            self.assertEqual(raised.exception.winerror, 32)
            self.assertTrue(root.exists())
        finally:
            if locker is not None:
                self.close_locker(locker)
            if root is not None:
                self._remove_directory(root)


@unittest.skipUnless(os.name == "nt", "requires real native Windows Job Objects")
class WindowsRuntimeTests(unittest.TestCase):
    def setUp(self):
        if self._testMethodName == 'test_timeout_cleans_descendant_before_return':
            self.root = retained_directory('sdk-windows-timeout-cleanup-')
        else:
            self.temp = tempfile.TemporaryDirectory()
            self.addCleanup(self.temp.cleanup)
            self.root = Path(self.temp.name)
        self.path = self.root / "kernel.db"
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)

    def invoke(self, handler, payload=None, timeout=20, **options):
        command = _command(payload or {}, timeout)
        self.kernel.submit(command)
        lease = self.kernel.claim_and_start("test-worker", lease_seconds=60)
        self.kernel.prepare_execution_budget(lease)
        start_timeout = options.pop("start_timeout", 30)
        return invoke_windows_handler(db_path=str(self.path), handler=handler, command=command,
                                      lease=lease, now=None, start_timeout=start_timeout, **options)

    def assertProcessGone(self, pid):
        # A returned invocation must already have contained its descendants.
        self.assertFalse(_pid_alive(pid), f"PID {pid} survived the return boundary")

    def test_pickle_handler_executes_effect_and_receives_durability(self):
        outcome = self.invoke(_echo, {"value": "saved"}, durability="normal")
        self.assertEqual(outcome["kind"], "ok", outcome)
        self.assertEqual(outcome["value"]["durability"], "normal")
        self.assertEqual(outcome["effect_ids"], ["receipt"])
        self.assertEqual(self.kernel.get_effect("receipt").state, "committed")

    def test_unpickling_occurs_after_job_assignment(self):
        marker = self.root / "unpickled"
        outcome = self.invoke(_RestoredHandler(str(marker)))
        self.assertEqual(outcome["kind"], "ok", outcome)
        self.assertEqual(marker.read_text(encoding="ascii"), "True")

    def test_success_cleans_new_process_group_child(self):
        outcome = self.invoke(_tree)
        self.assertEqual(outcome["kind"], "ok", outcome)
        self.assertProcessGone(outcome["value"]["child_pid"])

    def test_timeout_cleans_descendant_before_return(self):
        pidfile = self.root / "child.pid"
        evidence = {'test': self.id(), 'interpreter': sys.executable,
            'sdk_import': windows_runtime.__file__, 'task_seconds': 3,
            'startup_seconds': 30, 'lease_seconds': 60,
            'cleanup_seconds': windows_runtime._CLEANUP_SECONDS,
            'terminate_calls': [], 'diagnostic_errors': []}
        terminate = windows_runtime.WindowsProcessHandle.terminate
        descendant = []
        acquisition_started = False

        def error_details(error):
            try:
                message = str(error)
            except BaseException:
                message = '<error message unavailable>'
            return {'type': type(error).__name__, 'message': message}

        def diagnostic(stage, operation):
            try:
                return operation()
            except BaseException as error:
                evidence['diagnostic_errors'].append({'stage': stage, **error_details(error)})

        def save(phase):
            diagnostic('write_' + phase, lambda: (self.root / (phase + '.json')).write_text(
                json.dumps(evidence, indent=2), encoding='utf-8'))

        def observe_termination(handle):
            nonlocal acquisition_started
            with handle._lock:
                call = {'began': time.monotonic(), 'thread': threading.current_thread().name,
                    'closed_before': handle._closed, 'contained_before': handle._contained}
                if len(evidence['terminate_calls']) < 64:
                    evidence['terminate_calls'].append(call)
                if not acquisition_started and not handle._closed and not handle._contained:
                    acquisition_started = True

                    def acquire_descendant():
                        # Acquire the published child before the original Job
                        # termination; a later PID lookup can identify a reuse.
                        pid = _read_pid(pidfile)
                        call['published_pid'] = pid
                        call['job_process_ids'] = handle._api.process_ids(handle._job)
                        if pid is None:
                            return
                        api = handle._api
                        process = api.dll.OpenProcess(0x00101000, False, pid)
                        api.check(process, 'OpenProcess timeout descendant witness')
                        descendant.append((api, process))
                        assigned = wintypes.BOOL()
                        api.check(api.dll.IsProcessInJob(process, handle._job, ctypes.byref(assigned)),
                            'IsProcessInJob timeout descendant witness')
                        times = [wintypes.FILETIME() for _ in range(4)]
                        api.dll.GetProcessTimes.argtypes = [wintypes.HANDLE,
                            *([ctypes.POINTER(wintypes.FILETIME)] * 4)]
                        api.dll.GetProcessTimes.restype = wintypes.BOOL
                        api.check(api.dll.GetProcessTimes(process, *(ctypes.byref(t) for t in times)),
                            'GetProcessTimes timeout descendant witness')
                        evidence['descendant'] = {'pid': pid, 'handle': int(process),
                            'job_member': bool(assigned.value),
                            'creation_filetime': times[0].dwLowDateTime + (times[0].dwHighDateTime << 32),
                            'before_wait': int(api.dll.WaitForSingleObject(process, 0))}

                    diagnostic('acquire_descendant', acquire_descendant)
                try:
                    result = terminate(handle)
                    call['returned'] = time.monotonic()
                    call['result'] = result
                    call['contained_after'] = handle._contained
                    if not handle._closed:
                        call['active_after'] = diagnostic('active_after', lambda: handle._api.active(handle._job))
                    return result
                except BaseException as error:
                    call['returned'] = time.monotonic()
                    call['error'] = error_details(error)
                    raise

        try:
            with patch.object(windows_runtime.WindowsProcessHandle, 'terminate', observe_termination):
                evidence['invoke_began'] = time.monotonic()
                outcome = self.invoke(_tree, {'pidfile': str(pidfile), 'block': True}, timeout=3)
                evidence['invoke_returned'] = time.monotonic()
                # No post-return grace period: check the same acquired process
                # immediately, before reading or formatting any diagnostic page.
                if descendant:
                    api, process = descendant[0]
                    evidence['return_wait'] = int(api.dll.WaitForSingleObject(process, 0))
                    evidence['return_wait_observed'] = time.monotonic()
                evidence['outcome'] = outcome
                self.assertEqual(outcome['kind'], 'timeout', outcome)
                self.assertTrue(pidfile.exists(), outcome)
                self.assertTrue(evidence.get('descendant', {}).get('job_member'), evidence)
                self.assertEqual(evidence['descendant']['before_wait'], 258, evidence)
                self.assertEqual(evidence.get('return_wait'), 0, evidence)
        except BaseException as error:
            evidence['primary_error'] = error_details(error)
            raise
        finally:
            save('before_cleanup')
            for api, process in descendant:
                diagnostic('CloseHandle witness', lambda api=api, process=process:
                    api.check(api.dll.CloseHandle(process), 'CloseHandle timeout descendant witness'))
            save('after_cleanup')

    def test_cancel_before_resume_never_unpickles(self):
        marker = self.root / "must-not-exist"
        handles = []
        def registered(handle):
            handles.append(handle)
            self.assertTrue(handle.revoke("cancelled"))
            return True
        finished = []
        outcome = self.invoke(_RestoredHandler(str(marker)), on_started=registered, on_finished=finished.append)
        self.assertEqual(outcome["kind"], "authority_revoked", outcome)
        self.assertFalse(marker.exists())
        self.assertEqual(finished, handles)
        handles[0].close()  # Idempotent after invocation cleanup.
        self.assertTrue(handles[0].terminate())

    def test_concurrent_revocation_terminates_job_once_without_handle_races(self):
        pidfile = self.root / "child.pid"
        errors, results, threads = [], [], []
        def registered(handle):
            def cancel():
                try:
                    _wait_pid(pidfile, timeout=35)
                    results.append(handle.revoke("cancelled"))
                except BaseException as exc:
                    errors.append(exc)
            for _ in range(3):
                thread = threading.Thread(target=cancel)
                threads.append(thread)
                thread.start()
            return True
        outcome = self.invoke(_tree, {"pidfile": str(pidfile), "block": True}, on_started=registered)
        for thread in threads:
            thread.join(10)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(results, [True] * 3)
        self.assertEqual(outcome["kind"], "authority_revoked", outcome)
        self.assertProcessGone(_wait_pid(pidfile))

    def test_startup_watchdog_can_terminate_while_registration_is_blocked(self):
        marker = self.root / "must-not-unpickle"
        def registered(handle):
            time.sleep(.5)
            return True
        outcome = self.invoke(_RestoredHandler(str(marker)), on_started=registered, start_timeout=.1)
        evidence_parent = os.environ.get("SDK_ACCEPTANCE_EVIDENCE_DIR")
        if evidence_parent:
            Path(evidence_parent).mkdir(parents=True, exist_ok=True)
        evidence = Path(tempfile.mkdtemp(prefix="sdk-windows-startup-", dir=evidence_parent))
        record = {"test": self.id(), "interpreter": sys.executable, "sdk_import": windows_runtime.__file__,
                  "start_timeout": .1, "execution_timeout": 20, "outcome": outcome,
                  "unpickled": marker.exists()}
        (evidence / "outcome.json").write_text(json.dumps(record), encoding="utf-8")
        print("WINDOWS_STARTUP_OUTCOME " + json.dumps({"path": str(evidence), **record}), flush=True)
        self.assertEqual(outcome.get("code"), "handler_process_start_failure", outcome)
        self.assertFalse(marker.exists())

    def test_venv_redirector_preserves_actual_worker_until_final_flush(self):
        # Preserve the interpreter and outcome, including failed cleanup facts.
        # Windows image deletion is separate from the Job containment receipt.
        root = retained_directory("sdk-windows-venv-flush-")
        environment = root / "venv"
        created = subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(environment)],
                                 timeout=60, capture_output=True, text=True)
        self.assertEqual(created.returncode, 0, created.stderr)
        code = "import sys; sys.path[:]=%r; from %s import _venv_flush_host; _venv_flush_host(%r)" % (
            _test_import_path(), _TEST_MODULE, str(root))
        completed = subprocess.run([str(environment / "Scripts" / "python.exe"), "-c", code],
                                   timeout=60, capture_output=True, text=True)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        record = json.loads((root / "venv-outcome.json").read_text(encoding="utf-8"))
        self.assertEqual(record["outcome"]["kind"], "ok", record)
        worker = record["outcome"]["value"]["worker_pid"]
        self.assertNotEqual(worker, record["launcher_pid"], "fixture did not enter the redirector path")
        self.assertEqual(record["flushed_pid"], worker, record)
        record["processes_after_host_return"] = {name: {"pid": record[name], "alive": _pid_alive(record[name])}
            for name in ("launcher_pid", "flushed_pid", "host_pid")}
        (root / "venv-outcome.json").write_text(json.dumps(record, indent=2), encoding="utf-8")
        print("WINDOWS_VENV_FLUSH_OUTCOME " + json.dumps({"path": str(root), **record}), flush=True)
        self.assertTrue(all(not item["alive"] for item in record["processes_after_host_return"].values()), record)

    def test_incompatible_outer_job_fails_without_unpickling(self):
        code = "import sys; sys.path[:]=%r; from %s import _incompatible_outer_job; _incompatible_outer_job(%r)" % (
            _test_import_path(), _TEST_MODULE, str(self.root))
        completed = subprocess.run([sys.executable, "-c", code], timeout=30, capture_output=True, text=True)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_guarded_file_main_handler_is_reconstructed(self):
        script = self.root / "entrypoint.py"
        script.write_text(
            "import sys\nsys.path[:]=%r\n" % _test_import_path()
            + ("from %s import _command\n" % _TEST_MODULE)
            +
              "from dispatcher_sdk.execution_kernel import SQLiteKernel\n"
              "from dispatcher_sdk.execution_kernel._windows_runtime import invoke_windows_handler\n"
              "def handler(payload, context): return {'main': 'works'}\n"
              "if __name__ == '__main__':\n"
            + "    with SQLiteKernel(%r) as kernel:\n" % str(self.root / "entry.db")
            + "        command = _command({})\n"
              "        kernel.submit(command)\n"
              "        lease = kernel.claim_and_start('entry')\n"
              "        kernel.prepare_execution_budget(lease)\n"
            + "        outcome = invoke_windows_handler(db_path=%r, handler=handler, command=command, lease=lease, now=None, start_timeout=20)\n" % str(self.root / "entry.db")
            + "        assert outcome.get('value') == {'main': 'works'}, outcome\n",
            encoding="utf-8")
        completed = subprocess.run([sys.executable, str(script)], timeout=60, capture_output=True, text=True)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_abrupt_worker_exit_preserves_stderr_tail(self):
        outcome = self.invoke(_abrupt)
        self.assertEqual(outcome["code"], "handler_process_exit", outcome)
        self.assertIn("windows-worker-diagnostic", outcome["details"]["stderr_tail"])

    def test_pythonw_host_without_standard_handles_rebuilds_python_streams(self):
        pythonw = Path(sys.executable).with_name("pythonw.exe")
        if not pythonw.is_file():
            self.skipTest("pythonw.exe is not installed beside this Windows interpreter")
        code = "import sys; sys.path[:]=%r; from %s import _no_console_host; _no_console_host(%r)" % (
            _test_import_path(), _TEST_MODULE, str(self.root))
        completed = subprocess.run([str(pythonw), "-c", code], timeout=60)
        self.assertEqual(completed.returncode, 0)
        result = self.root / "no-console-outcome.json"
        self.assertTrue(result.exists(), "pythonw host did not publish its outcome")
        outcome = json.loads(result.read_text(encoding="utf-8"))
        self.assertEqual(outcome["code"], "handler_error", outcome)
        self.assertEqual(outcome["message"], "intentional stream probe", outcome)
        self.assertIn("pythonw-stderr", outcome["details"]["stderr_tail"])

    def test_auto_runtime_cancel_and_close_contain_descendants_before_return(self):
        for action in ("cancel", "close"):
            with self.subTest(action=action):
                evidence_parent = os.environ.get("SDK_ACCEPTANCE_EVIDENCE_DIR")
                if evidence_parent:
                    Path(evidence_parent).mkdir(parents=True, exist_ok=True)
                root = Path(tempfile.mkdtemp(prefix=f"sdk-windows-runtime-{action}-", dir=evidence_parent))
                runtime = Kernel.open_sqlite(root / f"runtime-{action}.db", {"test": _tree})
                errors, results = [], []
                driver = None
                recorders = []
                evidence = {"test": self.id(), "action": action, "interpreter": sys.executable,
                    "sdk_import": windows_runtime.__file__, "execution_timeout": 60, "started_at": time.time()}
                try:
                    self.assertEqual(runtime.isolation_mode, "process")
                    pidfile = root / f"runtime-{action}.pid"
                    command = ExecutionCommandV2.from_dict({
                        **_command({"pidfile": str(pidfile), "block": True}, 60).to_dict(),
                        "registry_revision": runtime.registry_revision})
                    runtime.submit(command)

                    def drive():
                        try:
                            results.append(runtime.run_once())
                        except BaseException as error:
                            errors.append(error)

                    driver = threading.Thread(target=drive)
                    driver.start()
                    child_pid = _wait_pid(pidfile)
                    evidence["child_pid"] = child_pid
                    recorders = list(runtime._execution_recorders.values())
                    evidence["before_stop"] = runtime.observe(command.execution_id)
                    if action == "cancel":
                        current = runtime.kernel.get(command.execution_id)
                        cancelled = runtime.cancel(command.execution_id,
                            expected_revision=current.revision, reason="native runtime probe")
                        self.assertEqual(cancelled.state, "cancelled")
                    else:
                        runtime.close()
                    evidence["control_returned_at"] = time.time()
                    # The public API return is the containment boundary.
                    self.assertFalse(_pid_alive(child_pid))
                    driver.join(10)
                    self.assertFalse(driver.is_alive())
                    self.assertEqual(errors, [])
                    self.assertEqual(len(results), 1)
                    runtime.close()
                    evidence["close_returned_at"] = time.time()
                    evidence["results"] = [result.to_dict() for result in results]
                    evidence["collectors"] = [{"receipt": recorder._close_result,
                        "flusher_alive": recorder._thread is not None and recorder._thread.is_alive(),
                        "process_observer": None if recorder._process_observer is None else recorder._process_observer.snapshot()}
                        for recorder in recorders]
                    evidence["stall_health"] = runtime._stall_supervisor.health()
                    evidence["child_health"] = runtime._child_service.health()
                    evidence["settlement_alive"] = runtime._settlement_thread.is_alive()
                    # Windows rename requires every SQLite handle to release
                    # delete sharing. Check the actual return boundary before
                    # a deleted temporary fixture can conceal a live collector.
                    sidecar = Path(runtime._observation_path)
                    renamed = sidecar.with_name(sidecar.name + ".closed-probe")
                    try:
                        sidecar.rename(renamed)
                        renamed.rename(sidecar)
                    except OSError as error:
                        evidence["storage_release"] = {"state": "failed", "type": type(error).__name__,
                            "message": str(error), "winerror": getattr(error, "winerror", None)}
                        raise
                    evidence["storage_release"] = {"state": "passed", "path": str(sidecar)}
                except BaseException as error:
                    evidence["error"] = {"type": type(error).__name__, "message": str(error)}
                    raise
                finally:
                    try:
                        runtime.close()
                        if driver is not None:
                            driver.join(10)
                    finally:
                        evidence["finished_at"] = time.time()
                        evidence["driver_errors"] = [{"type": type(error).__name__, "message": str(error)} for error in errors]
                        path = root / "evidence.json"
                        path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
                        print("WINDOWS_RUNTIME_CLOSE_EVIDENCE " + str(path), flush=True)

    def test_script_artifacts_and_effect_are_committed(self):
        spec = ScriptSpec(source="import sys\nprint('native stdout')\nprint('native stderr', file=sys.stderr)\n",
                          interpreter=(sys.executable,), cwd=str(self.root), output_dir=str(self.root / "output"))
        outcome = self.invoke(script_handler, spec.to_payload())
        self.assertEqual(outcome["kind"], "ok", outcome)
        self.assertIn("native stdout", outcome["value"]["stdout"]["tail"])
        self.assertIn("native stderr", outcome["value"]["stderr"]["tail"])
        self.assertTrue(Path(outcome["value"]["stderr"]["path"]).is_file())

    def test_host_abrupt_exit_closes_only_job_handle_and_kills_descendants(self):
        code = "import sys; sys.path[:]=%r; from %s import _host_death; _host_death(%r)" % (
            _test_import_path(), _TEST_MODULE, str(self.root))
        completed = subprocess.run([sys.executable, "-c", code], timeout=45, capture_output=True, text=True)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        child_pid = _wait_pid(self.root / "child.pid")
        # Abrupt host death has no Runtime return boundary. Job-close cleanup
        # may complete asynchronously after the host's process handle signals.
        deadline = time.monotonic() + 5
        while _pid_alive(child_pid) and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertProcessGone(child_pid)


if __name__ == "__main__":
    unittest.main()
