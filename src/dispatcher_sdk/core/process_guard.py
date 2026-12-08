"""OS process-tree guard: env sanitization, Linux subreaper/Windows Job containment, and step isolation."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import hmac
import json
import os
from pathlib import Path
import pickle
import secrets
import shlex
import stat
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

from .errors import StepTimeoutError, receipt_signature
from .machines import ReapMachine, ReapState

_SAFE_ENV_KEYS = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "TMPDIR",
        "TMP",
        "TEMP",
        "TZ",
        "SYSTEMROOT",
        "COMSPEC",
        "PATHEXT",
        "WINDIR",
        "VIRTUAL_ENV",
    }
)
_MAX_CAPTURE_BYTES = 1024 * 1024


def sanitize_env(
    *,
    extra_env: Mapping[str, str] | None = None,
    allowlist: Sequence[str] | None = None,
    base_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a strictly sanitized subprocess environment excluding credentials and DB URLs."""
    source = os.environ if base_env is None else base_env
    allowed = set(_SAFE_ENV_KEYS)
    if allowlist:
        allowed.update(str(k) for k in allowlist)
    cleaned: dict[str, str] = {}
    for key in allowed:
        val = source.get(key)
        if val is not None:
            cleaned[key] = val
    if extra_env:
        for k, v in extra_env.items():
            cleaned[str(k)] = str(v)
    return cleaned


@dataclass(frozen=True, slots=True)
class ExecResult:
    """Result of a supervised subprocess execution (`ctx.exec` / `bash` tool)."""

    returncode: int
    stdout: str
    stderr: str
    duration_seconds: float
    timed_out: bool = False
    cancelled: bool = False
    reaped: bool = True
    reap_state: ReapState = "reaped"


def verify_receipt(receipt_path: Path, *, capability: str, expected_facts: Mapping[str, Any]) -> bool:
    try:
        fd = os.open(receipt_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    except OSError:
        return False
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return False
        with os.fdopen(fd, "rb") as stream:
            fd = -1
            raw = stream.read(16385)
        if len(raw) > 16384:
            return False
        doc = json.loads(raw.decode("utf-8"))
        if type(doc) is not dict or set(doc) != {"facts", "tag"}:
            return False
        if doc["facts"] != dict(expected_facts) or type(doc["tag"]) is not str:
            return False
        expected_tag = receipt_signature(capability, dict(expected_facts))
        return hmac.compare_digest(doc["tag"], expected_tag)
    except (OSError, ValueError, TypeError):
        return False
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def _spawn_posix_worker(
    argv: list[str],
    *,
    cwd: str,
    clean_env: dict[str, str],
    receipt_dir: Path,
    op_id: str,
    cap: str,
    nonce: str,
    timeout_seconds: float | None,
) -> tuple[subprocess.Popen[bytes], int, tuple[Path, Path, Path]]:
    receipt_path = receipt_dir / f"{op_id}.json"
    out_path = receipt_dir / f"{op_id}.stdout"
    err_path = receipt_dir / f"{op_id}.stderr"
    meta_path = receipt_dir / f"{op_id}.meta.json"
    for stale in (receipt_path, out_path, err_path, meta_path):
        stale.unlink(missing_ok=True)
    spec_bytes = json.dumps(
        {
            "argv": argv,
            "cwd": cwd,
            "env": clean_env,
            "operation_id": op_id,
            "capability": cap,
            "nonce": nonce,
            "receipt_dir": str(receipt_dir),
            "stdout_path": str(out_path),
            "stderr_path": str(err_path),
            "meta_path": str(meta_path),
            "timeout_seconds": timeout_seconds,
        }
    ).encode("utf-8")
    ctrl_r, ctrl_w = os.pipe()
    spec_r, spec_w = os.pipe()
    os.set_inheritable(ctrl_r, True)
    os.set_inheritable(ctrl_w, False)
    os.set_inheritable(spec_r, True)
    os.set_inheritable(spec_w, False)
    guard_env = sanitize_env(
        extra_env={k: v for k, v in os.environ.items() if k in ("PYTHONPATH", "VIRTUAL_ENV", "PATH")}
    )
    src_root = str(Path(__file__).resolve().parents[2])
    existing_pp = guard_env.get("PYTHONPATH", "")
    guard_env["PYTHONPATH"] = f"{src_root}:{existing_pp}" if existing_pp else src_root
    worker_script = Path(__file__).with_name("_subreaper_worker.py")
    worker_cmd = (
        [sys.executable, str(worker_script)]
        if worker_script.is_file()
        else [sys.executable, "-m", "dispatcher_sdk.core._subreaper_worker"]
    )
    try:
        proc = subprocess.Popen(
            [*worker_cmd, "--subreaper-exec", str(ctrl_r), str(spec_r)],
            pass_fds=(ctrl_r, spec_r),
            close_fds=True,
            env=guard_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except BaseException:
        for fd in (ctrl_r, ctrl_w, spec_r, spec_w):
            try:
                os.close(fd)
            except OSError:
                pass
        raise
    os.close(ctrl_r)
    os.close(spec_r)
    try:
        with os.fdopen(spec_w, "wb") as spec_stream:
            spec_stream.write(spec_bytes)
    except BrokenPipeError:
        pass
    return proc, ctrl_w, (out_path, err_path, meta_path)


def run_supervised_subprocess(
    cmd: str | Sequence[str],
    *,
    cwd: str | Path,
    timeout_seconds: float | None = 300.0,
    env: Mapping[str, str] | None = None,
    shell: bool = False,
    cancel_check: Callable[[], bool] | None = None,
    receipt_dir: str | Path | None = None,
    operation_id: str | None = None,
) -> ExecResult:
    """Run ``cmd`` inside a receipt-verified process-tree guard with hard timeout and cancel reaping."""
    if shell and sys.platform == "win32":
        comspec = os.path.join(os.environ["SystemRoot"], "System32", "cmd.exe")
        command = cmd if isinstance(cmd, str) else subprocess.list2cmdline(list(cmd))
        argv = [comspec, "/d", "/s", "/c", command]
    elif isinstance(cmd, str):
        argv = ["/bin/sh", "-c", cmd] if shell else shlex.split(cmd)
    else:
        argv = [str(part) for part in cmd]
        if shell:
            argv = ["/bin/sh", "-c", shlex.join(argv)]
    if not argv:
        raise ValueError("command cannot be empty")
    if timeout_seconds is not None and timeout_seconds <= 0:
        raise StepTimeoutError("command timeout must be positive", reaped=True, timed_out=True)

    started = time.monotonic()
    clean_env = sanitize_env(extra_env=env)
    work_dir = str(Path(cwd).resolve())

    if os.name == "nt":
        from ._windows_job import run_windows_supervised

        if receipt_dir is not None:
            Path(receipt_dir).mkdir(parents=True, exist_ok=True, mode=0o700)
        return run_windows_supervised(
            argv, cwd=work_dir, env=clean_env, timeout_seconds=timeout_seconds, cancel_check=cancel_check
        )

    op_id = operation_id or secrets.token_hex(12)
    cap = secrets.token_hex(32)
    nonce = secrets.token_hex(16)
    temp_dir: tempfile.TemporaryDirectory[str] | None = None
    if receipt_dir is None:
        temp_dir = tempfile.TemporaryDirectory(prefix="sdk-guard-")
        r_dir = Path(temp_dir.name)
    else:
        r_dir = Path(receipt_dir)
        r_dir.mkdir(parents=True, exist_ok=True, mode=0o700)

    try:
        proc, ctrl_w, (out_path, err_path, meta_path) = _spawn_posix_worker(
            argv,
            cwd=work_dir,
            clean_env=clean_env,
            receipt_dir=r_dir,
            op_id=op_id,
            cap=cap,
            nonce=nonce,
            timeout_seconds=timeout_seconds,
        )
        reap_state: ReapState = ReapMachine.transition("not_spawned", "spawned")
        timed_out = False
        cancelled = False
        deadline = None if timeout_seconds is None else started + timeout_seconds
        stop_monitor = threading.Event()

        def _watcher() -> None:
            nonlocal timed_out, cancelled
            while not stop_monitor.is_set() and proc.poll() is None:
                if cancel_check is not None and cancel_check():
                    cancelled = True
                    try:
                        os.write(ctrl_w, b"cancel\n")
                    except OSError:
                        pass
                    return
                if deadline is not None and time.monotonic() >= deadline:
                    timed_out = True
                    try:
                        os.write(ctrl_w, b"timeout\n")
                    except OSError:
                        pass
                    return
                stop_monitor.wait(0.015)

        watcher = threading.Thread(target=_watcher, daemon=True)
        watcher.start()
        try:
            proc.wait()
        finally:
            stop_monitor.set()
            watcher.join(timeout=2.0)
            try:
                os.close(ctrl_w)
            except OSError:
                pass

        elapsed = time.monotonic() - started
        receipt_path = r_dir / f"{op_id}.json"
        verified = proc.returncode == 0 and verify_receipt(
            receipt_path,
            capability=cap,
            expected_facts={"operation_id": op_id, "nonce": nonce, "tree_cleanup": "confirmed"},
        )
        reap_state = ReapMachine.transition(reap_state, "reap_confirmed", verified_receipt=verified)
        stdout_txt = out_path.read_bytes()[:_MAX_CAPTURE_BYTES].decode("utf-8", errors="replace") if out_path.exists() else ""
        stderr_txt = err_path.read_bytes()[:_MAX_CAPTURE_BYTES].decode("utf-8", errors="replace") if err_path.exists() else ""
        rc = -9
        prelaunch_err: dict[str, Any] | None = None
        if meta_path.exists():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
                rc = int(meta.get("returncode", -9))
                timed_out = timed_out or bool(meta.get("timed_out", False))
                cancelled = cancelled or bool(meta.get("cancelled", False))
                prelaunch_err = meta.get("prelaunch_error")
            except (OSError, ValueError, TypeError):
                pass
        for p in (receipt_path, out_path, err_path, meta_path):
            p.unlink(missing_ok=True)
        if isinstance(prelaunch_err, dict):
            eno = prelaunch_err.get("errno")
            msg = str(prelaunch_err.get("strerror") or "subprocess spawn failed")
            if prelaunch_err.get("type") == "FileNotFoundError":
                raise FileNotFoundError(eno, msg, argv[0])
            if prelaunch_err.get("type") == "PermissionError":
                raise PermissionError(eno, msg, argv[0])
            raise OSError(eno, msg, argv[0])
        return ExecResult(
            returncode=rc,
            stdout=stdout_txt,
            stderr=stderr_txt,
            duration_seconds=elapsed,
            timed_out=timed_out,
            cancelled=cancelled,
            reaped=(reap_state == "reaped"),
            reap_state=reap_state,
        )
    finally:
        if temp_dir is not None:
            temp_dir.cleanup()


class GuardedProcess:
    """Handle to a long-lived background process supervised by a subreaper/Job guard."""

    def __init__(
        self,
        *,
        proc: subprocess.Popen[bytes] | None,
        ctrl_w: int | None,
        receipt_dir: Path,
        operation_id: str,
        capability: str,
        nonce: str = "",
        spec_paths: Sequence[Path],
        win_job: Any = None,
    ) -> None:
        self._proc = proc
        self._ctrl_w = ctrl_w
        self._receipt_dir = receipt_dir
        self._operation_id = operation_id
        self._capability = capability
        self._nonce = nonce
        self._spec_paths = tuple(spec_paths)
        self._win_job = win_job
        self._lock = threading.Lock()
        self.reap_state: ReapState = "live"

    @property
    def stdout_path(self) -> Path:
        return self._receipt_dir / f"{self._operation_id}.stdout"

    @property
    def stderr_path(self) -> Path:
        return self._receipt_dir / f"{self._operation_id}.stderr"

    def poll(self) -> int | None:
        if self._win_job is not None:
            return None if self._win_job.running() else self._win_job.exit_code()
        assert self._proc is not None
        return self._proc.poll()

    def terminate_and_reap(self, *, timeout: float = 5.0) -> ReapState:
        with self._lock:
            if self.reap_state == "reaped":
                return self.reap_state
            self.reap_state = ReapMachine.transition(self.reap_state, "begin_reap")
            if self._win_job is not None:
                ok = self._win_job.cleanup(time.monotonic() + timeout)
                self._win_job.close()
                for path in self._spec_paths:
                    path.unlink(missing_ok=True)
                self.reap_state = ReapMachine.transition(self.reap_state, "reap_confirmed", verified_receipt=ok)
                return self.reap_state
            if self._ctrl_w is not None:
                try:
                    os.write(self._ctrl_w, b"cancel\n")
                except OSError:
                    pass
                try:
                    os.close(self._ctrl_w)
                except OSError:
                    pass
                self._ctrl_w = None
            assert self._proc is not None
            try:
                self._proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    self._proc.kill()
                    self._proc.wait(timeout=1.0)
                except OSError:
                    pass
            receipt_path = self._receipt_dir / f"{self._operation_id}.json"
            verified = self._proc.returncode == 0 and verify_receipt(
                receipt_path,
                capability=self._capability,
                expected_facts={
                    "operation_id": self._operation_id,
                    "nonce": self._nonce,
                    "tree_cleanup": "confirmed",
                },
            )
            self.reap_state = ReapMachine.transition(self.reap_state, "reap_confirmed", verified_receipt=verified)
            for p in (receipt_path, *self._spec_paths):
                p.unlink(missing_ok=True)
            return self.reap_state


def spawn_guarded_process(
    argv: Sequence[str],
    *,
    cwd: str | Path,
    env: Mapping[str, str] | None = None,
    receipt_dir: str | Path,
    operation_id: str | None = None,
    timeout_seconds: float | None = None,
) -> GuardedProcess:
    """Spawn a background process inside an OS subreaper/Job guard with verifiable reap receipt."""
    cmd = [str(a) for a in argv]
    if not cmd:
        raise ValueError("argv cannot be empty")
    clean_env = sanitize_env(extra_env=env)
    work_dir = str(Path(cwd).resolve())
    r_dir = Path(receipt_dir)
    r_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    op_id = operation_id or secrets.token_hex(12)
    cap = secrets.token_hex(32)
    nonce = secrets.token_hex(16)

    if os.name == "nt":
        from ._windows_job import NativeJob

        op_id = secrets.token_hex(12)
        paths = (r_dir / f"{op_id}.stdout", r_dir / f"{op_id}.stderr")
        try:
            with paths[0].open("wb") as stdout, paths[1].open("wb") as stderr:
                job = NativeJob(cmd, cwd=work_dir, env=clean_env, stdout_fd=stdout.fileno(), stderr_fd=stderr.fileno())
            try:
                job.resume()
            except BaseException:
                job.close()
                raise
        except BaseException:
            for path in paths:
                path.unlink(missing_ok=True)
            raise
        return GuardedProcess(
            proc=None,
            ctrl_w=None,
            receipt_dir=r_dir,
            operation_id=op_id,
            capability=cap,
            nonce=nonce,
            spec_paths=paths,
            win_job=job,
        )

    proc, ctrl_w, spec_paths = _spawn_posix_worker(
        cmd,
        cwd=work_dir,
        clean_env=clean_env,
        receipt_dir=r_dir,
        op_id=op_id,
        cap=cap,
        nonce=nonce,
        timeout_seconds=timeout_seconds,
    )
    return GuardedProcess(
        proc=proc,
        ctrl_w=ctrl_w,
        receipt_dir=r_dir,
        operation_id=op_id,
        capability=cap,
        nonce=nonce,
        spec_paths=spec_paths,
    )


def run_isolated_step(
    target_fn: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    step_meta: Mapping[str, Any],
    timeout_seconds: float | None = None,
    cancel_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Execute a @step(isolate_process=True) function in an isolated supervised child process."""
    with tempfile.TemporaryDirectory(prefix="sdk-isostep-") as tmp:
        tmp_dir = Path(tmp)
        payload_path = tmp_dir / "payload.pkl"
        result_path = tmp_dir / "result.pkl"
        src_root = str(Path(__file__).resolve().parents[2])
        pp_parts = [src_root]
        mod_name = getattr(target_fn, "__module__", "")
        mod = sys.modules.get(mod_name)
        mod_file = getattr(mod, "__file__", None) if mod is not None else None
        if mod_file:
            mod_dir = str(Path(mod_file).resolve().parent)
            if mod_dir not in pp_parts:
                pp_parts.append(mod_dir)
        old_pp = os.environ.get("PYTHONPATH", "")
        if old_pp:
            pp_parts.append(old_pp)
        child_pp = os.pathsep.join(pp_parts)

        fn_obj: Any = target_fn
        fn_file: str | None = None
        fn_name: str | None = None
        if mod_file and (
            mod_name == "__main__"
            or mod_name.startswith("_dispatcher_testrun_")
            or Path(mod_file).stem != mod_name.rsplit(".", 1)[-1]
        ):
            fn_obj = None
            fn_file = str(Path(mod_file).resolve())
            fn_name = str(getattr(target_fn, "__name__", ""))

        try:
            blob = pickle.dumps(
                {
                    "fn": fn_obj,
                    "fn_file": fn_file,
                    "fn_name": fn_name,
                    "args": args,
                    "kwargs": dict(kwargs),
                    "meta": dict(step_meta),
                }
            )
        except Exception as exc:
            raise ValueError(f"isolate_process=True requires a pickleable step function and inputs: {exc}") from exc
        payload_path.write_bytes(blob)
        res = run_supervised_subprocess(
            [sys.executable, "-m", "dispatcher_sdk.core._subreaper_worker", "--run-step", str(payload_path), str(result_path)],
            cwd=step_meta["workspace"],
            timeout_seconds=timeout_seconds,
            env={"PYTHONPATH": child_pp},
            cancel_check=cancel_check,
        )
        if res.timed_out:
            raise StepTimeoutError(
                f"isolated step exceeded hard timeout of {timeout_seconds}s",
                reaped=res.reaped,
                timed_out=True,
            )
        if res.cancelled:
            raise RuntimeError("isolated step cancelled")
        if not result_path.is_file():
            raise RuntimeError(
                f"isolated step exited abnormally (rc={res.returncode}): {res.stderr.strip() or res.stdout.strip()}"
            )
        out = pickle.loads(result_path.read_bytes())
        if not out["ok"]:
            raise _reconstruct_isolated_error(out["error"], reaped=res.reaped)
        return out


def _reconstruct_isolated_error(err: Mapping[str, Any], *, reaped: bool) -> BaseException:
    etype = str(err.get("type") or "RuntimeError")
    msg = str(err.get("message") or "")
    if etype == "StepTimeoutError":
        return StepTimeoutError(msg, reaped=reaped and bool(err.get("reaped", True)), timed_out=bool(err.get("timed_out", True)))
    if etype == "ValueError":
        return ValueError(msg)
    if etype == "PermissionError":
        return PermissionError(msg)
    if etype == "TimeoutError":
        return TimeoutError(msg)
    if etype == "FileNotFoundError":
        return FileNotFoundError(msg)
    if etype == "TypeError":
        return TypeError(msg)
    if etype == "KeyError":
        return KeyError(msg)
    try:
        from ..workflows import contracts as wf_contracts
        from . import errors as core_errors

        for mod in (wf_contracts, core_errors):
            cls = getattr(mod, etype, None)
            if isinstance(cls, type) and issubclass(cls, BaseException):
                exc_cls: Any = cls
                if etype == "DirtyWorkspaceError":
                    return exc_cls(msg, dirty_paths=err.get("dirty_paths") or ())
                if etype == "GitMergeConflictError":
                    return exc_cls(msg, conflicts=err.get("conflicts") or ())
                if etype == "WorkflowExecutionError":
                    return exc_cls(
                        msg,
                        ticket_id=err.get("ticket_id"),
                        error_type=err.get("error_type"),
                        details=err.get("details") or {},
                    )
                if etype == "RecoveryRequiredError":
                    return exc_cls(msg, intent_key=err.get("intent_key"), details=err.get("details") or {})
                if etype in ("AdapterError", "AdapterUnavailableError"):
                    return exc_cls(msg, code=err.get("code") or "adapter_error", details=err.get("details") or {})
                if etype == "BudgetError":
                    return exc_cls(msg, code=err.get("code") or "budget_exhausted")
                return exc_cls(msg)
    except Exception:
        pass
    return RuntimeError(f"{etype}: {msg}")


__all__ = [
    "ExecResult",
    "GuardedProcess",
    "receipt_signature",
    "run_isolated_step",
    "run_supervised_subprocess",
    "sanitize_env",
    "spawn_guarded_process",
    "verify_receipt",
]
