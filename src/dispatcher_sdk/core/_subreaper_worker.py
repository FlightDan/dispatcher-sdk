"""Child worker entrypoints for Linux subreaper process-tree reaping and isolated @step execution."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import ctypes
import importlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import pickle
import secrets
import selectors
import signal
import subprocess
import sys
import time
from typing import Any

if __package__:
    from .errors import canonical_json, receipt_signature
else:
    import importlib.util as _ilu

    _err_spec = _ilu.spec_from_file_location("_sdk_core_errors", str(Path(__file__).with_name("errors.py")))
    assert _err_spec is not None and _err_spec.loader is not None
    _err_mod = _ilu.module_from_spec(_err_spec)
    _err_spec.loader.exec_module(_err_mod)
    canonical_json = _err_mod.canonical_json
    receipt_signature = _err_mod.receipt_signature

_WAIT_ALL = 0x40000000


def _set_non_dumpable() -> None:
    if not sys.platform.startswith("linux"):
        return
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl(4, 0, 0, 0, 0)  # PR_SET_DUMPABLE = 0
    except OSError:
        pass


def _enable_linux_subreaper() -> bool:
    if not sys.platform.startswith("linux") or not Path("/proc/self/task").exists():
        return False
    libc = ctypes.CDLL(None, use_errno=True)
    value = ctypes.c_int()
    if libc.prctl(36, 1, 0, 0, 0) != 0:
        return False
    if libc.prctl(37, ctypes.byref(value), 0, 0, 0) != 0:
        return False
    return value.value == 1


def _linux_children() -> list[int]:
    try:
        text = Path("/proc/self/task", str(os.getpid()), "children").read_text(encoding="ascii")
        return [int(item) for item in text.split() if item.strip()]
    except OSError:
        return []


def _reap_linux_subtree(deadline: float) -> bool:
    if sys.platform != "linux":
        return False
    while True:
        try:
            while True:
                pid, _ = os.waitpid(-1, os.WNOHANG | _WAIT_ALL)
                if pid == 0:
                    break
        except ChildProcessError:
            return True
        for pid in _linux_children():
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)


def _write_signed_receipt(receipt_dir: Path, operation_id: str, capability: str, facts: Mapping[str, Any]) -> None:
    receipt_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    doc = {"facts": dict(facts), "tag": receipt_signature(capability, facts)}
    tmp = receipt_dir / f".guard-{operation_id}-{os.getpid()}-{secrets.token_hex(4)}"
    final = receipt_dir / f"{operation_id}.json"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(canonical_json(doc))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, final)
        dir_fd = os.open(receipt_dir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        tmp.unlink(missing_ok=True)


def _subreaper_exec_main(ctrl_fd: int, spec_fd: int) -> int:
    if sys.platform == "win32":
        raise NotImplementedError("the process-group worker requires POSIX")
    _set_non_dumpable()
    with os.fdopen(spec_fd, "rb") as spec_stream:
        spec_raw = spec_stream.read()
    spec = json.loads(spec_raw.decode("utf-8"))
    op_id = str(spec["operation_id"])
    capability = str(spec["capability"])
    nonce = str(spec["nonce"])
    receipt_dir = Path(spec["receipt_dir"])
    timeout_sec = spec.get("timeout_seconds")
    subreaper_ok = _enable_linux_subreaper()

    stop_requested = False
    timed_out = False
    cancelled = False
    wakeup_r, wakeup_w = os.pipe()
    os.set_blocking(wakeup_r, False)
    os.set_blocking(wakeup_w, False)
    old_wakeup = signal.set_wakeup_fd(wakeup_w, warn_on_full_buffer=False)
    prev_handlers: dict[int, Any] = {}

    def _on_signal(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested, cancelled
        stop_requested = True
        cancelled = True

    for sig_name in ("SIGTERM", "SIGINT", "SIGHUP"):
        sig = getattr(signal, sig_name, None)
        if sig is not None and signal.getsignal(sig) is not signal.SIG_IGN:
            prev_handlers[sig] = signal.signal(sig, _on_signal)

    rc = -9
    child: subprocess.Popen[bytes] | None = None
    cleaned = False
    prelaunch_error: dict[str, Any] | None = None
    try:
        with open(spec["stdout_path"], "wb") as out_f, open(spec["stderr_path"], "wb") as err_f:
            try:
                child = subprocess.Popen(
                    spec["argv"],
                    cwd=spec["cwd"],
                    env=spec["env"],
                    stdin=subprocess.DEVNULL,
                    stdout=out_f,
                    stderr=err_f,
                    close_fds=True,
                    start_new_session=not subreaper_ok,
                )
            except OSError as exc:
                prelaunch_error = {
                    "type": type(exc).__name__,
                    "errno": exc.errno,
                    "strerror": exc.strerror or str(exc),
                }
                child = None
            if child is not None:
                deadline = None if timeout_sec is None else time.monotonic() + float(timeout_sec)
                sel = selectors.DefaultSelector()
                try:
                    sel.register(ctrl_fd, selectors.EVENT_READ)
                    sel.register(wakeup_r, selectors.EVENT_READ)
                    while child.poll() is None and not stop_requested:
                        wait_t = 0.05
                        if deadline is not None:
                            rem = deadline - time.monotonic()
                            if rem <= 0:
                                timed_out = True
                                break
                            wait_t = min(wait_t, rem)
                        events = sel.select(timeout=wait_t)
                        for key, _ in events:
                            if key.fileobj == ctrl_fd:
                                try:
                                    msg = os.read(ctrl_fd, 64)
                                except OSError:
                                    msg = b""
                                if not msg or b"cancel" in msg:
                                    cancelled = True
                                elif b"timeout" in msg:
                                    timed_out = True
                                stop_requested = True
                                break
                            if key.fileobj == wakeup_r:
                                stop_requested = True
                                break
                finally:
                    sel.close()
                if child.poll() is None:
                    try:
                        if subreaper_ok:
                            child.kill()
                        else:
                            os.killpg(child.pid, signal.SIGKILL)
                    except OSError:
                        pass
                    rc = -9
                else:
                    rc = int(child.returncode)
    finally:
        if child is not None:
            if subreaper_ok:
                cleaned = _reap_linux_subtree(time.monotonic() + 5.0)
            else:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except OSError:
                    pass
                try:
                    child.wait(timeout=5.0)
                    cleaned = True
                except subprocess.TimeoutExpired:
                    cleaned = False
        else:
            cleaned = True

        Path(spec["meta_path"]).write_text(
            json.dumps(
                {
                    "returncode": rc,
                    "timed_out": timed_out,
                    "cancelled": cancelled,
                    "prelaunch_error": prelaunch_error,
                }
            ),
            encoding="utf-8",
        )
        if cleaned:
            _write_signed_receipt(
                receipt_dir,
                op_id,
                capability,
                {"operation_id": op_id, "nonce": nonce, "tree_cleanup": "confirmed"},
            )
        else:
            (receipt_dir / f"{op_id}.json").unlink(missing_ok=True)
        for sig, prev in prev_handlers.items():
            try:
                signal.signal(sig, prev)
            except Exception:
                pass
        try:
            signal.set_wakeup_fd(old_wakeup)
        except Exception:
            pass
        for fd in (wakeup_r, wakeup_w, ctrl_fd):
            try:
                os.close(fd)
            except OSError:
                pass
    return 0 if cleaned else 1


def _run_step_worker(payload_file: str, result_file: str) -> int:
    data = pickle.loads(Path(payload_file).read_bytes())
    fn = data["fn"]
    if fn is None and data.get("fn_file") and data.get("fn_name"):
        spec = importlib.util.spec_from_file_location("_sdk_isolated_user_mod", str(data["fn_file"]))
        if spec is None or spec.loader is None:
            raise RuntimeError(f"failed to load isolated step module from {data['fn_file']!r}")
        user_mod = importlib.util.module_from_spec(spec)
        sys.modules["_sdk_isolated_user_mod"] = user_mod
        spec.loader.exec_module(user_mod)
        fn = getattr(user_mod, str(data["fn_name"]))
    args = data["args"]
    kwargs = data["kwargs"]
    meta = data["meta"]
    try:
        ws_mod = importlib.import_module("dispatcher_sdk.workflows._dsl_core")
        blobs_mod = importlib.import_module("dispatcher_sdk.workspace.blobs")
        git_mod = importlib.import_module("dispatcher_sdk.workspace.git_store")
        blobs = blobs_mod.BlobStore(meta["blobs_dir"])
        git = git_mod.GitStore(meta["git_dir"])

        def _rebind(obj: Any) -> Any:
            cls_name = type(obj).__name__
            if cls_name == "ArtifactHandle" and hasattr(obj, "bind_store"):
                return obj.bind_store(blobs)
            if cls_name == "GitCommitRef" and hasattr(obj, "bind_store"):
                return obj.bind_store(git)
            if cls_name == "Snapshot" and hasattr(obj, "artifacts"):
                if getattr(obj, "git_commit", None) is not None:
                    obj.git_commit = obj.git_commit.bind_store(git)
                for k, v in list(obj.artifacts._items.items()):
                    obj.artifacts._items[k] = v.bind_store(blobs)
                return obj
            if isinstance(obj, list):
                return [_rebind(x) for x in obj]
            if isinstance(obj, tuple):
                return tuple(_rebind(x) for x in obj)
            if isinstance(obj, dict):
                return {k: _rebind(v) for k, v in obj.items()}
            return obj

        args = tuple(_rebind(x) for x in args)
        kwargs = {k: _rebind(v) for k, v in kwargs.items()}
        step_ctx = ws_mod.StepContext(
            ticket_id=meta["ticket_id"],
            rev=meta["rev"],
            workspace=Path(meta["workspace"]),
            blobs=blobs,
            git=git,
            base_sha=meta.get("base_sha"),
            rework_feedback=meta.get("rework_feedback"),
            session_id=meta.get("session_id"),
            declared_artifacts=meta.get("declared_artifacts", {}),
            decision_context=meta.get("decision_context"),
            role=meta.get("role", ""),
            ticket_kind=meta.get("ticket_kind", "task"),
            instance_key=meta.get("instance_key"),
            timeout_seconds=meta.get("timeout_seconds"),
        )
        if isinstance(fn, ws_mod.StepHandle):
            val = fn.invoke_direct(step_ctx, *args, **kwargs)
        else:
            val = fn(step_ctx, *args, **kwargs) if meta.get("wants_ctx") else fn(*args, **kwargs)
            if inspect.isawaitable(val):
                val = ws_mod._run_awaitable_sync(val)
        Path(result_file).write_bytes(
            pickle.dumps(
                {
                    "ok": True,
                    "value": val,
                    "published_artifacts": {k: v.to_dict() for k, v in step_ctx._published_artifacts.items()},
                    "bound_session_id": step_ctx._bound_session_id,
                }
            )
        )
        return 0
    except BaseException as exc:
        err_doc: dict[str, Any] = {
            "type": type(exc).__name__,
            "module": type(exc).__module__,
            "message": str(exc),
        }
        for attr in ("dirty_paths", "conflicts", "code", "ticket_id", "error_type", "details", "reaped", "timed_out", "intent_key"):
            if hasattr(exc, attr):
                v = getattr(exc, attr)
                err_doc[attr] = list(v) if isinstance(v, tuple) else v
        Path(result_file).write_bytes(pickle.dumps({"ok": False, "error": err_doc}))
        return 1


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) == 3 and args[0] == "--subreaper-exec":
        return _subreaper_exec_main(int(args[1]), int(args[2]))
    if len(args) == 3 and args[0] == "--run-step":
        return _run_step_worker(args[1], args[2])
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
