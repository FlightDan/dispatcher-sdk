"""Test package helpers, including Windows temporary-directory leak cleanup."""

from __future__ import annotations

import gc
import os
from pathlib import Path
import sys
import tempfile
import time


def _path_under(candidate: object, resolved_root: Path) -> bool:
    if not candidate:
        return False
    text = str(candidate)
    if text == ":memory:":
        return False
    try:
        resolved = Path(text).expanduser().resolve(strict=False)
        return resolved == resolved_root or resolved_root in resolved.parents
    except Exception:
        return False


def _close_app(app: object) -> None:
    try:
        app.close(timeout=5)
        return
    except Exception:
        pass
    for attr in ("_initialization_orchestrator", "orchestrator", "store", "budget", "workspace_ownership"):
        resource = getattr(app, attr, None)
        if resource is not None and hasattr(resource, "close"):
            try:
                resource.close()
            except Exception:
                pass
    if hasattr(app, "_release_host_lock"):
        try:
            app._release_host_lock()
        except Exception:
            pass


def _close_leaked_resources_under(root: str | os.PathLike[str]) -> None:
    """Best-effort top-down close of leaked SDK resources inside ``root`` on Windows."""
    resolved_root = Path(root).expanduser().resolve(strict=False)
    gc.collect()

    app_mod = sys.modules.get("dispatcher_sdk.agents.application")
    host_mod = sys.modules.get("dispatcher_sdk.orchestrator.host")
    orch_mod = sys.modules.get("dispatcher_sdk.orchestrator.engine")
    inbox_mod = sys.modules.get("dispatcher_sdk.orchestrator.inbox")
    runtime_mod = sys.modules.get("dispatcher_sdk.execution_kernel.runtime")
    settlement_mod = sys.modules.get("dispatcher_sdk.execution_kernel.settlement")
    sqlite_exec_mod = sys.modules.get("dispatcher_sdk.execution_kernel._sqlite_execution")
    sqlite_base_mod = sys.modules.get("dispatcher_sdk.execution_kernel._sqlite_base")
    storage_mod = sys.modules.get("dispatcher_sdk.storage_connection")

    app_cls = getattr(app_mod, "AgentApp", None) if app_mod is not None else None
    host_cls = getattr(host_mod, "OrchestratorHost", None) if host_mod is not None else None
    orch_cls = getattr(orch_mod, "Orchestrator", None) if orch_mod is not None else None
    inbox_cls = getattr(inbox_mod, "NotificationInbox", None) if inbox_mod is not None else None
    runtime_cls = getattr(runtime_mod, "Runtime", None) if runtime_mod is not None else None
    kernel_cls = getattr(sqlite_exec_mod, "SQLiteKernel", None) if sqlite_exec_mod is not None else None

    apps: dict[int, object] = {}
    hosts: list[object] = []
    orchestrators: list[object] = []
    inboxes: list[object] = []
    runtimes: list[object] = []
    kernels: list[object] = []

    if app_mod is not None:
        for mapping_name in ("_HOSTS", "_INITIALIZING_APPS"):
            mapping = getattr(app_mod, mapping_name, None)
            if mapping is not None:
                try:
                    for app in list(mapping.values()):
                        if _path_under(getattr(app, "state_dir", None), resolved_root):
                            apps[id(app)] = app
                except Exception:
                    pass

    if any(cls is not None for cls in (app_cls, host_cls, orch_cls, inbox_cls, runtime_cls, kernel_cls)):
        for obj in gc.get_objects():
            if app_cls is not None and isinstance(obj, app_cls):
                if _path_under(getattr(obj, "state_dir", None), resolved_root):
                    apps[id(obj)] = obj
            elif host_cls is not None and isinstance(obj, host_cls):
                orch = getattr(obj, "orchestrator", None)
                if _path_under(getattr(orch, "db_path", None), resolved_root):
                    hosts.append(obj)
            elif orch_cls is not None and isinstance(obj, orch_cls):
                if _path_under(getattr(obj, "db_path", None), resolved_root):
                    orchestrators.append(obj)
            elif inbox_cls is not None and isinstance(obj, inbox_cls):
                if _path_under(getattr(obj, "db_path", None), resolved_root):
                    inboxes.append(obj)
            elif runtime_cls is not None and isinstance(obj, runtime_cls):
                kernel = getattr(obj, "kernel", None)
                if _path_under(getattr(kernel, "db_path", None), resolved_root):
                    runtimes.append(obj)
            elif kernel_cls is not None and isinstance(obj, kernel_cls):
                if _path_under(getattr(obj, "db_path", None), resolved_root):
                    kernels.append(obj)

    # 1. AgentApp owners first so shared hosts, orchestrators, and stores quiesce together.
    for app in apps.values():
        _close_app(app)

    # 2. OrchestratorHost, Orchestrator, and NotificationInbox before kernel/pool teardown.
    for host in hosts:
        try:
            host.stop(timeout=2.0)
        except Exception:
            pass
    for orch in orchestrators:
        try:
            orch.close()
        except Exception:
            pass
    for inbox in inboxes:
        try:
            inbox.close()
        except Exception:
            pass

    # 3. Runtime before settlement activations and raw SQLiteKernel handles.
    for rt in runtimes:
        try:
            rt.close(deadline=time.monotonic() + 2.0)
        except Exception:
            pass

    # 4. SettlementIntentActivation instances under root.
    if settlement_mod is not None:
        activations = getattr(settlement_mod, "_INTENT_ACTIVATIONS", None)
        if activations is not None:
            for activation in list(activations):
                journal = getattr(activation, "_journal", None)
                if _path_under(getattr(journal, "path", None), resolved_root) or _path_under(
                    getattr(journal, "kernel_path", None), resolved_root
                ):
                    try:
                        activation.close(deadline_at=time.monotonic() + 2.0)
                    except Exception:
                        pass

    # 5. SQLiteKernel instances (including failed initializations).
    for kernel in kernels:
        try:
            kernel.close()
        except Exception:
            pass
    if sqlite_base_mod is not None:
        failed = getattr(sqlite_base_mod, "_FAILED_SQLITE_INITIALIZATIONS", None)
        if isinstance(failed, dict):
            for kernel in list(failed.values()):
                if _path_under(getattr(kernel, "db_path", None), resolved_root):
                    conn = getattr(kernel, "_connection", None)
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass

    # 6. Close remaining live WAL pools last, then run a final GC pass.
    if storage_mod is not None and hasattr(storage_mod, "close_wal_pools_under"):
        try:
            storage_mod.close_wal_pools_under(resolved_root)
        except Exception:
            pass

    gc.collect()


if os.name == "nt" and not getattr(tempfile.TemporaryDirectory.cleanup, "_sdk_windows_cleanup_patched", False):
    _orig_td_cleanup = tempfile.TemporaryDirectory.cleanup

    def _windows_td_cleanup(self):
        try:
            return _orig_td_cleanup(self)
        except PermissionError:
            for attempt in range(3):
                _close_leaked_resources_under(self.name)
                try:
                    return _orig_td_cleanup(self)
                except PermissionError:
                    if attempt == 2:
                        raise
                    time.sleep(0.05)

    _windows_td_cleanup._sdk_windows_cleanup_patched = True  # type: ignore[attr-defined]
    tempfile.TemporaryDirectory.cleanup = _windows_td_cleanup  # type: ignore[method-assign]
