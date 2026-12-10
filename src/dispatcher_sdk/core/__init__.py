"""Cleanroom control-plane core: DBOS dual-backend DB, pure state machines, budget, process & workspace guards."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .budget import AdmissionController, BudgetLedger, BudgetSpec
    from .db import DatabaseManager, IntentRecord, active_dbos_url, metadata, upsert_row
    from .errors import (
        MAX_DB_HANDLE_BYTES,
        AdapterError,
        AdapterUnavailableError,
        AgentConflictError,
        BudgetError,
        DispatcherError,
        PermissionRevokedError,
        RecoveryRequiredError,
        StepTimeoutError,
        SubmissionConflictError,
        WorkspaceBusyError,
        assert_db_handle_size,
        canonical,
        canonical_json,
        digest,
    )
    from .machines import (
        BreakerVerdict,
        IntentEvent,
        IntentMachine,
        IntentState,
        MonotonicFence,
        ReapEvent,
        ReapMachine,
        ReapState,
        TicketLineageMachine,
    )
    from .process_guard import (
        ExecResult,
        GuardedProcess,
        receipt_signature,
        run_isolated_step,
        run_supervised_subprocess,
        sanitize_env,
        spawn_guarded_process,
        verify_receipt,
    )
    from .workspace_guard import (
        WorkspaceLockHandle,
        acquire_workspace_lock,
        preflight_workspace_roots,
    )

_SUBMODULES = frozenset({"budget", "db", "errors", "machines", "process_guard", "workspace_guard"})

_LAZY_EXPORTS: dict[str, str] = {
    "AdmissionController": ".budget",
    "BudgetLedger": ".budget",
    "BudgetSpec": ".budget",
    "metadata": "._tables",
    "DatabaseManager": ".db",
    "IntentRecord": ".db",
    "active_dbos_url": ".db",
    "upsert_row": ".db",
    "AdapterError": ".errors",
    "AdapterUnavailableError": ".errors",
    "AgentConflictError": ".errors",
    "BudgetError": ".errors",
    "DispatcherError": ".errors",
    "MAX_DB_HANDLE_BYTES": ".errors",
    "PermissionRevokedError": ".errors",
    "RecoveryRequiredError": ".errors",
    "StepTimeoutError": ".errors",
    "SubmissionConflictError": ".errors",
    "WorkspaceBusyError": ".errors",
    "assert_db_handle_size": ".errors",
    "canonical": ".errors",
    "canonical_json": ".errors",
    "digest": ".errors",
    "BreakerVerdict": ".machines",
    "IntentEvent": ".machines",
    "IntentMachine": ".machines",
    "IntentState": ".machines",
    "MonotonicFence": ".machines",
    "ReapEvent": ".machines",
    "ReapMachine": ".machines",
    "ReapState": ".machines",
    "TicketLineageMachine": ".machines",
    "ExecResult": ".process_guard",
    "GuardedProcess": ".process_guard",
    "receipt_signature": ".process_guard",
    "run_isolated_step": ".process_guard",
    "run_supervised_subprocess": ".process_guard",
    "sanitize_env": ".process_guard",
    "spawn_guarded_process": ".process_guard",
    "verify_receipt": ".process_guard",
    "WorkspaceLockHandle": ".workspace_guard",
    "acquire_workspace_lock": ".workspace_guard",
    "preflight_workspace_roots": ".workspace_guard",
}


def __getattr__(name: str) -> Any:
    mod_path = _LAZY_EXPORTS.get(name)
    if mod_path is not None:
        mod = importlib.import_module(mod_path, __name__)
        val = getattr(mod, name)
        globals()[name] = val
        return val
    if name in _SUBMODULES:
        mod = importlib.import_module(f".{name}", __name__)
        globals()[name] = mod
        return mod
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})


__all__ = [
    "AdapterError",
    "AdapterUnavailableError",
    "AdmissionController",
    "AgentConflictError",
    "BreakerVerdict",
    "BudgetError",
    "BudgetLedger",
    "BudgetSpec",
    "DatabaseManager",
    "DispatcherError",
    "ExecResult",
    "GuardedProcess",
    "IntentEvent",
    "IntentMachine",
    "IntentRecord",
    "IntentState",
    "MAX_DB_HANDLE_BYTES",
    "MonotonicFence",
    "PermissionRevokedError",
    "ReapEvent",
    "ReapMachine",
    "ReapState",
    "RecoveryRequiredError",
    "StepTimeoutError",
    "SubmissionConflictError",
    "TicketLineageMachine",
    "WorkspaceBusyError",
    "WorkspaceLockHandle",
    "acquire_workspace_lock",
    "active_dbos_url",
    "assert_db_handle_size",
    "canonical",
    "canonical_json",
    "digest",
    "metadata",
    "preflight_workspace_roots",
    "receipt_signature",
    "run_isolated_step",
    "run_supervised_subprocess",
    "sanitize_env",
    "spawn_guarded_process",
    "upsert_row",
    "verify_receipt",
]
