"""Whole-directory read-only inspection, pre-open validation, and upgrade for Agent state directories."""
from __future__ import annotations

from contextlib import closing
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import time
from typing import Any
from uuid import uuid4

from .._inspection import InspectionBudget
from ..application_budget import BudgetError
from ..execution_kernel._sqlite_schema import (
    KERNEL_STORAGE_SCHEMA_VERSION,
    existing_table_names,
    validate_schema as validate_kernel_schema,
)
from ..execution_kernel.errors import StorageIsolationError
from ..execution_kernel.settlement import SettlementBindingError
from ..maintenance import maintenance_lease
from ..orchestrator.contracts import OrchestrationError
from ..orchestrator.store import (
    ORCHESTRATOR_SCHEMA_VERSION,
    SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS,
    StoreMixin,
    _expected_orchestrator_schema_objects,
)
from ..storage import _has_chunked_orchestrator_content
from ..storage_migration import upgrade_storage
from . import dependency_delivery as delivery
from ._host_lock import acquire_host_lock
from .preflight import DiagnosticItem, _probe_lock_held
from .services import ServiceError, ServiceRegistry, preflight_service_store
from .store import (
    AGENT_SCHEMA_VERSION,
    _AGENT_CORE_TABLES,
    _AGENT_V2_INDEXES,
    _AGENT_V2_INDEX_NAMES,
)
from .task_instances import TaskInstanceError
from .triggers import TriggerError


class _PreWorkerCleanupReceipt:
    """Marks constructor failures proven to have started zero workers and closed storage cleanly."""

    __slots__ = ("confirmed",)

    def __init__(self) -> None:
        self.confirmed = False

    def confirm(self) -> None:
        self.confirmed = True


def _normalize_state_dir(state_dir: str | Path) -> Path:
    raw = Path(state_dir).absolute()
    if raw.is_symlink():
        return raw
    return raw.parent.resolve(strict=False) / raw.name


def _connect_ro(path: Path, *, timeout: float = 2.0) -> sqlite3.Connection:
    resolved = path.resolve(strict=True)
    has_sidecar = (
        os.path.lexists(str(resolved) + "-wal")
        or os.path.lexists(str(resolved) + "-shm")
        or os.path.lexists(str(resolved) + "-journal")
    )
    use_immutable = not has_sidecar and not _probe_lock_held(resolved.parent / "host.lock")
    uri = resolved.as_uri() + ("?mode=ro&immutable=1" if use_immutable else "?mode=ro")
    conn = sqlite3.connect(uri, uri=True, timeout=timeout)
    try:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("PRAGMA trusted_schema=OFF")
    except BaseException:
        conn.close()
        raise
    return conn


def _classify_sqlite_error(exc: sqlite3.Error, path: Path, label: str) -> DiagnosticItem:
    if isinstance(exc, sqlite3.OperationalError):
        low = str(exc).lower()
        unwritable = any(k in low for k in ("readonly", "permission", "unable to open", "attempt to write"))
        return DiagnosticItem(
            code="ENV_STATE_DIR_UNWRITABLE" if unwritable else "STORE_IO_ERROR",
            severity="error",
            message=f"{label} cannot be opened due to OS/SQLite operational error ({type(exc).__name__}: {exc})",
            path=str(path),
            help=(
                "Ensure the state directory and its SQLite files are readable/writable by the host OS user."
                if unwritable
                else "Wait for active SQLite locks or check filesystem I/O health."
            ),
        )
    return DiagnosticItem(
        code="STORE_CORRUPT",
        severity="error",
        message=f"{label} cannot be read as SQLite: {type(exc).__name__}",
        path=str(path),
        help="Verify file integrity and restore from backup if damaged.",
    )


def _file_wal_info(path: Path) -> tuple[bool, int]:
    wal_path = Path(str(path) + "-wal")
    try:
        st = wal_path.lstat()
        return True, int(st.st_size)
    except OSError:
        return False, 0


def _inspect_control_store(
    control_path: Path,
    diagnostics: list[DiagnosticItem],
    pending_steps: list[dict[str, Any]],
) -> dict[str, Any]:
    info: dict[str, Any] = {
        "path": str(control_path),
        "exists": False,
        "compatible": True,
        "upgrade_required": False,
        "agent_schema": "absent",
        "target_agent_schema": AGENT_SCHEMA_VERSION,
        "v2_indexes_complete": None,
        "service_schema": "absent",
        "dependency_schema": "absent",
        "task_schema": "absent",
        "trigger_schema": "absent",
    }
    try:
        st = control_path.lstat()
    except FileNotFoundError:
        return info
    info["exists"] = True
    if not stat.S_ISREG(st.st_mode):
        info["compatible"] = False
        info["agent_schema"] = "corrupt"
        diagnostics.append(
            DiagnosticItem(
                code="STORE_CORRUPT",
                severity="error",
                message=f"control.sqlite3 is not a regular file: {control_path}",
                path=str(control_path),
                help="Ensure control.sqlite3 is an untouched host-owned SQLite file, not a symlink or directory.",
            )
        )
        return info
    if os.name != "nt" and st.st_uid != os.getuid():
        info["compatible"] = False
        diagnostics.append(
            DiagnosticItem(
                code="ENV_STATE_DIR_UNWRITABLE",
                severity="error",
                message=f"control.sqlite3 is not owned by the current user: {control_path}",
                path=str(control_path),
                help="Restore ownership of the state directory to the host OS user.",
            )
        )
        return info

    try:
        with closing(_connect_ro(control_path)) as db:
            db.execute("BEGIN")
            all_objects = {
                row[0]
                for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                )
            }
            agent_tables = {
                row[0]
                for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'agent_%'"
                )
            }
            if not all_objects:
                info["compatible"] = False
                info["dependency_schema"] = "missing"
                diagnostics.append(
                    DiagnosticItem(
                        code="STORE_CORRUPT",
                        severity="error",
                        message=f"control.sqlite3 exists as an empty uninitialized file: {control_path}",
                        path=str(control_path),
                        help="Remove the empty uninitialized file if no run existed, or restore from backup.",
                    )
                )
                return info

            if "agent_schema" not in agent_tables or not (_AGENT_CORE_TABLES <= agent_tables):
                info["compatible"] = False
                info["agent_schema"] = "incomplete"
                diagnostics.append(
                    DiagnosticItem(
                        code="STORE_SCHEMA_INCOMPATIBLE",
                        severity="error",
                        message=f"control.sqlite3 has an incomplete core agent schema: {control_path}",
                        path=str(control_path),
                        help="Restore control.sqlite3 from a verified backup or keep the matching SDK deployment.",
                    )
                )
            else:
                versions = db.execute("SELECT version FROM agent_schema").fetchall()
                if len(versions) == 1 and versions[0][0] == 1:
                    info["compatible"] = False
                    info["upgrade_required"] = True
                    info["agent_schema"] = 1
                    info["v2_indexes_complete"] = False
                    pending_steps.append(
                        {
                            "component": "control_store",
                            "path": str(control_path),
                            "from_version": 1,
                            "target_version": AGENT_SCHEMA_VERSION,
                            "action": "upgrade_agent_store",
                            "cli": f"dispatcher-agents upgrade-state-dir --state-dir {control_path.parent}",
                        }
                    )
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_CONTROL_UPGRADE_REQUIRED",
                            severity="error",
                            message=(
                                f"control.sqlite3 uses agent_schema 1 (current release requires {AGENT_SCHEMA_VERSION})"
                            ),
                            path=str(control_path),
                            help=(
                                f"Stop the host and run 'dispatcher-agents upgrade-state-dir --state-dir {control_path.parent}' "
                                "or call upgrade_agent_state_dir(state_dir)."
                            ),
                        )
                    )
                elif len(versions) == 1 and versions[0][0] == AGENT_SCHEMA_VERSION:
                    info["agent_schema"] = AGENT_SCHEMA_VERSION
                    indexes = {
                        row[0]
                        for row in db.execute(
                            "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'agent_%'"
                        )
                    }
                    missing_idx = sorted(_AGENT_V2_INDEX_NAMES - indexes)
                    info["v2_indexes_complete"] = not missing_idx
                    if missing_idx:
                        info["compatible"] = False
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_SCHEMA_INCOMPATIBLE",
                                severity="error",
                                message=f"control.sqlite3 agent_schema {AGENT_SCHEMA_VERSION} is missing required indexes: {missing_idx}",
                                path=str(control_path),
                                help="Restore control.sqlite3 from backup; partial schema v2 index modification is unsupported.",
                            )
                        )
                else:
                    raw_ver = versions[0][0] if len(versions) == 1 else "invalid"
                    info["compatible"] = False
                    info["agent_schema"] = "unsupported"
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message=f"control.sqlite3 has unsupported agent_schema version {raw_ver!r} (expected {AGENT_SCHEMA_VERSION})",
                            path=str(control_path),
                            help="Use the matching SDK release for this control store.",
                        )
                    )

            service_tables = {t for t in agent_tables if t.startswith("agent_service")}
            if service_tables:
                if "agent_service_schema" not in service_tables:
                    info["compatible"] = False
                    info["service_schema"] = "incomplete"
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message="control.sqlite3 has incomplete service mailbox tables without agent_service_schema",
                            path=str(control_path),
                            help="Restore control.sqlite3 from backup.",
                        )
                    )
                else:
                    s_vers = db.execute("SELECT version FROM agent_service_schema").fetchall()
                    s_ver = s_vers[0][0] if len(s_vers) == 1 else None
                    if s_ver in (2, 3):
                        info["compatible"] = False
                        info["upgrade_required"] = True
                        info["service_schema"] = s_ver
                        pending_steps.append(
                            {
                                "component": "service_store",
                                "path": str(control_path),
                                "from_version": s_ver,
                                "target_version": 4,
                                "action": "upgrade_service_store",
                                "cli": f"dispatcher-agents upgrade-service-store --state-dir {control_path.parent} --from-version {s_ver}",
                            }
                        )
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_SERVICE_UPGRADE_REQUIRED",
                                severity="error",
                                message=f"control.sqlite3 service schema is v{s_ver} (current release requires v4)",
                                path=str(control_path),
                                help=(
                                    f"Stop the host and run 'dispatcher-agents upgrade-state-dir --state-dir {control_path.parent}' "
                                    f"or upgrade_service_store(state_dir, from_version={s_ver})."
                                ),
                            )
                        )
                    elif s_ver == 4:
                        try:
                            ServiceRegistry._validate_v4(db)
                            info["service_schema"] = 4
                        except ServiceError as exc:
                            info["compatible"] = False
                            info["service_schema"] = "unsupported"
                            diagnostics.append(
                                DiagnosticItem(
                                    code="STORE_SCHEMA_INCOMPATIBLE",
                                    severity="error",
                                    message=f"control.sqlite3 service schema v4 validation failed: {exc}",
                                    path=str(control_path),
                                    help="Restore control.sqlite3 from backup.",
                                )
                            )
                    else:
                        info["compatible"] = False
                        info["service_schema"] = "unsupported"
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_SCHEMA_INCOMPATIBLE",
                                severity="error",
                                message=f"control.sqlite3 has unsupported service schema version {s_ver!r}",
                                path=str(control_path),
                                help="Use the matching SDK release for this control store.",
                            )
                        )

            dep_objs = delivery._objects(db)
            if not dep_objs:
                info["compatible"] = False
                info["upgrade_required"] = True
                info["dependency_schema"] = "missing"
                pending_steps.append(
                    {
                        "component": "dependency_store",
                        "path": str(control_path),
                        "from_version": 0,
                        "target_version": 1,
                        "action": "upgrade_dependency_store",
                        "cli": f"dispatcher-agents upgrade-dependency-store --state-dir {control_path.parent} --from-version 1",
                    }
                )
                diagnostics.append(
                    DiagnosticItem(
                        code="STORE_DEPENDENCY_UPGRADE_REQUIRED",
                        severity="error",
                        message="control.sqlite3 is missing dependency delivery tables (v1 required)",
                        path=str(control_path),
                        help=(
                            f"Stop the host and run 'dispatcher-agents upgrade-state-dir --state-dir {control_path.parent}' "
                            "or upgrade_dependency_store(state_dir, from_version=1)."
                        ),
                    )
                )
            else:
                try:
                    delivery._validate(db)
                    delivery.validate_plan_modes(db)
                    info["dependency_schema"] = 1
                except delivery.DependencyDeliveryError as exc:
                    info["compatible"] = False
                    info["dependency_schema"] = "unsupported"
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message=f"control.sqlite3 dependency schema validation failed: {exc}",
                            path=str(control_path),
                            help="Restore control.sqlite3 from backup or keep the matching SDK deployment.",
                        )
                    )

            if "agent_task_schema" in agent_tables:
                t_vers = db.execute("SELECT version FROM agent_task_schema").fetchall()
                if t_vers == [(1,)]:
                    info["task_schema"] = 1
                else:
                    info["compatible"] = False
                    info["task_schema"] = "unsupported"
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message="control.sqlite3 has unsupported agent_task_schema",
                            path=str(control_path),
                            help="Use the matching SDK release for this state directory.",
                        )
                    )
            if "agent_trigger_schema" in agent_tables:
                tr_vers = db.execute("SELECT version FROM agent_trigger_schema").fetchall()
                if tr_vers == [(1,)]:
                    info["trigger_schema"] = 1
                else:
                    info["compatible"] = False
                    info["trigger_schema"] = "unsupported"
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message="control.sqlite3 has unsupported agent_trigger_schema",
                            path=str(control_path),
                            help="Use the matching SDK release for this state directory.",
                        )
                    )
    except sqlite3.DatabaseError as exc:
        info["compatible"] = False
        info["agent_schema"] = "io_error" if isinstance(exc, sqlite3.OperationalError) else "corrupt"
        diagnostics.append(_classify_sqlite_error(exc, control_path, "control.sqlite3"))
    return info


def _inspect_budget_and_knowledge(
    state_dir: Path,
    diagnostics: list[DiagnosticItem],
) -> tuple[dict[str, Any], dict[str, Any]]:
    budget_path = state_dir / "budget.sqlite3"
    budget_info: dict[str, Any] = {
        "path": str(budget_path),
        "exists": False,
        "compatible": True,
        "budget_schema": "absent",
        "target_budget_schema": 4,
    }
    try:
        bst = budget_path.lstat()
        budget_info["exists"] = True
        if not stat.S_ISREG(bst.st_mode):
            budget_info["compatible"] = False
            budget_info["budget_schema"] = "corrupt"
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_CORRUPT",
                    severity="error",
                    message=f"budget.sqlite3 is not a regular file: {budget_path}",
                    path=str(budget_path),
                    help="Ensure budget.sqlite3 is a regular SQLite file.",
                )
            )
        elif bst.st_size > 0:
            with closing(_connect_ro(budget_path)) as db:
                db.execute("BEGIN")
                names = {
                    row[0]
                    for row in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name IN ("
                        "'application_budget_meta','application_budgets','application_reservations',"
                        "'application_budget_imports','application_budget_archive',"
                        "'application_budget_archive_totals','application_budget_groups')"
                    )
                }
                if names:
                    required = {"application_budget_meta", "application_budgets", "application_reservations"}
                    if "application_budget_meta" not in names:
                        raise BudgetError("incomplete application budget schema")
                    ver = db.execute("SELECT version FROM application_budget_meta").fetchall()
                    expected = required if ver == [(1,)] else required | {"application_budget_imports"}
                    if ver in ([(3,)], [(4,)]):
                        expected |= {"application_budget_archive", "application_budget_archive_totals"}
                    if ver == [(4,)]:
                        expected.add("application_budget_groups")
                    if ver not in ([(1,)], [(2,)], [(3,)], [(4,)]) or names != expected:
                        raise BudgetError("unsupported or incomplete application budget schema")
                    budget_info["budget_schema"] = int(ver[0][0])
    except FileNotFoundError:
        pass
    except (BudgetError, sqlite3.DatabaseError) as exc:
        budget_info["compatible"] = False
        if isinstance(exc, BudgetError):
            budget_info["budget_schema"] = "unsupported"
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_SCHEMA_INCOMPATIBLE",
                    severity="error",
                    message=f"budget.sqlite3 validation failed: {exc}",
                    path=str(budget_path),
                    help="Restore budget.sqlite3 from backup or use the matching SDK deployment.",
                )
            )
        else:
            budget_info["budget_schema"] = "io_error" if isinstance(exc, sqlite3.OperationalError) else "corrupt"
            diagnostics.append(_classify_sqlite_error(exc, budget_path, "budget.sqlite3"))

    knowledge_path = state_dir / "knowledge.sqlite3"
    knowledge_info: dict[str, Any] = {
        "path": str(knowledge_path),
        "exists": False,
        "compatible": True,
        "knowledge_schema": "absent",
        "target_knowledge_schema": 1,
    }
    try:
        kst = knowledge_path.lstat()
        knowledge_info["exists"] = True
        if not stat.S_ISREG(kst.st_mode):
            knowledge_info["compatible"] = False
            knowledge_info["knowledge_schema"] = "corrupt"
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_CORRUPT",
                    severity="error",
                    message=f"knowledge.sqlite3 is not a regular file: {knowledge_path}",
                    path=str(knowledge_path),
                    help="Ensure knowledge.sqlite3 is a regular SQLite file.",
                )
            )
        elif kst.st_size > 0:
            with closing(_connect_ro(knowledge_path)) as db:
                db.execute("BEGIN")
                objs = db.execute("SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").fetchall()
                if objs:
                    vers = db.execute("SELECT version FROM knowledge_schema").fetchall()
                    if vers != [(1,)]:
                        raise ValueError(f"unsupported knowledge schema {vers!r}")
                    db.execute("SELECT name, version, value FROM knowledge_versions LIMIT 0")
                    knowledge_info["knowledge_schema"] = 1
    except FileNotFoundError:
        pass
    except (ValueError, sqlite3.DatabaseError) as exc:
        knowledge_info["compatible"] = False
        if isinstance(exc, ValueError):
            knowledge_info["knowledge_schema"] = "unsupported"
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_SCHEMA_INCOMPATIBLE",
                    severity="error",
                    message=f"knowledge.sqlite3 validation failed: {exc}",
                    path=str(knowledge_path),
                    help="Restore knowledge.sqlite3 from backup or use the matching SDK deployment.",
                )
            )
        else:
            knowledge_info["knowledge_schema"] = "io_error" if isinstance(exc, sqlite3.OperationalError) else "corrupt"
            diagnostics.append(_classify_sqlite_error(exc, knowledge_path, "knowledge.sqlite3"))

    return budget_info, knowledge_info


def _inspect_execution_and_journals(
    state_dir: Path,
    diagnostics: list[DiagnosticItem],
    pending_steps: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    exec_path = state_dir / "execution.sqlite3"
    resolved_exec = str(exec_path.resolve(strict=False))
    wal_present, wal_bytes = _file_wal_info(exec_path)
    exec_info: dict[str, Any] = {
        "path": str(exec_path),
        "resolved_path": resolved_exec,
        "exists": False,
        "compatible": True,
        "upgrade_required": False,
        "orchestrator_schema": "absent",
        "orchestrator_content_format": None,
        "target_orchestrator_schema": ORCHESTRATOR_SCHEMA_VERSION,
        "kernel_schema": "absent",
        "target_kernel_schema": KERNEL_STORAGE_SCHEMA_VERSION,
        "sandbox_registry_schema": "absent",
        "kernel_store_id": None,
        "runtime_source_id": None,
        "has_executions": False,
        "wal_present": wal_present,
        "wal_bytes": wal_bytes,
    }
    journals_info: dict[str, Any] = {
        "delivery": {
            "path": str(state_dir / "execution.sqlite3.delivery.sqlite3"),
            "exists": False,
            "compatible": True,
            "version": "absent",
            "bound_kernel_path": None,
            "bound_journal_path": None,
            "path_matches_state_dir": None,
        },
        "settlements": {
            "path": str(state_dir / "execution.sqlite3.settlements.sqlite3"),
            "exists": False,
            "compatible": True,
            "version": "absent",
            "bound_kernel_path": None,
            "path_matches_state_dir": None,
        },
        "observations": {
            "path": str(state_dir / "execution.sqlite3.observations.sqlite3"),
            "exists": False,
            "compatible": True,
            "version": "absent",
            "bound_kernel_path": None,
            "path_matches_state_dir": None,
        },
    }

    try:
        est = exec_path.lstat()
    except FileNotFoundError:
        return exec_info, journals_info
    exec_info["exists"] = True
    if not stat.S_ISREG(est.st_mode):
        exec_info["compatible"] = False
        exec_info["kernel_schema"] = "corrupt"
        diagnostics.append(
            DiagnosticItem(
                code="STORE_CORRUPT",
                severity="error",
                message=f"execution.sqlite3 is not a regular file: {exec_path}",
                path=str(exec_path),
                help="Ensure execution.sqlite3 is a regular SQLite database file.",
            )
        )
        return exec_info, journals_info

    orch_upgrade_from: int | None = None
    kernel_upgrade_from: int | None = None
    try:
        with closing(_connect_ro(exec_path)) as db:
            db.execute("BEGIN")
            tables = existing_table_names(db)
            sdk_tables = {t for t in tables if t.startswith("sdk_")}
            kernel_tables = {t for t in tables if t.startswith("kernel_")}

            if sdk_tables:
                if "sdk_schema_meta" not in sdk_tables:
                    exec_info["compatible"] = False
                    exec_info["orchestrator_schema"] = "unsupported"
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message="execution.sqlite3 has unversioned sdk_* tables",
                            path=str(exec_path),
                            help="Preserve the original deployment or restore from a supported backup.",
                        )
                    )
                else:
                    marker = db.execute("SELECT component,version FROM sdk_schema_meta").fetchall()
                    o_ver = (
                        marker[0][1]
                        if len(marker) == 1 and marker[0][0] == "orchestrator" and type(marker[0][1]) is int
                        else None
                    )
                    if o_ver in SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS:
                        if StoreMixin._schema_objects(db) != _expected_orchestrator_schema_objects(o_ver):
                            exec_info["compatible"] = False
                            exec_info["orchestrator_schema"] = "unsupported"
                            diagnostics.append(
                                DiagnosticItem(
                                    code="STORE_SCHEMA_INCOMPATIBLE",
                                    severity="error",
                                    message=f"execution.sqlite3 Orchestrator schema differs from declared v{o_ver}",
                                    path=str(exec_path),
                                    help="Restore execution.sqlite3 from backup.",
                                )
                            )
                        else:
                            identity = db.execute(
                                "SELECT store_id,incarnation FROM sdk_storage_identity WHERE singleton=1"
                            ).fetchone()
                            clock = db.execute("SELECT mutation FROM sdk_storage_clock WHERE singleton=1").fetchone()
                            if (
                                identity is None
                                or any(type(v) is not str or not v for v in identity)
                                or clock is None
                                or type(clock[0]) is not int
                                or clock[0] < 0
                            ):
                                exec_info["compatible"] = False
                                exec_info["orchestrator_schema"] = "unsupported"
                                diagnostics.append(
                                    DiagnosticItem(
                                        code="STORE_SCHEMA_INCOMPATIBLE",
                                        severity="error",
                                        message="execution.sqlite3 Orchestrator storage identity or mutation clock is damaged",
                                        path=str(exec_path),
                                        help="Restore execution.sqlite3 from backup.",
                                    )
                                )
                            else:
                                exec_info["orchestrator_schema"] = o_ver
                                if o_ver >= 7:
                                    exec_info["orchestrator_content_format"] = "chunked"
                                else:
                                    has_chunks = _has_chunked_orchestrator_content(
                                        db, tables, InspectionBudget(2.0, None)
                                    )
                                    exec_info["orchestrator_content_format"] = "chunked" if has_chunks else "legacy"
                    elif o_ver in (2, 3, 4, 5):
                        exec_info["compatible"] = False
                        exec_info["upgrade_required"] = True
                        exec_info["orchestrator_schema"] = o_ver
                        orch_upgrade_from = o_ver
                    else:
                        exec_info["compatible"] = False
                        exec_info["orchestrator_schema"] = "unsupported"
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_SCHEMA_INCOMPATIBLE",
                                severity="error",
                                message=f"execution.sqlite3 has unsupported Orchestrator schema version {o_ver!r}",
                                path=str(exec_path),
                                help="Use the matching SDK deployment for this store.",
                            )
                        )

            if kernel_tables:
                if "kernel_executions" in kernel_tables:
                    exec_info["has_executions"] = (
                        db.execute("SELECT 1 FROM kernel_executions LIMIT 1").fetchone() is not None
                    )
                if "kernel_store_identity" in kernel_tables:
                    s_row = db.execute("SELECT store_id FROM kernel_store_identity WHERE singleton=1").fetchone()
                    if s_row is not None and type(s_row[0]) is str:
                        exec_info["kernel_store_id"] = s_row[0]
                if "runtime_sandbox_meta" in tables:
                    r_row = db.execute("SELECT version,store_id FROM runtime_sandbox_meta").fetchone()
                    if r_row is not None:
                        exec_info["sandbox_registry_schema"] = r_row[0]
                        if type(r_row[1]) is str:
                            exec_info["runtime_source_id"] = r_row[1]

                k_ver: int | None = None
                if "kernel_schema_meta" in kernel_tables:
                    k_rows = db.execute("SELECT component,schema_version FROM kernel_schema_meta").fetchall()
                    if len(k_rows) == 1 and k_rows[0][0] == "execution_kernel" and type(k_rows[0][1]) is int:
                        k_ver = int(k_rows[0][1])

                if k_ver == KERNEL_STORAGE_SCHEMA_VERSION:
                    try:
                        prev_factory = db.row_factory
                        db.row_factory = sqlite3.Row
                        try:
                            validate_kernel_schema(db, kernel_tables)
                        finally:
                            db.row_factory = prev_factory
                        exec_info["kernel_schema"] = KERNEL_STORAGE_SCHEMA_VERSION
                    except StorageIsolationError as exc:
                        exec_info["compatible"] = False
                        exec_info["kernel_schema"] = "unsupported"
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_SCHEMA_INCOMPATIBLE",
                                severity="error",
                                message=f"execution.sqlite3 Kernel schema v{k_ver} validation failed: {exc}",
                                path=str(exec_path),
                                help="Restore execution.sqlite3 from backup.",
                            )
                        )
                elif k_ver is not None and 2 <= k_ver < KERNEL_STORAGE_SCHEMA_VERSION:
                    exec_info["compatible"] = False
                    exec_info["upgrade_required"] = True
                    exec_info["kernel_schema"] = k_ver
                    kernel_upgrade_from = k_ver
                else:
                    exec_info["compatible"] = False
                    exec_info["kernel_schema"] = "unsupported"
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message=(
                                f"execution.sqlite3 has unsupported Kernel schema {k_ver!r} "
                                f"(expected {KERNEL_STORAGE_SCHEMA_VERSION})"
                            ),
                            path=str(exec_path),
                            help="Use the matching SDK release or restore from a verified backup.",
                        )
                    )
    except sqlite3.DatabaseError as exc:
        exec_info["compatible"] = False
        exec_info["kernel_schema"] = "io_error" if isinstance(exc, sqlite3.OperationalError) else "corrupt"
        diagnostics.append(_classify_sqlite_error(exc, exec_path, "execution.sqlite3"))
        return exec_info, journals_info

    bound_journals_present: list[str] = []
    kernel_store_id = exec_info["kernel_store_id"]
    runtime_source_id = exec_info["runtime_source_id"]

    # 1. Delivery journal (.delivery.sqlite3, v8)
    delivery_path = state_dir / "execution.sqlite3.delivery.sqlite3"
    resolved_delivery = str(delivery_path.resolve(strict=False))
    try:
        dst = delivery_path.lstat()
        journals_info["delivery"]["exists"] = True
        bound_journals_present.append(delivery_path.name)
        if not stat.S_ISREG(dst.st_mode):
            journals_info["delivery"]["compatible"] = False
            exec_info["compatible"] = False
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_CORRUPT",
                    severity="error",
                    message=f"delivery journal is not a regular file: {delivery_path}",
                    path=str(delivery_path),
                    help="Preserve the original regular .delivery.sqlite3 file.",
                )
            )
        else:
            with closing(_connect_ro(delivery_path)) as jdb:
                jdb.execute("BEGIN")
                meta = jdb.execute("SELECT singleton,version,source_id,kernel_path FROM settlement_meta").fetchall()
                ibind = jdb.execute(
                    "SELECT kernel_store_id,runtime_source_id,journal_path,journal_incarnation_id "
                    "FROM settlement_intent_binding"
                ).fetchall()
                if len(meta) != 1 or meta[0][0] != 1 or meta[0][1] != 8 or len(ibind) != 1:
                    journals_info["delivery"]["compatible"] = False
                    journals_info["delivery"]["version"] = meta[0][1] if len(meta) == 1 else "unsupported"
                    exec_info["compatible"] = False
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_JOURNAL_BINDING_MISMATCH",
                            severity="error",
                            message="execution.sqlite3.delivery.sqlite3 does not have a valid v8 provenance binding",
                            path=str(delivery_path),
                            help="Preserve the original v8 .delivery.sqlite3 companion journal generated with execution.sqlite3.",
                        )
                    )
                else:
                    journals_info["delivery"]["version"] = 8
                    bound_kpath = str(meta[0][3])
                    bound_jpath = str(ibind[0][2])
                    journals_info["delivery"]["bound_kernel_path"] = bound_kpath
                    journals_info["delivery"]["bound_journal_path"] = bound_jpath
                    path_ok = bound_kpath == resolved_exec and bound_jpath == resolved_delivery
                    id_ok = (
                        (kernel_store_id is None or ibind[0][0] == kernel_store_id)
                        and (
                            runtime_source_id is None
                            or (meta[0][2] == runtime_source_id and ibind[0][1] == runtime_source_id)
                        )
                    )
                    journals_info["delivery"]["path_matches_state_dir"] = path_ok
                    if not path_ok or not id_ok:
                        journals_info["delivery"]["compatible"] = False
                        exec_info["compatible"] = False
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_JOURNAL_BINDING_MISMATCH",
                                severity="error",
                                message=(
                                    f"execution.sqlite3.delivery.sqlite3 is bound to kernel_path={bound_kpath!r} "
                                    f"(current state_dir expects {resolved_exec!r})"
                                    if not path_ok
                                    else "execution.sqlite3.delivery.sqlite3 store_id/source_id does not match execution.sqlite3"
                                ),
                                path=str(delivery_path),
                                help=(
                                    "v8 provenance delivery journals are path- and identity-bound; upgrade or reopen "
                                    "at the original state_dir path rather than a relocated directory copy."
                                ),
                            )
                        )
    except FileNotFoundError:
        if exec_info["has_executions"]:
            journals_info["delivery"]["compatible"] = False
            journals_info["delivery"]["missing_for_nonempty_kernel"] = True
            exec_info["compatible"] = False
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_JOURNAL_MISSING",
                    severity="error",
                    message="execution.sqlite3.delivery.sqlite3 is missing while execution.sqlite3 has recorded executions",
                    path=str(delivery_path),
                    help="Restore the companion execution.sqlite3.delivery.sqlite3 journal alongside execution.sqlite3.",
                )
            )
    except sqlite3.DatabaseError as exc:
        journals_info["delivery"]["compatible"] = False
        exec_info["compatible"] = False
        diagnostics.append(_classify_sqlite_error(exc, delivery_path, "execution.sqlite3.delivery.sqlite3"))

    # 2. Settlements journal (.settlements.sqlite3, v4; v2/v3 copy-upgradable)
    settlements_path = state_dir / "execution.sqlite3.settlements.sqlite3"
    try:
        sst = settlements_path.lstat()
        journals_info["settlements"]["exists"] = True
        bound_journals_present.append(settlements_path.name)
        if not stat.S_ISREG(sst.st_mode):
            journals_info["settlements"]["compatible"] = False
            exec_info["compatible"] = False
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_CORRUPT",
                    severity="error",
                    message=f"settlements journal is not a regular file: {settlements_path}",
                    path=str(settlements_path),
                    help="Ensure execution.sqlite3.settlements.sqlite3 is a regular SQLite file.",
                )
            )
        elif sst.st_size > 0:
            with closing(_connect_ro(settlements_path)) as sdb:
                sdb.execute("BEGIN")
                if sdb.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone() is not None:
                    meta = sdb.execute("SELECT singleton,version,source_id,kernel_path FROM settlement_meta").fetchall()
                    if len(meta) != 1 or meta[0][0] != 1 or meta[0][1] not in (2, 3, 4):
                        journals_info["settlements"]["compatible"] = False
                        journals_info["settlements"]["version"] = meta[0][1] if len(meta) == 1 else "unsupported"
                        exec_info["compatible"] = False
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_SCHEMA_INCOMPATIBLE",
                                severity="error",
                                message="execution.sqlite3.settlements.sqlite3 has an unsupported schema version",
                                path=str(settlements_path),
                                help="Preserve the original v3/v4 settlements journal.",
                            )
                        )
                    else:
                        s_ver = int(meta[0][1])
                        bound_kpath = str(meta[0][3])
                        journals_info["settlements"]["version"] = s_ver
                        journals_info["settlements"]["bound_kernel_path"] = bound_kpath
                        path_ok = bound_kpath == resolved_exec
                        id_ok = runtime_source_id is None or meta[0][2] == runtime_source_id
                        journals_info["settlements"]["path_matches_state_dir"] = path_ok
                        if s_ver == 2:
                            journals_info["settlements"]["compatible"] = False
                            exec_info["compatible"] = False
                            diagnostics.append(
                                DiagnosticItem(
                                    code="STORE_EXECUTION_UPGRADE_REQUIRED",
                                    severity="error",
                                    message="execution.sqlite3.settlements.sqlite3 uses legacy schema v2 (copy_rebind_settlement required)",
                                    path=str(settlements_path),
                                    help="Upgrade v2 settlement journal via copy_rebind_settlement before starting.",
                                )
                            )
                        elif not path_ok or not id_ok:
                            journals_info["settlements"]["compatible"] = False
                            exec_info["compatible"] = False
                            diagnostics.append(
                                DiagnosticItem(
                                    code="STORE_JOURNAL_BINDING_MISMATCH",
                                    severity="error",
                                    message=(
                                        f"execution.sqlite3.settlements.sqlite3 is bound to kernel_path={bound_kpath!r} "
                                        f"(current state_dir expects {resolved_exec!r})"
                                        if not path_ok
                                        else "execution.sqlite3.settlements.sqlite3 source_id differs from execution.sqlite3"
                                    ),
                                    path=str(settlements_path),
                                    help="Keep state_dir at its original canonical path or rebind settlement journals.",
                                )
                            )
    except FileNotFoundError:
        pass
    except sqlite3.DatabaseError as exc:
        journals_info["settlements"]["compatible"] = False
        exec_info["compatible"] = False
        diagnostics.append(_classify_sqlite_error(exc, settlements_path, "execution.sqlite3.settlements.sqlite3"))

    # 3. Observations journal (.observations.sqlite3, v1)
    obs_path = state_dir / "execution.sqlite3.observations.sqlite3"
    try:
        ost = obs_path.lstat()
        journals_info["observations"]["exists"] = True
        bound_journals_present.append(obs_path.name)
        if not stat.S_ISREG(ost.st_mode):
            journals_info["observations"]["compatible"] = False
            exec_info["compatible"] = False
            diagnostics.append(
                DiagnosticItem(
                    code="STORE_CORRUPT",
                    severity="error",
                    message=f"observations journal is not a regular file: {obs_path}",
                    path=str(obs_path),
                    help="Ensure execution.sqlite3.observations.sqlite3 is a regular SQLite file.",
                )
            )
        elif ost.st_size > 0:
            with closing(_connect_ro(obs_path)) as odb:
                odb.execute("BEGIN")
                if odb.execute("SELECT 1 FROM sqlite_master WHERE name='obs_meta'").fetchone() is not None:
                    ometa = odb.execute("SELECT * FROM obs_meta").fetchall()
                    if len(ometa) != 1 or ometa[0][0] != 1 or ometa[0][1] != 1:
                        journals_info["observations"]["compatible"] = False
                        journals_info["observations"]["version"] = ometa[0][1] if len(ometa) == 1 else "unsupported"
                        exec_info["compatible"] = False
                        diagnostics.append(
                            DiagnosticItem(
                                code="STORE_SCHEMA_INCOMPATIBLE",
                                severity="error",
                                message="execution.sqlite3.observations.sqlite3 has an unsupported obs_meta version",
                                path=str(obs_path),
                                help="Restore observations journal from backup.",
                            )
                        )
                    else:
                        bound_kpath = str(ometa[0][2])
                        journals_info["observations"]["version"] = 1
                        journals_info["observations"]["bound_kernel_path"] = bound_kpath
                        path_ok = bound_kpath == resolved_exec
                        id_ok = runtime_source_id is None or ometa[0][3] == runtime_source_id
                        journals_info["observations"]["path_matches_state_dir"] = path_ok
                        if not path_ok or not id_ok:
                            journals_info["observations"]["compatible"] = False
                            exec_info["compatible"] = False
                            diagnostics.append(
                                DiagnosticItem(
                                    code="STORE_JOURNAL_BINDING_MISMATCH",
                                    severity="error",
                                    message=(
                                        f"execution.sqlite3.observations.sqlite3 is bound to kernel_path={bound_kpath!r} "
                                        f"(current state_dir expects {resolved_exec!r})"
                                        if not path_ok
                                        else "execution.sqlite3.observations.sqlite3 source_id differs from execution.sqlite3"
                                    ),
                                    path=str(obs_path),
                                    help="Keep state_dir at its original canonical path so path-bound journals remain valid.",
                                )
                            )
                elif odb.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is not None:
                    journals_info["observations"]["compatible"] = False
                    journals_info["observations"]["version"] = "unsupported"
                    exec_info["compatible"] = False
                    diagnostics.append(
                        DiagnosticItem(
                            code="STORE_SCHEMA_INCOMPATIBLE",
                            severity="error",
                            message="execution.sqlite3.observations.sqlite3 is missing obs_meta",
                            path=str(obs_path),
                            help="Restore observations journal from backup.",
                        )
                    )
    except FileNotFoundError:
        pass
    except sqlite3.DatabaseError as exc:
        journals_info["observations"]["compatible"] = False
        exec_info["compatible"] = False
        diagnostics.append(_classify_sqlite_error(exc, obs_path, "execution.sqlite3.observations.sqlite3"))

    if orch_upgrade_from is not None or kernel_upgrade_from is not None:
        parts = []
        if kernel_upgrade_from is not None:
            parts.append(f"Kernel schema {kernel_upgrade_from} -> {KERNEL_STORAGE_SCHEMA_VERSION}")
        if orch_upgrade_from is not None:
            parts.append(f"Orchestrator schema {orch_upgrade_from} -> {ORCHESTRATOR_SCHEMA_VERSION}")
        journal_note = (
            f" Path-bound companion journals ({', '.join(bound_journals_present)}) require in-place cutover at {resolved_exec}."
            if bound_journals_present
            else ""
        )
        pending_steps.append(
            {
                "component": "execution_store",
                "path": str(exec_path),
                "kernel_from_version": kernel_upgrade_from if kernel_upgrade_from is not None else exec_info["kernel_schema"],
                "kernel_target_version": KERNEL_STORAGE_SCHEMA_VERSION,
                "orchestrator_from_version": orch_upgrade_from if orch_upgrade_from is not None else exec_info["orchestrator_schema"],
                "orchestrator_target_version": ORCHESTRATOR_SCHEMA_VERSION,
                "path_bound_journals": bound_journals_present,
                "action": "upgrade_agent_state_dir",
                "cli": f"dispatcher-agents upgrade-state-dir --state-dir {state_dir}",
            }
        )
        diagnostics.append(
            DiagnosticItem(
                code="STORE_EXECUTION_UPGRADE_REQUIRED",
                severity="error",
                message=f"execution.sqlite3 requires explicit upgrade ({', '.join(parts)})." + journal_note,
                path=str(exec_path),
                help=(
                    f"Stop the host and run 'dispatcher-agents upgrade-state-dir --state-dir {state_dir}' "
                    "or call upgrade_agent_state_dir(state_dir)."
                ),
            )
        )

    return exec_info, journals_info


def inspect_agent_state_dir(
    state_dir: str | Path,
    *,
    check_lock: bool = True,
) -> dict[str, Any]:
    """Read-only whole-directory inspection of all Agent stores and path-bound journals.

    Never creates directories, files, or SQLite WAL/SHM sidecars.
    """
    sd = _normalize_state_dir(state_dir)
    diagnostics: list[DiagnosticItem] = []
    pending_steps: list[dict[str, Any]] = []
    exists = False
    locked = False

    if sd.is_symlink():
        diagnostics.append(
            DiagnosticItem(
                code="ENV_STATE_DIR_UNWRITABLE",
                severity="error",
                message=f"state directory must not be a symlink: {sd}",
                path=str(sd),
                help="Point --state-dir to a real host-owned directory.",
            )
        )
        return {
            "state_dir": str(sd),
            "exists": True,
            "locked": False,
            "compatible": False,
            "upgrade_required": False,
            "partial_upgrade_detected": False,
            "stores": {},
            "journals": {},
            "pending_steps": [],
            "diagnostics": diagnostics,
        }

    if not sd.exists():
        return {
            "state_dir": str(sd),
            "exists": False,
            "locked": False,
            "compatible": True,
            "upgrade_required": False,
            "partial_upgrade_detected": False,
            "stores": {
                "control": {"path": str(sd / "control.sqlite3"), "exists": False, "compatible": True, "agent_schema": "absent"},
                "execution": {"path": str(sd / "execution.sqlite3"), "exists": False, "compatible": True, "orchestrator_schema": "absent", "kernel_schema": "absent"},
                "budget": {"path": str(sd / "budget.sqlite3"), "exists": False, "compatible": True, "budget_schema": "absent"},
                "knowledge": {"path": str(sd / "knowledge.sqlite3"), "exists": False, "compatible": True, "knowledge_schema": "absent"},
            },
            "journals": {},
            "pending_steps": [],
            "diagnostics": diagnostics,
        }

    exists = True
    if not sd.is_dir():
        diagnostics.append(
            DiagnosticItem(
                code="ENV_STATE_DIR_UNWRITABLE",
                severity="error",
                message=f"state directory path exists and is not a directory: {sd}",
                path=str(sd),
                help="Choose a different --state-dir path or remove the conflicting file.",
            )
        )
        return {
            "state_dir": str(sd),
            "exists": True,
            "locked": False,
            "compatible": False,
            "upgrade_required": False,
            "partial_upgrade_detected": False,
            "stores": {},
            "journals": {},
            "pending_steps": [],
            "diagnostics": diagnostics,
        }

    if os.name != "nt":
        try:
            sd_st = sd.lstat()
            if sd_st.st_uid != os.getuid() or (sd_st.st_mode & 0o077):
                diagnostics.append(
                    DiagnosticItem(
                        code="ENV_STATE_DIR_UNWRITABLE",
                        severity="error",
                        message=f"state directory must be owner-only (0700): {sd}",
                        path=str(sd),
                        help=f"Run 'chmod 700 {sd}' or choose a private --state-dir.",
                    )
                )
        except OSError as exc:
            diagnostics.append(
                DiagnosticItem(
                    code="ENV_STATE_DIR_UNWRITABLE",
                    severity="error",
                    message=f"cannot inspect state directory {sd}: {exc}",
                    path=str(sd),
                    help="Check directory permissions or choose another --state-dir.",
                )
            )

    if check_lock and _probe_lock_held(sd / "host.lock"):
        locked = True
        diagnostics.append(
            DiagnosticItem(
                code="ENV_STATE_DIR_LOCKED",
                severity="error",
                message=f"state directory is currently locked by another running host: {sd}",
                path=str(sd / "host.lock"),
                help="Stop the existing host before running maintenance or opening a new host.",
            )
        )

    control_info = _inspect_control_store(sd / "control.sqlite3", diagnostics, pending_steps)
    budget_info, knowledge_info = _inspect_budget_and_knowledge(sd, diagnostics)
    exec_info, journals_info = _inspect_execution_and_journals(sd, diagnostics, pending_steps)

    control_current = (
        control_info["exists"]
        and control_info["agent_schema"] == AGENT_SCHEMA_VERSION
        and not control_info["upgrade_required"]
    )
    exec_current = (
        exec_info["exists"]
        and exec_info["kernel_schema"] == KERNEL_STORAGE_SCHEMA_VERSION
        and not exec_info["upgrade_required"]
    )
    partial_upgrade = bool(
        (control_current and exec_info["upgrade_required"])
        or (exec_current and control_info["upgrade_required"])
    )
    upgrade_required = bool(control_info["upgrade_required"] or exec_info["upgrade_required"])
    compatible = not any(item.severity == "error" for item in diagnostics)

    return {
        "state_dir": str(sd),
        "exists": exists,
        "locked": locked,
        "compatible": compatible,
        "upgrade_required": upgrade_required,
        "partial_upgrade_detected": partial_upgrade,
        "stores": {
            "control": control_info,
            "execution": exec_info,
            "budget": budget_info,
            "knowledge": knowledge_info,
        },
        "journals": journals_info,
        "pending_steps": pending_steps,
        "diagnostics": diagnostics,
    }


def validate_state_dir_before_open(
    state_dir: Path,
    *,
    has_external_orchestrator: bool = False,
) -> None:
    """Validate all existing stores in ``state_dir`` read-only before mutating the first store.

    Caller must already hold ``host.lock``. Raises the exact contract exception
    expected by callers without opening RW connections or writing epochs.
    """
    sd = _normalize_state_dir(state_dir)
    control_path = sd / "control.sqlite3"

    preflight_service_store(control_path)
    if control_path.exists() or control_path.is_symlink():
        delivery.preflight_dependency_store(control_path)

    diagnostics: list[DiagnosticItem] = []
    pending_steps: list[dict[str, Any]] = []
    control_info = _inspect_control_store(control_path, diagnostics, pending_steps)
    budget_info, knowledge_info = _inspect_budget_and_knowledge(sd, diagnostics)
    exec_info: dict[str, Any] | None = None
    journals_info: dict[str, Any] | None = None
    if not has_external_orchestrator:
        exec_info, journals_info = _inspect_execution_and_journals(sd, diagnostics, pending_steps)

    if control_info["exists"] and not control_info["compatible"]:
        if control_info["agent_schema"] == 1:
            extra = ""
            if exec_info is not None and exec_info.get("upgrade_required"):
                extra = (
                    f"; execution.sqlite3 also requires upgrade "
                    f"(kernel={exec_info['kernel_schema']}->{KERNEL_STORAGE_SCHEMA_VERSION}, "
                    f"orchestrator={exec_info['orchestrator_schema']}->{ORCHESTRATOR_SCHEMA_VERSION})"
                )
            raise ValueError(
                "unsupported agent control schema; explicit upgrade required "
                f"(call upgrade_agent_store or upgrade_agent_state_dir){extra}"
            )
        if control_info["v2_indexes_complete"] is False:
            raise ValueError("incomplete agent control schema v2 indexes")
        if control_info.get("task_schema") == "unsupported":
            raise TaskInstanceError("unsupported task instance schema")
        if control_info.get("trigger_schema") == "unsupported":
            raise TriggerError("unsupported trigger schema")
        raise ValueError("unsupported agent control schema; explicit upgrade required (call upgrade_agent_store)")

    if not budget_info["compatible"]:
        raise BudgetError("unsupported or incomplete application budget schema")

    if not knowledge_info["compatible"]:
        if knowledge_info["knowledge_schema"] == "unsupported":
            raise ValueError("unsupported knowledge schema; explicit upgrade required")
        raise ValueError("not a supported knowledge store")

    if exec_info is not None and journals_info is not None and exec_info["exists"]:
        if (
            exec_info["orchestrator_schema"] == "unsupported"
            or (
                isinstance(exec_info["orchestrator_schema"], int)
                and exec_info["orchestrator_schema"] not in SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS
            )
        ):
            raise OrchestrationError(
                "unsupported orchestration schema version; use an explicit copy upgrade (or upgrade_agent_state_dir)"
            )
        if exec_info["kernel_schema"] in ("corrupt", "io_error"):
            raise StorageIsolationError("execution.sqlite3 is corrupt or unreadable")
        if exec_info["kernel_schema"] == "unsupported" or (
            isinstance(exec_info["kernel_schema"], int)
            and exec_info["kernel_schema"] != KERNEL_STORAGE_SCHEMA_VERSION
        ):
            raise StorageIsolationError(
                f"incompatible execution-kernel schema object set "
                f"(found kernel schema {exec_info['kernel_schema']!r}, expected {KERNEL_STORAGE_SCHEMA_VERSION}; "
                "run upgrade_agent_state_dir on the stopped state directory)"
            )
        if not journals_info["delivery"]["compatible"]:
            if journals_info["delivery"].get("missing_for_nonempty_kernel"):
                raise SettlementBindingError("fresh settlement journal requires an empty Kernel execution history")
            raise SettlementBindingError(
                "execution.sqlite3.delivery.sqlite3 failed provenance or path binding validation"
            )
        if journals_info["settlements"]["exists"] and not journals_info["settlements"]["compatible"]:
            s_ver = journals_info["settlements"]["version"]
            if s_ver == 2:
                raise SettlementBindingError("settlement journal v2 requires explicit copy upgrade")
            raise SettlementBindingError(
                "execution.sqlite3.settlements.sqlite3 failed schema, integrity, or source/path binding validation"
            )
        if journals_info["observations"]["exists"] and not journals_info["observations"]["compatible"]:
            raise StorageIsolationError(
                "execution.sqlite3.observations.sqlite3 failed schema, integrity, or source/path binding validation"
            )


def _fsync_file(target: Path) -> None:
    # Windows FlushFileBuffers (os.fsync) rejects read-only handles (Errno 9).
    flags = os.O_RDWR | getattr(os, "O_BINARY", 0) | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(target, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_directory(target: Path) -> None:
    if os.name == "posix":
        dir_fd = os.open(target, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)


def _checkpoint_sqlite_truncate(db_path: Path, label: str) -> None:
    with closing(sqlite3.connect(db_path, timeout=10)) as ckpt_conn:
        ckpt_conn.execute("PRAGMA trusted_schema=OFF")
        mode_row = ckpt_conn.execute("PRAGMA journal_mode").fetchone()
        if mode_row is not None and str(mode_row[0]).lower() == "wal":
            ckpt_rows = ckpt_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
            if ckpt_rows and (ckpt_rows[0][0] != 0 or ckpt_rows[0][1] != ckpt_rows[0][2]):
                raise RuntimeError(
                    f"{label} WAL checkpoint did not flush all frames ({ckpt_rows!r}); ensure all readers exited"
                )


def _write_fresh_backup(src_path: Path, backup_base: Path) -> Path:
    dest = (
        backup_base
        if not os.path.lexists(backup_base)
        else backup_base.parent / f"{backup_base.name}.{int(time.time() * 1000)}-{uuid4().hex[:6]}"
    )
    tmp_dest = backup_base.parent / f".backup-staging-{os.getpid()}-{uuid4().hex[:8]}.sqlite3"
    try:
        with closing(sqlite3.connect(src_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)) as src_conn:
            with closing(sqlite3.connect(tmp_dest, timeout=10)) as dst_conn:
                src_conn.backup(dst_conn)
        if os.name != "nt":
            os.chmod(tmp_dest, 0o600)
        _fsync_file(tmp_dest)
        os.replace(tmp_dest, dest)
        _fsync_directory(backup_base.parent)
        return dest
    finally:
        tmp_dest.unlink(missing_ok=True)


def _clean_upgrade_orphans(target: Path) -> None:
    try:
        entries = list(os.scandir(target))
    except OSError:
        return
    for entry in entries:
        name = entry.name
        if (
            name.startswith(".execution-upgrade-")
            or name.startswith(".control-upgrade-")
            or name.startswith(".backup-staging-")
        ):
            try:
                Path(entry.path).unlink(missing_ok=True)
            except OSError:
                pass


def _upgrade_control_staged(control_path: Path, control_info: dict[str, Any]) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = []
    if not control_info["exists"]:
        return steps
    needs_service = control_info.get("service_schema") in (2, 3)
    needs_dep = control_info.get("dependency_schema") == "missing"
    needs_v2 = control_info.get("agent_schema") == 1
    if not (needs_service or needs_dep or needs_v2):
        return steps

    _checkpoint_sqlite_truncate(control_path, "control.sqlite3")
    backup_path = _write_fresh_backup(control_path, control_path.parent / "control.sqlite3.pre-upgrade-backup")
    staged_path = control_path.parent / f".control-upgrade-{os.getpid()}-{uuid4().hex[:8]}.sqlite3"
    try:
        shutil.copy2(control_path, staged_path)
        if os.name != "nt":
            os.chmod(staged_path, 0o600)
        db = sqlite3.connect(staged_path, timeout=10)
        try:
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("BEGIN IMMEDIATE")
            if needs_service:
                from_s = int(control_info["service_schema"])
                if from_s == 2:
                    ServiceRegistry._upgrade_v2(db)
                ServiceRegistry._upgrade_v3(db)
                steps.append(
                    {
                        "component": "service_store",
                        "from_version": from_s,
                        "version": 4,
                        "backup_path": str(backup_path),
                    }
                )
            if needs_dep:
                delivery._legacy_structure(db)
                delivery._validate_legacy_plans(db)
                delivery.initialize_dependency_store(db)
                db.execute(
                    """INSERT INTO agent_dependency_plan_modes(run_id,root_invocation_id,mode,ended,frozen_document)
                       SELECT run_id,root_invocation_id,'legacy_scan',closed,document FROM agent_plans"""
                )
                delivery.validate_plan_modes(db)
                delivery._validate(db)
                steps.append(
                    {
                        "component": "dependency_store",
                        "from_version": 0,
                        "version": 1,
                        "backup_path": str(backup_path),
                    }
                )
            if needs_v2:
                existing_tables = {
                    row[0]
                    for row in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'agent_%'"
                    )
                }
                missing_tables = _AGENT_CORE_TABLES - existing_tables
                if missing_tables:
                    raise ValueError(f"incomplete agent control schema; missing tables: {sorted(missing_tables)!r}")
                versions = db.execute("SELECT version FROM agent_schema").fetchall()
                if versions != [(1,)]:
                    raise ValueError("control.sqlite3 agent_schema changed unexpectedly during upgrade")
                for _, ddl in _AGENT_V2_INDEXES:
                    db.execute(ddl)
                db.execute("UPDATE agent_schema SET version=?", (AGENT_SCHEMA_VERSION,))
                steps.append(
                    {
                        "component": "control_store",
                        "from_version": 1,
                        "version": AGENT_SCHEMA_VERSION,
                        "indexes_created": len(_AGENT_V2_INDEXES),
                        "backup_path": str(backup_path),
                    }
                )
            db.commit()
        except BaseException:
            if db.in_transaction:
                db.rollback()
            raise
        finally:
            db.close()

        _checkpoint_sqlite_truncate(staged_path, "staged control.sqlite3")
        _fsync_file(staged_path)
        for suffix in ("-wal", "-shm", "-journal"):
            Path(str(control_path) + suffix).unlink(missing_ok=True)
        os.replace(staged_path, control_path)
        _fsync_directory(control_path.parent)
    finally:
        for suffix in ("", "-wal", "-shm", "-journal"):
            Path(str(staged_path) + suffix).unlink(missing_ok=True)
    return steps


def upgrade_agent_state_dir(
    state_dir: str | Path,
    *,
    upgrade_orchestrator_v7: bool = True,
) -> dict[str, Any]:
    """Upgrade all supported legacy databases in a stopped Agent state directory.

    Acquires the exclusive ``host.lock`` first, inspects every database and
    path-bound journal before mutating the first store, stages any ``execution.sqlite3``
    copy upgrade before cutover so companion ``.delivery.sqlite3`` / ``.settlements.sqlite3``
    / ``.observations.sqlite3`` retain their canonical path bindings, and then
    atomically stages and cuts over ``control.sqlite3``.
    """
    target = _normalize_state_dir(state_dir)
    info = target.lstat()
    if not stat.S_ISDIR(info.st_mode) or (
        os.name != "nt" and (info.st_uid != os.getuid() or (info.st_mode & 0o077))
    ):
        raise PermissionError("upgrade requires an existing private host state directory")

    lock_fd = acquire_host_lock(target)
    try:
        _clean_upgrade_orphans(target)
        before = inspect_agent_state_dir(target, check_lock=False)
        blocking_codes = {
            "STORE_CORRUPT",
            "STORE_IO_ERROR",
            "STORE_SCHEMA_INCOMPATIBLE",
            "STORE_JOURNAL_MISSING",
            "STORE_JOURNAL_BINDING_MISMATCH",
            "ENV_STATE_DIR_UNWRITABLE",
        }
        unrecoverable = [d for d in before["diagnostics"] if d.code in blocking_codes]
        if unrecoverable:
            summary = "; ".join(f"{d.code}: {d.message}" for d in unrecoverable)
            if any(d.code in {"STORE_JOURNAL_MISSING", "STORE_JOURNAL_BINDING_MISMATCH"} for d in unrecoverable):
                raise SettlementBindingError(f"cannot upgrade state directory with invalid journal bindings: {summary}")
            raise ValueError(f"cannot upgrade state directory due to incompatible or damaged stores: {summary}")

        if before["journals"].get("settlements", {}).get("version") == 2:
            raise SettlementBindingError(
                "execution.sqlite3.settlements.sqlite3 uses v2 schema; migrate via copy_rebind_settlement first"
            )

        executed_steps: list[dict[str, Any]] = []
        exec_info = before["stores"]["execution"]
        exec_path = target / "execution.sqlite3"
        should_upgrade_exec = exec_info["exists"] and (
            exec_info["upgrade_required"]
            or (upgrade_orchestrator_v7 and exec_info.get("orchestrator_schema") == 6)
        )

        # Stage and cut over execution.sqlite3 FIRST so if copy-upgrade fails,
        # neither execution.sqlite3 nor control.sqlite3 has been mutated.
        if should_upgrade_exec:
            staged_path = target / f".execution-upgrade-{os.getpid()}-{uuid4().hex[:8]}.sqlite3"
            try:
                with maintenance_lease(exec_path, "dispatcher-agents", "upgrade-agent-state-dir") as lease:
                    _checkpoint_sqlite_truncate(exec_path, "execution.sqlite3")
                    mig_report = upgrade_storage(exec_path, staged_path, lease=lease)
                    if os.name != "nt":
                        os.chmod(staged_path, 0o600)
                    lease.check(exec_path)
                    backup_path = _write_fresh_backup(
                        exec_path, target / "execution.sqlite3.pre-upgrade-backup"
                    )
                    for suffix in ("-wal", "-shm", "-journal"):
                        Path(str(exec_path) + suffix).unlink(missing_ok=True)
                    os.replace(staged_path, exec_path)
                    _fsync_directory(target)
                executed_steps.append(
                    {
                        "component": "execution_store",
                        "source_version": mig_report["source_version"],
                        "target_version": mig_report["target_version"],
                        "kernel_source_version": mig_report["kernel_source_version"],
                        "kernel_target_version": mig_report["kernel_target_version"],
                        "backup_path": str(backup_path),
                    }
                )
            finally:
                for suffix in ("", "-wal", "-shm", "-journal", ".sdk-lock", ".sdk-lock-anchor", ".sdk-maintenance.json"):
                    Path(str(staged_path) + suffix).unlink(missing_ok=True)

        control_info = before["stores"]["control"]
        if control_info["exists"] and control_info["upgrade_required"]:
            executed_steps.extend(_upgrade_control_staged(target / "control.sqlite3", control_info))

        after = inspect_agent_state_dir(target, check_lock=False)
        if not after["compatible"]:
            issues = "; ".join(f"{d.code}: {d.message}" for d in after["diagnostics"])
            raise RuntimeError(f"post-upgrade state directory verification failed: {issues}")

        return {
            "state_dir": str(target),
            "upgraded": bool(executed_steps),
            "steps": executed_steps,
            "before": {
                "compatible": before["compatible"],
                "upgrade_required": before["upgrade_required"],
                "partial_upgrade_detected": before["partial_upgrade_detected"],
                "control_schema": before["stores"]["control"]["agent_schema"],
                "orchestrator_schema": before["stores"]["execution"]["orchestrator_schema"],
                "kernel_schema": before["stores"]["execution"]["kernel_schema"],
            },
            "after": {
                "compatible": after["compatible"],
                "upgrade_required": after["upgrade_required"],
                "partial_upgrade_detected": after["partial_upgrade_detected"],
                "control_schema": after["stores"]["control"]["agent_schema"],
                "orchestrator_schema": after["stores"]["execution"]["orchestrator_schema"],
                "kernel_schema": after["stores"]["execution"]["kernel_schema"],
            },
        }
    finally:
        os.close(lock_fd)


__all__ = [
    "_PreWorkerCleanupReceipt",
    "inspect_agent_state_dir",
    "upgrade_agent_state_dir",
    "validate_state_dir_before_open",
]
