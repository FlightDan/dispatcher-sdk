"""Explicit SDK store copy upgrades and Orchestrator copy compaction.

These operations never modify or activate the source database.  They require a
live exclusive maintenance lease and publish only a fully validated new file.
The current implementation intentionally has no resumable large-store protocol;
a failed operation discards its private copy and must be restarted.
"""

from __future__ import annotations

from contextlib import closing
import errno
from functools import lru_cache
import os
from pathlib import Path
import shutil
import sqlite3
import time
from typing import Any, Callable
import uuid

from .content import decode_value, encode_value
from .execution_kernel._sqlite_schema import (
    KERNEL_STORAGE_SCHEMA_VERSION,
    KERNEL_TABLES,
    existing_table_names,
    upgrade_kernel_schema_v2_to_v3,
    upgrade_kernel_schema_v3_to_v4,
    upgrade_kernel_schema_v4_to_v5,
    upgrade_kernel_schema_v5_to_v6,
    upgrade_kernel_schema_v6_to_v7,
    upgrade_kernel_schema_v7_to_v8,
    upgrade_kernel_schema_v8_to_v9,
    upgrade_kernel_schema_v9_to_v10,
    upgrade_kernel_schema_v10_to_v11,
    upgrade_kernel_schema_v11_to_v12,
    upgrade_kernel_schema_v12_to_v13,
    upgrade_kernel_schema_v13_to_v14,
    upgrade_kernel_schema_v14_to_v15,
    validate_kernel_schema_v14,
    upgrade_kernel_schema_v15_to_v16,
    validate_kernel_schema_v15,
    upgrade_kernel_schema_v16_to_v17,
    validate_kernel_schema_v16,
    upgrade_kernel_schema_v17_to_v18,
    validate_kernel_schema_v17,
    upgrade_kernel_schema_v18_to_v19,
    validate_kernel_schema_v18,
    upgrade_kernel_schema_v19_to_v20,
    validate_kernel_schema_v19,
    validate_kernel_schema_v10,
    validate_kernel_schema_v11,
    validate_kernel_schema_v12,
    validate_kernel_schema_v13,
    validate_kernel_schema_v8,
    validate_kernel_schema_v9,
    validate_kernel_schema_v2,
    validate_kernel_schema_v3,
    validate_kernel_schema_v4,
    validate_kernel_schema_v5,
    validate_kernel_schema_v6,
    validate_kernel_schema_v7,
    validate_schema as validate_kernel_schema,
)
from .execution_kernel.errors import StorageIsolationError
from .maintenance import Lease
from .storage import _new_artifact
from .orchestrator.contracts import canonical
from .orchestrator.engine import Orchestrator
from .orchestrator.notifications import NotificationsMixin
from .orchestrator.results import ResultsMixin
from .orchestrator.store import (
    LEGACY_SCHEMA,
    ORCHESTRATOR_SCHEMA_VERSION,
    SCHEMA,
    SCHEMA_V3,
    SCHEMA_V4,
    SCHEMA_V4_INSTALL,
    SCHEMA_V5,
    SCHEMA_V6,
    SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS,
    StoreMixin,
    execute_schema,
    install_v5,
    install_v6,
    install_v7,
    initialize_storage_tracking,
)


_BATCH_SIZE = 256
_Failpoint = Callable[[str], None]


class StorageMigrationError(ValueError):
    """A store cannot be safely upgraded or compacted as requested."""


def _hit(failpoint: _Failpoint | None, stage: str) -> None:
    if failpoint is not None:
        failpoint(stage)


def _paths(source: str | Path, destination: str | Path) -> tuple[Path, Path]:
    source_path = Path(source).expanduser().resolve(strict=True)
    destination_path = Path(destination).expanduser().absolute()
    if source_path == destination_path.resolve(strict=False):
        raise StorageMigrationError("destination must be a new file, not the source")
    if destination_path.exists():
        raise FileExistsError(destination_path)
    return source_path, destination_path


def _source_footprint(path: Path) -> int:
    total = path.stat().st_size
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        try:
            total += sidecar.stat().st_size
        except FileNotFoundError:
            pass
    return total


def _space_precheck(source: Path, destination: Path) -> int:
    parent = destination.parent
    probe = parent
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    footprint = _source_footprint(source)
    # The private backup and SQLite's rewrite workspace may coexist.  This is
    # deliberately conservative and is still only a precheck, not a quota.
    required = max(footprint, 4096) * 2
    available = shutil.disk_usage(probe).free
    if available < required:
        raise OSError(
            errno.ENOSPC,
            f"copy operation needs at least {required} free bytes; {available} available",
            str(destination),
        )
    return required


def _open_read_only(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    connection.execute("PRAGMA trusted_schema=OFF")
    return connection


@lru_cache(maxsize=1)
def _legacy_schema_objects() -> dict[tuple[str, str], str]:
    with closing(sqlite3.connect(":memory:")) as reference:
        execute_schema(reference, LEGACY_SCHEMA)
        results = ResultsMixin()
        results.max_result_deliveries = 5
        results._init_results(reference)
        NotificationsMixin._init_notifications(reference)
        return StoreMixin._schema_objects(reference)


@lru_cache(maxsize=8)
def _versioned_schema_objects(version: int) -> dict[tuple[str, str], str]:
    schema = {3: SCHEMA_V3, 4: SCHEMA_V4, 5: SCHEMA_V5, 6: SCHEMA_V6}[version]
    with closing(sqlite3.connect(":memory:")) as reference:
        execute_schema(reference, schema)
        results = ResultsMixin()
        results.max_result_deliveries = 5
        results._init_results(reference)
        NotificationsMixin._init_notifications(reference)
        initialize_storage_tracking(reference)
        return StoreMixin._schema_objects(reference)


def _declared_version(connection: sqlite3.Connection) -> int:
    try:
        marker = connection.execute(
            "SELECT component,version FROM sdk_schema_meta"
        ).fetchall()
    except sqlite3.DatabaseError as exc:
        raise StorageMigrationError(
            "database has no declared Orchestrator schema"
        ) from exc
    if len(marker) != 1 or marker[0][0] != "orchestrator" or type(marker[0][1]) is not int:
        raise StorageMigrationError("invalid Orchestrator schema marker")
    return marker[0][1]


def _validate_legacy(connection: sqlite3.Connection) -> None:
    if _declared_version(connection) != 2:
        raise StorageMigrationError("upgrade_storage requires an exact schema v2 source")
    if StoreMixin._schema_objects(connection) != _legacy_schema_objects():
        raise StorageMigrationError(
            "schema v2 source differs from the supported legacy schema"
        )


def _validate_v3(connection: sqlite3.Connection) -> None:
    if _declared_version(connection) != 3:
        raise StorageMigrationError("upgrade requires an exact schema v3 source")
    if StoreMixin._schema_objects(connection) != _versioned_schema_objects(3):
        raise StorageMigrationError("schema v3 source differs from the supported layout")
    identity = connection.execute(
        "SELECT store_id,incarnation FROM sdk_storage_identity WHERE singleton=1"
    ).fetchone()
    clock = connection.execute(
        "SELECT mutation FROM sdk_storage_clock WHERE singleton=1"
    ).fetchone()
    if (identity is None or any(type(value) is not str or not value for value in identity)
            or clock is None or type(clock[0]) is not int or clock[0] < 0):
        raise StorageMigrationError("schema v3 storage identity or clock is invalid")


def _validate_v4(connection: sqlite3.Connection) -> None:
    if _declared_version(connection) != 4:
        raise StorageMigrationError("upgrade requires an exact schema v4 source")
    if StoreMixin._schema_objects(connection) != _versioned_schema_objects(4):
        raise StorageMigrationError("schema v4 source differs from the supported layout")
    identity = connection.execute(
        "SELECT store_id,incarnation FROM sdk_storage_identity WHERE singleton=1"
    ).fetchone()
    clock = connection.execute("SELECT mutation FROM sdk_storage_clock WHERE singleton=1").fetchone()
    if (identity is None or any(type(value) is not str or not value for value in identity)
            or clock is None or type(clock[0]) is not int or clock[0] < 0):
        raise StorageMigrationError("schema v4 storage identity or clock is invalid")


def _validate_v5(connection: sqlite3.Connection) -> None:
    if _declared_version(connection) != 5:
        raise StorageMigrationError("upgrade requires an exact schema v5 source")
    if StoreMixin._schema_objects(connection) != _versioned_schema_objects(5):
        raise StorageMigrationError("schema v5 source differs from the supported layout")
    identity = connection.execute("SELECT store_id,incarnation FROM sdk_storage_identity WHERE singleton=1").fetchone()
    clock = connection.execute("SELECT mutation FROM sdk_storage_clock WHERE singleton=1").fetchone()
    if (identity is None or any(type(value) is not str or not value for value in identity)
            or clock is None or type(clock[0]) is not int or clock[0] < 0):
        raise StorageMigrationError("schema v5 storage identity or clock is invalid")


def _validate_v6(connection: sqlite3.Connection) -> None:
    if _declared_version(connection) != 6:
        raise StorageMigrationError("upgrade requires an exact schema v6 source")
    if StoreMixin._schema_objects(connection) != _versioned_schema_objects(6):
        raise StorageMigrationError("schema v6 source differs from the supported layout")
    identity = connection.execute("SELECT store_id,incarnation FROM sdk_storage_identity WHERE singleton=1").fetchone()
    clock = connection.execute("SELECT mutation FROM sdk_storage_clock WHERE singleton=1").fetchone()
    if (identity is None or any(type(value) is not str or not value for value in identity)
            or clock is None or type(clock[0]) is not int or clock[0] < 0):
        raise StorageMigrationError("schema v6 storage identity or clock is invalid")


def _validate_current(connection: sqlite3.Connection, *, allow_supported: bool = False) -> int:
    declared = _declared_version(connection)
    allowed = SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS if allow_supported else (ORCHESTRATOR_SCHEMA_VERSION,)
    if declared not in allowed:
        raise StorageMigrationError(
            f"operation requires an exact schema v{ORCHESTRATOR_SCHEMA_VERSION} source"
        )
    try:
        Orchestrator.__new__(Orchestrator)._validate_existing_store(connection)
    except (ValueError, RuntimeError, sqlite3.DatabaseError) as exc:
        raise StorageMigrationError("current Orchestrator schema validation failed") from exc
    if _kernel_source_version(connection) not in {None, KERNEL_STORAGE_SCHEMA_VERSION}:
        raise StorageMigrationError("copied Kernel still has a historical schema")
    return declared


def _kernel_source_version(connection: sqlite3.Connection) -> int | None:
    names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
    if not names:
        return None
    try:
        marker = connection.execute(
            "SELECT component,schema_version FROM kernel_schema_meta"
        ).fetchall()
        if len(marker) != 1 or marker[0][0] != "execution_kernel":
            raise StorageMigrationError("invalid Kernel schema marker")
        version = marker[0][1]
        if type(version) is not int:
            raise StorageMigrationError("invalid Kernel schema version")
        if version == 2:
            validate_kernel_schema_v2(connection)
        elif version == 3:
            validate_kernel_schema_v3(connection)
        elif version == 4:
            validate_kernel_schema_v4(connection)
        elif version == 5:
            validate_kernel_schema_v5(connection)
        elif version == 6:
            validate_kernel_schema_v6(connection)
        elif version == 7:
            validate_kernel_schema_v7(connection)
        elif version == 8:
            validate_kernel_schema_v8(connection)
        elif version == 9:
            validate_kernel_schema_v9(connection)
        elif version == 10:
            validate_kernel_schema_v10(connection)
        elif version == 11:
            validate_kernel_schema_v11(connection)
        elif version == 12:
            validate_kernel_schema_v12(connection)
        elif version == 13:
            validate_kernel_schema_v13(connection)
        elif version == 14:
            validate_kernel_schema_v14(connection)
        elif version == 15:
            validate_kernel_schema_v15(connection)
        elif version == 16:
            validate_kernel_schema_v16(connection)
        elif version == 17:
            validate_kernel_schema_v17(connection)
        elif version == 18:
            validate_kernel_schema_v18(connection)
        elif version == 19:
            validate_kernel_schema_v19(connection)
        elif version == KERNEL_STORAGE_SCHEMA_VERSION:
            validate_kernel_schema(connection, names)
        else:
            raise StorageMigrationError("unsupported Kernel schema version")
        return version
    except (sqlite3.DatabaseError, StorageIsolationError) as error:
        raise StorageMigrationError("Kernel schema differs from its declared version") from error


def _backup(source: Path, target_path: Path) -> None:
    with closing(_open_read_only(source)) as source_connection:
        source_connection.execute("BEGIN")
        with closing(sqlite3.connect(target_path, timeout=30)) as target:
            source_connection.backup(target)
            target.execute("PRAGMA journal_mode=DELETE")
            target.commit()


def _install_v3(connection: sqlite3.Connection) -> None:
    connection.execute("BEGIN IMMEDIATE")
    try:
        connection.execute("DROP TABLE sdk_schema_meta")
        execute_schema(connection, SCHEMA_V3)
        results = ResultsMixin()
        results.max_result_deliveries = 5
        results._init_results(connection)
        NotificationsMixin._init_notifications(connection)
        # The clock row must exist before tracked writes begin.  Triggers are
        # installed only after every component-owned SDK table is present.
        connection.execute("INSERT INTO sdk_storage_clock VALUES(1,0)")
        initialize_storage_tracking(connection)
        connection.execute(
            "INSERT INTO sdk_schema_meta VALUES('orchestrator',?)",
            (3,),
        )
        connection.execute(
            "INSERT INTO sdk_storage_identity VALUES(1,?,?,?)",
            (uuid.uuid4().hex, uuid.uuid4().hex, time.time()),
        )
        # Legacy rows have no reliable creation time.  Leave retention times
        # unknown instead of fabricating age metadata.
        connection.execute("DELETE FROM sdk_retention_times")
        connection.execute(
            "INSERT INTO sdk_event_watermarks(run_id,high_water,expired_through) "
            "SELECT r.run_id,COALESCE(MAX(e.sequence),0),0 FROM sdk_runs r "
            "LEFT JOIN sdk_events e ON e.run_id=r.run_id GROUP BY r.run_id"
        )
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def _install_v4(connection: sqlite3.Connection) -> None:
    connection.execute("BEGIN IMMEDIATE")
    try:
        _validate_v3(connection)
        connection.execute("DROP TABLE sdk_schema_meta")
        execute_schema(connection, SCHEMA_V4_INSTALL)
        initialize_storage_tracking(connection)
        connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',?)",
                           (4,))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def _install_v5(connection: sqlite3.Connection) -> None:
    connection.execute("BEGIN IMMEDIATE")
    try:
        _validate_v4(connection)
        install_v5(connection)
        _validate_v5(connection)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def _install_v6(connection: sqlite3.Connection) -> None:
    connection.execute("BEGIN IMMEDIATE")
    try:
        _validate_v5(connection)
        install_v6(connection)
        _validate_v6(connection)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def _install_v7(connection: sqlite3.Connection) -> None:
    connection.execute("BEGIN IMMEDIATE")
    try:
        _validate_v6(connection)
        install_v7(connection)
        Orchestrator.__new__(Orchestrator)._validate_existing_store(connection)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def _convert_column(
    connection: sqlite3.Connection,
    table: str,
    column: str,
    where: str,
    parameters: tuple[Any, ...],
    source: Path,
    lease: Lease,
    failpoint: _Failpoint | None,
) -> int:
    converted = 0
    after_rowid = 0
    while True:
        lease.check(source)
        rows = connection.execute(
            f"SELECT rowid,{column} FROM {table} "
            f"WHERE rowid>? AND ({where}) ORDER BY rowid LIMIT ?",
            (after_rowid, *parameters, _BATCH_SIZE),
        ).fetchall()
        if not rows:
            return converted
        connection.execute("BEGIN IMMEDIATE")
        try:
            for rowid, raw in rows:
                after_rowid = rowid
                if raw is None:
                    continue
                logical = decode_value(connection, raw)
                encoded = encode_value(connection, logical)
                if canonical(decode_value(connection, encoded)) != canonical(logical):
                    raise StorageMigrationError(
                        f"logical validation failed for {table}.{column} rowid {rowid}"
                    )
                connection.execute(
                    f"UPDATE {table} SET {column}=? WHERE rowid=?", (encoded, rowid)
                )
                converted += 1
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        lease.check(source)
        _hit(failpoint, f"after_batch:{table}.{column}")


def _convert_legacy_values(
    connection: sqlite3.Connection,
    source: Path,
    lease: Lease,
    failpoint: _Failpoint | None,
) -> int:
    total = 0
    selected_roots = (
        "section='root' AND item_key IN ('application_state','input','definition')"
    )
    total += _convert_column(
        connection, "sdk_run_items", "value", selected_roots, (), source, lease, failpoint
    )
    total += _convert_column(
        connection, "sdk_run_history", "value", selected_roots, (), source, lease, failpoint
    )
    total += _convert_column(
        connection, "sdk_events", "payload", "1", (), source, lease, failpoint
    )
    for column in ("decision", "manifest", "application_state"):
        total += _convert_column(
            connection,
            "sdk_recoveries",
            column,
            f"{column} IS NOT NULL",
            (),
            source,
            lease,
            failpoint,
        )
    return total


def _quick_validate(
    connection: sqlite3.Connection,
    *,
    kernel_only: bool = False,
    allow_supported_orchestrator: bool = False,
) -> None:
    rows = connection.execute("PRAGMA quick_check").fetchall()
    if [tuple(row) for row in rows] != [("ok",)]:
        raise StorageMigrationError(
            "target SQLite integrity check failed: " + "; ".join(str(row[0]) for row in rows)
        )
    if kernel_only:
        if _kernel_source_version(connection) != KERNEL_STORAGE_SCHEMA_VERSION:
            raise StorageMigrationError("copied Kernel still has a historical schema")
    else:
        _validate_current(connection, allow_supported=allow_supported_orchestrator)
    # SQLite quick_check does not validate foreign keys. Inspect SDK-owned
    # tables individually so unrelated application tables remain outside
    # this copy operation's validation scope.
    tables = sorted(name for name in existing_table_names(connection)
                    if name.startswith(("kernel_", "sdk_")))
    for name in tables:
        quoted = '"' + name.replace('"', '""') + '"'
        try:
            violation = connection.execute(f"PRAGMA foreign_key_check({quoted})").fetchone()
        except sqlite3.DatabaseError as error:
            raise StorageMigrationError(f"cannot validate SDK foreign keys for {name!r}") from error
        if violation is not None:
            raise StorageMigrationError(
                f"SDK foreign key violation in {violation[0]!r}, row {violation[1]!r}, "
                f"references {violation[2]!r}, constraint {violation[3]!r}"
            )


def _report(
    operation: str,
    source: Path,
    destination: Path,
    before_bytes: int,
    required_bytes: int,
    source_version: int,
    converted_values: int = 0,
    kernel_source_version: int | None = None,
    component: str = "orchestrator",
    target_version: int | None = None,
) -> dict[str, Any]:
    resolved_target = (
        target_version
        if target_version is not None
        else (
            KERNEL_STORAGE_SCHEMA_VERSION
            if component == "execution_kernel"
            else ORCHESTRATOR_SCHEMA_VERSION
        )
    )
    return {
        "operation": operation,
        "component": component,
        "source": str(source),
        "destination": str(destination),
        "before_bytes": before_bytes,
        "after_bytes": destination.stat().st_size,
        "space_precheck_bytes": required_bytes,
        "source_version": source_version,
        "target_version": resolved_target,
        "from_schema": source_version,
        "to_schema": resolved_target,
        "kernel_source_version": kernel_source_version,
        "kernel_target_version": (
            KERNEL_STORAGE_SCHEMA_VERSION if kernel_source_version is not None else None
        ),
        "converted_values": converted_values,
        "source_unchanged": True,
        "automatic_activation": False,
        "automatic_cutover": False,
        "external_stores_included": False,
        "observation_journal_included": False,
        "resumable": False,
        "limitation": (
            "This copy operation is not a resumable 134 GB migration; validate capacity "
            "and rehearse large production stores separately. Only the source SQLite "
            "file is copied; external observation and cleanup journals are not copied "
            "or rebound to the destination."
        ),
    }


def upgrade_storage(
    source: str | Path,
    destination: str | Path,
    *,
    lease: Lease,
    failpoint: _Failpoint | None = None,
) -> dict[str, Any]:
    """Copy a supported Orchestrator or standalone Kernel into a current file.

    Auxiliary observation and cleanup journals require separate preservation;
    this operation neither copies them nor changes their source-path bindings.
    """

    if not isinstance(lease, Lease):
        raise TypeError("lease must be a maintenance Lease")
    source_path, destination_path = _paths(source, destination)
    lease.check(source_path)
    before_bytes = source_path.stat().st_size
    required_bytes = _space_precheck(source_path, destination_path)
    with closing(_open_read_only(source_path)) as connection:
        connection.execute("BEGIN")
        names = existing_table_names(connection)
        kernel_only = not any(name.startswith("sdk_") for name in names)
        kernel_source_version = _kernel_source_version(connection)
        if kernel_only:
            if kernel_source_version is None:
                raise StorageMigrationError("database has no supported SDK storage schema")
            source_version = kernel_source_version
        else:
            source_version = _declared_version(connection)
        if not kernel_only and source_version == 2:
            _validate_legacy(connection)
        elif not kernel_only and source_version == 3:
            _validate_v3(connection)
        elif not kernel_only and source_version == 4:
            _validate_v4(connection)
        elif not kernel_only and source_version == 5:
            _validate_v5(connection)
        elif not kernel_only and source_version == 6:
            _validate_v6(connection)
        elif not kernel_only and source_version == ORCHESTRATOR_SCHEMA_VERSION:
            Orchestrator.__new__(Orchestrator)._validate_existing_store(connection)
        elif not kernel_only:
            raise StorageMigrationError("upgrade requires a supported exact Orchestrator source")
    _hit(failpoint, "after_source_validation")
    lease.check(source_path)

    converted = 0
    with _new_artifact(destination_path) as temporary:
        _backup(source_path, temporary)
        _hit(failpoint, "after_backup")
        lease.check(source_path)
        with closing(sqlite3.connect(temporary, timeout=30)) as target:
            target.row_factory = sqlite3.Row
            if not kernel_only and source_version == 2:
                _install_v3(target)
            if not kernel_only and source_version in {2, 3}:
                _install_v4(target)
            if not kernel_only and source_version in {2, 3, 4}:
                _install_v5(target)
            if not kernel_only and source_version in {2, 3, 4, 5}:
                _install_v6(target)
            if not kernel_only and source_version in {2, 3, 4, 5, 6}:
                _install_v7(target)
            if kernel_source_version == 2:
                upgrade_kernel_schema_v2_to_v3(target)
            if kernel_source_version in {2, 3}:
                upgrade_kernel_schema_v3_to_v4(target)
            if kernel_source_version in {2, 3, 4}:
                upgrade_kernel_schema_v4_to_v5(target)
            if kernel_source_version in {2, 3, 4, 5}:
                upgrade_kernel_schema_v5_to_v6(target)
            if kernel_source_version in {2, 3, 4, 5, 6}:
                upgrade_kernel_schema_v6_to_v7(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7}:
                upgrade_kernel_schema_v7_to_v8(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8}:
                upgrade_kernel_schema_v8_to_v9(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9}:
                upgrade_kernel_schema_v9_to_v10(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10}:
                upgrade_kernel_schema_v10_to_v11(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11}:
                upgrade_kernel_schema_v11_to_v12(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}:
                upgrade_kernel_schema_v12_to_v13(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}:
                upgrade_kernel_schema_v13_to_v14(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}:
                upgrade_kernel_schema_v14_to_v15(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}:
                upgrade_kernel_schema_v15_to_v16(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}:
                upgrade_kernel_schema_v16_to_v17(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17}:
                upgrade_kernel_schema_v17_to_v18(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18}:
                upgrade_kernel_schema_v18_to_v19(target)
            if kernel_source_version in {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}:
                upgrade_kernel_schema_v19_to_v20(target)
            _hit(failpoint, "after_schema")
            if not kernel_only and source_version == 2:
                converted = _convert_legacy_values(
                    target, source_path, lease, failpoint
                )
            _hit(failpoint, "before_validation")
            _quick_validate(target, kernel_only=kernel_only)
            target.execute("PRAGMA journal_mode=DELETE")
            target.commit()
        lease.check(source_path)
        _hit(failpoint, "before_publish")
        lease.check(source_path)

    return _report(
        "upgrade",
        source_path,
        destination_path,
        before_bytes,
        required_bytes,
        source_version,
        converted,
        kernel_source_version,
        "execution_kernel" if kernel_only else "orchestrator",
    )


def compact_database(
    source: str | Path, destination: str | Path, lease: Lease
) -> dict[str, Any]:
    """Create a compact private copy of an exact current Orchestrator store."""

    if not isinstance(lease, Lease):
        raise TypeError("lease must be a maintenance Lease")
    source_path, destination_path = _paths(source, destination)
    lease.check(source_path)
    before_bytes = source_path.stat().st_size
    required_bytes = _space_precheck(source_path, destination_path)
    with closing(_open_read_only(source_path)) as connection:
        connection.execute("BEGIN")
        source_version = _validate_current(connection, allow_supported=True)
        kernel_source_version = _kernel_source_version(connection)
    lease.check(source_path)

    with _new_artifact(destination_path) as temporary:
        _backup(source_path, temporary)
        lease.check(source_path)
        with closing(sqlite3.connect(temporary, timeout=30)) as target:
            target.row_factory = sqlite3.Row
            sequences = {
                row[0]: row[1]
                for row in target.execute("SELECT name,seq FROM sqlite_sequence")
            }
            target.execute("PRAGMA journal_mode=DELETE")
            target.execute("VACUUM")
            for name, high_water in sequences.items():
                row = target.execute(
                    "SELECT seq FROM sqlite_sequence WHERE name=?", (name,)
                ).fetchone()
                if row is None:
                    target.execute(
                        "INSERT INTO sqlite_sequence(name,seq) VALUES(?,?)",
                        (name, high_water),
                    )
                elif row[0] < high_water:
                    target.execute(
                        "UPDATE sqlite_sequence SET seq=? WHERE name=?",
                        (high_water, name),
                    )
            target.commit()
            _quick_validate(target, allow_supported_orchestrator=True)
        lease.check(source_path)

    return _report(
        "compact",
        source_path,
        destination_path,
        before_bytes,
        required_bytes,
        source_version,
        kernel_source_version=kernel_source_version,
        target_version=source_version,
    )


__all__ = ["StorageMigrationError", "compact_database", "upgrade_storage"]
