"""SQLite connection and file-publication durability helpers for SDK persistence.

``full`` synchronizes every WAL commit; ``normal`` permits loss of recent
commits after host power loss while retaining SQLite's process-crash safety;
``tiered`` uses ``synchronous=NORMAL`` for regular transitions and performs
explicit sync barriers at critical settlement boundaries.
Both depend on the filesystem and storage honoring SQLite's synchronization.
Settings are connection-local except for WAL journal mode. Call this function
for every writer, before transactions or a restrictive authorizer are installed.
"""
from __future__ import annotations

import os
from pathlib import Path
import math
import sqlite3
import time
from typing import Literal, cast

Durability = Literal["full", "normal", "tiered"]
SQLITE_OPEN_TIMEOUT_SECONDS = 30.0


def _sync_directory(path: str | Path, *, close_on_exec: bool) -> None:
    """Sync a directory entry update on POSIX, preserving the caller's open flags."""
    if os.name != "posix":
        return
    flags = os.O_RDONLY
    if close_on_exec:
        flags |= getattr(os, "O_CLOEXEC", 0)
    descriptor = os.open(path, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)

__all__ = [
    "Durability",
    "validate_durability",
    "configure_sqlite_connection",
    "sync_wal_boundary",
]


def validate_durability(value: object) -> Durability:
    """Validate a profile without silently falling back to weaker durability."""
    if type(value) is not str or value not in ("full", "normal", "tiered"):
        raise ValueError("durability must be 'full', 'normal', or 'tiered'")
    return cast(Durability, value)


def _enable_wal(connection: sqlite3.Connection, db_path: str, *,
                timeout_seconds: float = SQLITE_OPEN_TIMEOUT_SECONDS) -> None:
    # SQLite's journal-mode negotiation may return SQLITE_BUSY without invoking
    # its busy handler when two processes first open the same database.
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            expected = "memory" if db_path == ":memory:" else "wal"
            # WAL persists in the database. Existing connections need only
            # verify it; negotiating journal mode again is unnecessary.
            row = connection.execute("PRAGMA journal_mode").fetchone()
            mode = "" if row is None else str(row[0]).lower()
            if mode != expected:
                row = connection.execute("PRAGMA journal_mode = WAL").fetchone()
                mode = "" if row is None else str(row[0]).lower()
            if mode != expected:
                raise RuntimeError(f"SQLite refused {expected} journal mode: {mode or 'unknown'}")
            return
        except sqlite3.OperationalError as exc:
            if not any(token in str(exc).lower() for token in ("locked", "busy")):
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(0.01, remaining))


def configure_sqlite_connection(
    connection: sqlite3.Connection,
    db_path: str | Path,
    *,
    durability: Durability = "full",
    timeout_seconds: float = SQLITE_OPEN_TIMEOUT_SECONDS,
) -> None:
    """Configure and verify a connection, raising if SQLite refuses the profile.

    The caller owns the connection and must close it if configuration fails.
    In-memory databases remain nonpersistent even when ``full`` is selected.
    This configures the main database only; attached databases are not covered.
    """
    profile = validate_durability(durability)
    if type(timeout_seconds) not in (int, float) or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be finite and positive")
    if connection.in_transaction:
        raise ValueError("SQLite durability must be configured outside a transaction")
    timeout_ms = max(1, int(timeout_seconds * 1000))
    connection.execute(f"PRAGMA busy_timeout = {timeout_ms}")
    synchronous = 2 if profile == "full" else 1
    if str(db_path) != ":memory:":
        try:
            is_empty = os.path.getsize(db_path) == 0
        except OSError:
            is_empty = False
        if not is_empty:
            try:
                is_empty = connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None
            except sqlite3.Error:
                is_empty = False
        if is_empty:
            connection.execute("PRAGMA synchronous = 0")
    _enable_wal(connection, str(db_path), timeout_seconds=timeout_seconds)
    connection.execute(f"PRAGMA synchronous = {synchronous}")
    expected = {
        "busy_timeout": timeout_ms,
        "journal_mode": "memory" if str(db_path) == ":memory:" else "wal",
        "synchronous": synchronous,
    }
    for pragma, value in expected.items():
        row = connection.execute(f"PRAGMA {pragma}").fetchone()
        if row is None or row[0] != value:
            actual = None if row is None else row[0]
            raise RuntimeError(f"SQLite refused {pragma}={value!r}: {actual!r}")


def _fsync_file_if_present(path: Path) -> None:
    if not path.exists():
        return
    if os.name == "nt":
        flags = os.O_RDWR | getattr(os, "O_BINARY", 0)
    elif os.name == "posix":
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0)
    else:
        return
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sync_wal_boundary(
    connection: sqlite3.Connection,
    *,
    db_path: str | Path | None = None,
    durability: Durability = "tiered",
    truncate: bool = False,
) -> None:
    """Flush WAL frames to durable storage at a settlement or close boundary."""
    profile = validate_durability(durability)
    if db_path is not None and str(db_path) == ":memory:":
        return
    if profile != "tiered" and not truncate:
        return
    if connection.in_transaction:
        raise ValueError("WAL boundary sync must run outside an active transaction")
    restore_normal = profile == "tiered"
    if restore_normal:
        connection.execute("PRAGMA synchronous = 2")
    try:
        if db_path is not None:
            _fsync_file_if_present(Path(f"{db_path}-wal"))
        mode = "TRUNCATE" if truncate else "PASSIVE"
        connection.execute(f"PRAGMA wal_checkpoint({mode})")
    finally:
        if restore_normal:
            connection.execute("PRAGMA synchronous = 1")
