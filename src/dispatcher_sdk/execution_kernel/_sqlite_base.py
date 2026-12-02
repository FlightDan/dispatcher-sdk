"""Connection, logical-clock, event, and row-codec primitives."""

from __future__ import annotations

from contextlib import closing, contextmanager
from contextvars import ContextVar
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
from ..storage_connection import _connect_readonly, connect as storage_connect
from .errors import _ControlAdmissionTimeout, _TransactionAdmissionDeadlineExceeded
from .._sqlite_admission import retry_sqlite_admission
from .._sqlite_errors import is_sqlite_contention
import threading
import time
from typing import Any, Iterator, Optional
import weakref

from ..durability import (
    Durability,
    SQLITE_OPEN_TIMEOUT_SECONDS,
    configure_sqlite_connection,
    sync_wal_boundary,
    validate_durability,
)

from . import _sqlite_schema as _sqlite_schema_mod
from ._sqlite_schema import (
    KERNEL_TABLES,
    existing_table_names,
    initialize_schema,
    install_authorizer,
    validate_schema,
)

_BASE_VALIDATE_SCHEMA = validate_schema
from .contracts import (
    ExecutionCommandV2,
    ExecutionLease,
    ExecutionResultV2,
    ExecutionSnapshot,
)
from .errors import BudgetScanContinuation, CASConflictError, ExecutionNotFoundError, StaleFenceError, StorageIsolationError
from .event import Event
from .transitions import TERMINAL_STATES


MAX_SQLITE_INTEGER = (1 << 63) - 1

# Keep the exact partial owner alive when initialization cleanup is unknown.
# These entries are deliberately not retried automatically.
_FAILED_SQLITE_INITIALIZATIONS = {}
_UNKNOWN_KERNEL_TRANSACTIONS = {}


class _SQLiteInitializationCleanupError(RuntimeError):
    def __init__(self, original, cleanup, previous_cause, previous_context):
        super().__init__("SQLite initialization cleanup is unconfirmed")
        self.original_error = original
        self.cleanup_error = cleanup
        self.previous_cause = previous_cause
        self.previous_context = previous_context


def encode_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


_CALLER_CONTROL_DEADLINES = ContextVar('kernel_caller_control_deadlines', default=())


class SQLiteBase:
    """Shared SQLite mechanics.

    Mutations use a persisted monotonic watermark sampled only after acquiring
    the database write lock.  A savepoint lets failed operations roll back
    while still committing the observed watermark.
    """

    _SCHEMA_TABLES = KERNEL_TABLES

    def __init__(
        self,
        db_path: str | Path,
        *,
        now: Any = None,
        default_lease_seconds: float = 30.0,
        outbox_max_attempts: int = 8,
        durability: Durability = "full",
        control_timeout_seconds: float | None = None,
        authority_verifier: Any = None,
        worker_credential: Any = None,
        lifecycle_verifier: Any = None,
        _init_sandbox_registry: bool = False,
    ) -> None:
        if authority_verifier is not None and not callable(authority_verifier):
            raise TypeError("authority_verifier must be callable")
        if lifecycle_verifier is not None and not callable(lifecycle_verifier):
            raise TypeError("lifecycle_verifier must be callable")
        self._lifecycle_verifier = lifecycle_verifier
        self._authority_verifier = authority_verifier
        self._worker_credential = worker_credential
        self.durability = validate_durability(durability)
        self._default_control_timeout = (None if control_timeout_seconds is None else
            self._positive_duration(control_timeout_seconds, "control_timeout_seconds"))
        raw_db_path = db_path if type(db_path) is str else os.fspath(db_path)
        if not isinstance(raw_db_path, str):
            raise TypeError("db_path must be a str or os.PathLike[str]")
        if not raw_db_path:
            raise ValueError("db_path must be non-empty")
        self.db_path = raw_db_path
        # Keep the same canonical path for the connection and later local
        # completion proof, even if the public db_path attribute changes.
        self._completion_clock_connection_path = (None if self.db_path == ':memory:'
            else Path(self.db_path).expanduser().resolve(strict=False))
        self._now = now or time.time
        self.default_lease_seconds = self._positive_duration(
            default_lease_seconds, "default_lease_seconds"
        )
        if type(outbox_max_attempts) is not int or outbox_max_attempts < 1:
            raise ValueError("outbox_max_attempts must be a positive integer")
        self.outbox_max_attempts = outbox_max_attempts
        if self._completion_clock_connection_path is not None:
            self._completion_clock_connection_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._readonly_pool_lock = threading.Lock()
        self._readonly_connections: dict[int, tuple[sqlite3.Connection, threading.RLock]] = {}
        self._readonly_depths: dict[int, int] = {}
        self._readonly_threads: dict[int, weakref.ref[threading.Thread]] = {}
        self._precommit_sync_boundary = False
        self._budget_sample_owners: dict[str, Any] = {}
        self._handler_completion_owners: dict[object, tuple[Any, int, Any, Any, dict[object, str], int, dict]] = {}
        self._retained_unknown_budget_facts: dict[tuple[str, int, int], tuple[int, Any, str, str, str]] = {}
        self._connection_closed = False
        self._completion_clock_ack = None
        self._transaction_cleanup_unknown = None
        self._commit_connection_unknown = None
        # Bind the receipt authority reader to the process that opened this
        # connection. Ordinary Kernel APIs retain their existing behavior.
        self._delivery_connection_pid = os.getpid()
        self._tx_seq = 0
        self._lifecycle_insert_seq = 0
        self._lifecycle_empty_at_seq = None
        self._initial_sandbox_store_id: str | None = None
        self._initial_sandbox_paths: tuple[str, ...] = ()
        self._connection = storage_connect(
            self.db_path if self._completion_clock_connection_path is None
            else self._completion_clock_connection_path,
            timeout=SQLITE_OPEN_TIMEOUT_SECONDS if self._default_control_timeout is None else self._default_control_timeout,
            isolation_level=None,
            check_same_thread=False,
        )
        self._delivery_connection_owner = self._connection
        # This covers only an assigned connection. It cannot cover interruption
        # between connect returning and assignment, or inside storage_connect.
        _FAILED_SQLITE_INITIALIZATIONS[id(self)] = self
        try:
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA foreign_keys = ON")
            self._connection.execute("PRAGMA writable_schema = OFF")
            self._connection.execute("PRAGMA trusted_schema = OFF")
            file_backed = self._completion_clock_connection_path is not None and self.db_path != ":memory:"
            zero_file = False
            if file_backed:
                try:
                    zero_file = (
                        os.path.getsize(self._completion_clock_connection_path) == 0
                        and not os.path.exists(str(self._completion_clock_connection_path) + "-wal")
                    )
                except OSError:
                    zero_file = False
            def _configure_conn() -> None:
                if self._default_control_timeout is None:
                    configure_sqlite_connection(self._connection, self.db_path, durability=self.durability)
                else:
                    configure_sqlite_connection(
                        self._connection,
                        self.db_path,
                        durability=self.durability,
                        timeout_seconds=self._default_control_timeout,
                    )

            def _apply_kernel_schema(*, sync_level: int | None, restore_sync: int | None) -> None:
                extra_init = None
                if _init_sandbox_registry and self.db_path != ":memory:":
                    from ._sandbox_registry import _initialize_registry_tables_in_tx, validate_registry
                    def _init_registry(conn):
                        existing_reg = dict(conn.execute("SELECT name,sql FROM sqlite_master WHERE name GLOB 'runtime_sandbox_*'"))
                        if not existing_reg:
                            self._initial_sandbox_store_id = _initialize_registry_tables_in_tx(conn)
                        else:
                            self._initial_sandbox_store_id = validate_registry(conn)
                        self._initial_sandbox_paths = tuple(
                            r[0] for r in conn.execute("SELECT path FROM runtime_sandbox_journals ORDER BY path")
                        )
                    extra_init = _init_registry
                if sync_level is not None:
                    self._connection.execute(f"PRAGMA synchronous = {sync_level}")
                try:
                    created_fresh = initialize_schema(self._connection, _after_tables=extra_init)
                    if not (
                        created_fresh
                        and validate_schema is _BASE_VALIDATE_SCHEMA
                        and _sqlite_schema_mod.SCHEMA_SQL is _sqlite_schema_mod._DEFAULT_SCHEMA_SQL
                    ):
                        validate_schema(self._connection, KERNEL_TABLES)
                except BaseException:
                    if restore_sync is not None:
                        self._connection.execute(f"PRAGMA synchronous = {restore_sync}")
                    raise
                if restore_sync is not None:
                    self._connection.execute(f"PRAGMA synchronous = {restore_sync}")

            temp_normal = self.durability == "full" and self.db_path != ":memory:"
            fallback_sync = 2 if temp_normal else (1 if self.db_path != ":memory:" else None)
            if zero_file:
                self._connection.execute("PRAGMA auto_vacuum = INCREMENTAL")
                _apply_kernel_schema(sync_level=0, restore_sync=None)
                try:
                    _configure_conn()
                except BaseException:
                    if fallback_sync is not None:
                        self._connection.execute(f"PRAGMA synchronous = {fallback_sync}")
                    raise
                if temp_normal:
                    row = self._connection.execute("PRAGMA synchronous").fetchone()
                    if row is None or row[0] != 2:
                        raise RuntimeError(f"SQLite refused synchronous=2: {None if row is None else row[0]!r}")
            else:
                names = existing_table_names(self._connection)
                kernel_names = {name for name in names if name.startswith("kernel_")}
                if kernel_names:
                    validate_schema(self._connection, kernel_names)
                elif not names and file_backed:
                    self._connection.execute("PRAGMA synchronous = 0")
                    existing_vacuum = self._connection.execute("PRAGMA auto_vacuum").fetchone()
                    if existing_vacuum is not None and int(existing_vacuum[0]) == 0:
                        self._connection.execute("PRAGMA auto_vacuum = INCREMENTAL")
                # WAL is a persistent setting. Reject unsupported existing schema
                # before configuring it, not merely before the first data write.
                _configure_conn()
                if not kernel_names:
                    _apply_kernel_schema(
                        sync_level=1 if temp_normal else None,
                        restore_sync=2 if temp_normal else None,
                    )
                    if temp_normal:
                        row = self._connection.execute("PRAGMA synchronous").fetchone()
                        if row is None or row[0] != 2:
                            raise RuntimeError(f"SQLite refused synchronous=2: {None if row is None else row[0]!r}")
            if _init_sandbox_registry and self.db_path != ":memory:" and self._initial_sandbox_store_id is None:
                from ._sandbox_registry import _read_or_initialize_registry_on_connection
                self._initial_sandbox_store_id, self._initial_sandbox_paths = (
                    _read_or_initialize_registry_on_connection(self._connection)
                )
            self._completion_clock_store_id = self._connection.execute(
                "SELECT store_id FROM kernel_store_identity WHERE singleton=1").fetchone()[0]
            self._initial_busy_timeout_ms = self._connection.execute("PRAGMA busy_timeout").fetchone()[0]
            self._current_busy_timeout_ms = self._initial_busy_timeout_ms
            self._authorizer = install_authorizer(self._connection)
        except BaseException as original:
            try:
                self._connection.close()
            except BaseException as cleanup:
                priority = (cleanup if not isinstance(cleanup, Exception)
                            and isinstance(original, Exception) else original)
                evidence = _SQLiteInitializationCleanupError(
                    original, cleanup, priority.__cause__, priority.__context__)
                BaseException.__context__.__set__(evidence, None)
                raise priority from evidence
            self._connection_closed = True
            del _FAILED_SQLITE_INITIALIZATIONS[id(self)]
            raise
        del _FAILED_SQLITE_INITIALIZATIONS[id(self)]

    def close(self, *, deadline: float | None = None) -> None:
        if self._connection_closed:
            return
        self._assert_connection_usable()
        caller_deadlines = [d for kernel, d in _CALLER_CONTROL_DEADLINES.get() if kernel is self]
        if deadline is not None:
            if type(deadline) not in (int, float) or not math.isfinite(deadline):
                raise ValueError("close deadline must be finite")
            caller_deadlines.append(float(deadline))
        deadline = min(caller_deadlines) if caller_deadlines else time.monotonic() + .1
        drain = getattr(self, "_drain_budget_samples", None)
        if drain is not None:
            drain(deadline)
        if not self._lock.acquire(timeout=max(0., deadline - time.monotonic())):
            raise TimeoutError("Kernel close admission timed out")
        try:
            self._assert_connection_usable()
            if self._budget_sample_owners:
                from .budget import BudgetClockUnknownError
                raise BudgetClockUnknownError("budget_clock_cleanup_pending")
            self._close_readonly_connections(deadline)
            if (
                self.durability == "tiered"
                and self._completion_clock_connection_path is not None
                and not self._connection.in_transaction
                and getattr(self, "_unknown_transaction_connection", None) is not self._connection
                and self._transaction_cleanup_unknown is None
            ):
                with self._internal_maintenance_access(self._connection):
                    sync_wal_boundary(
                        self._connection,
                        db_path=self._completion_clock_connection_path,
                        durability=self.durability,
                        truncate=True,
                    )
            # A captured hint is valid only while this exact connection keeps
            # its stable-path participation. Invalidate before physical close.
            self._completion_clock_ack = None
            self._retained_unknown_budget_facts.clear()
            self._connection.close()
            self._connection_closed = True
        finally:
            self._lock.release()

    def _close_readonly_connections(self, deadline: float | None = None) -> None:
        with self._readonly_pool_lock:
            entries = list(self._readonly_connections.items())
        for ident, (conn, reader_lock) in entries:
            timeout = -1.0 if deadline is None else max(0.0, deadline - time.monotonic())
            acquired = reader_lock.acquire() if timeout < 0 else reader_lock.acquire(timeout=timeout)
            if not acquired:
                raise TimeoutError("Kernel readonly connection drain timed out")
            try:
                with self._readonly_pool_lock:
                    still_registered = self._readonly_connections.get(ident) == (conn, reader_lock)
                if not still_registered:
                    continue
                if conn.in_transaction:
                    try:
                        conn.rollback()
                    except BaseException:
                        pass
                conn.close()
                with self._readonly_pool_lock:
                    if self._readonly_connections.get(ident) == (conn, reader_lock):
                        self._readonly_connections.pop(ident, None)
                        self._readonly_depths.pop(ident, None)
                        self._readonly_threads.pop(ident, None)
            finally:
                reader_lock.release()

    @contextmanager
    def _readonly_connection(self, timeout_seconds: float | None = None) -> Iterator[sqlite3.Connection]:
        """Use a lock-free per-thread WAL reader when safe, or fall back to writer lock."""
        path = self._completion_clock_connection_path
        conn_patched = (
            self._connection is not self._delivery_connection_owner
            or any(
                key in getattr(self._connection, "__dict__", ())
                for key in ("execute", "executemany", "executescript", "commit", "rollback", "cursor", "close")
            )
        )
        same_thread_tx = bool(self._lock._is_owned() and self._connection.in_transaction)
        if path is None or same_thread_tx or conn_patched:
            with self._control_lock(timeout_seconds):
                if self._connection.in_transaction:
                    yield self._connection
                else:
                    with self._read_snapshot() as connection:
                        yield connection
            return
        if self._default_control_timeout is not None:
            timeout_seconds = (
                self._default_control_timeout
                if timeout_seconds is None
                else min(timeout_seconds, self._default_control_timeout)
            )
        duration = None if timeout_seconds is None else self._positive_duration(timeout_seconds, "timeout_seconds")
        deadline = None if duration is None else time.monotonic() + duration
        if self._lock._is_owned() and self._control_deadline is not None:
            deadline = self._control_deadline if deadline is None else min(deadline, self._control_deadline)
        for kernel, caller_deadline in _CALLER_CONTROL_DEADLINES.get():
            if kernel is self:
                deadline = caller_deadline if deadline is None else min(deadline, caller_deadline)
        if deadline is not None and deadline <= time.monotonic():
            raise _ControlAdmissionTimeout("Kernel control admission budget elapsed")
        self._assert_connection_usable()
        if self._connection_closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed database.")
        close_on_exit = os.name == "nt"
        ident = threading.get_ident()
        with self._readonly_pool_lock:
            if self._connection_closed:
                raise sqlite3.ProgrammingError("Cannot operate on a closed database.")
            entry = self._readonly_connections.get(ident)
            if entry is None:
                if len(self._readonly_connections) >= 32:
                    # Prefer evicting idle readers whose owning thread has exited.
                    evicted = False
                    for old_id, (old_conn, old_lock) in list(self._readonly_connections.items()):
                        ref = self._readonly_threads.get(old_id)
                        thread_obj = ref() if ref is not None else None
                        if thread_obj is not None and thread_obj.is_alive():
                            continue
                        if old_lock.acquire(blocking=False):
                            try:
                                if self._readonly_depths.get(old_id, 0) == 0 and not old_conn.in_transaction:
                                    old_conn.close()
                                    self._readonly_connections.pop(old_id, None)
                                    self._readonly_depths.pop(old_id, None)
                                    self._readonly_threads.pop(old_id, None)
                                    evicted = True
                                    break
                            finally:
                                old_lock.release()
                    if not evicted:
                        for old_id, (old_conn, old_lock) in list(self._readonly_connections.items()):
                            if old_lock.acquire(blocking=False):
                                try:
                                    if self._readonly_depths.get(old_id, 0) == 0 and not old_conn.in_transaction:
                                        old_conn.close()
                                        self._readonly_connections.pop(old_id, None)
                                        self._readonly_depths.pop(old_id, None)
                                        self._readonly_threads.pop(old_id, None)
                                        break
                                finally:
                                    old_lock.release()
        if entry is None:
            open_expired = _ControlAdmissionTimeout("Kernel control admission budget elapsed")
            open_deadline = time.monotonic() + 30.0 if deadline is None else deadline

            def _open_configured_reader() -> sqlite3.Connection:
                candidate = _connect_readonly(path, timeout=0, check_same_thread=False)
                try:
                    candidate.row_factory = sqlite3.Row
                    candidate.execute("PRAGMA query_only=ON")
                    candidate.execute("PRAGMA trusted_schema=OFF")
                    return candidate
                except BaseException:
                    candidate.close()
                    raise

            new_conn = retry_sqlite_admission(
                _open_configured_reader,
                deadline=open_deadline,
                expired=open_expired,
            )
            with self._readonly_pool_lock:
                if self._connection_closed:
                    new_conn.close()
                    raise sqlite3.ProgrammingError("Cannot operate on a closed database.")
                existing = self._readonly_connections.get(ident)
                if existing is None:
                    entry = (new_conn, threading.RLock())
                    self._readonly_connections[ident] = entry
                    self._readonly_depths[ident] = 0
                    self._readonly_threads[ident] = weakref.ref(threading.current_thread())
                else:
                    new_conn.close()
                    entry = existing
        conn, reader_lock = entry
        wait_timeout = -1.0 if deadline is None else max(0.0, deadline - time.monotonic())
        acquired = reader_lock.acquire() if wait_timeout < 0 else reader_lock.acquire(timeout=wait_timeout)
        if not acquired:
            raise _ControlAdmissionTimeout("Kernel control lock admission timed out")
        try:
            if self._connection_closed:
                raise sqlite3.ProgrammingError("Cannot operate on a closed database.")
            depth = self._readonly_depths.get(ident, 0)
            if depth == 0:
                try:
                    self._assert_connection_usable()
                    expired = _ControlAdmissionTimeout("Kernel control admission budget elapsed")
                    check_deadline = time.monotonic() + 30.0 if deadline is None else deadline
                    retry_sqlite_admission(lambda: conn.execute("BEGIN"), deadline=check_deadline, expired=expired)
                except BaseException:
                    if close_on_exit:
                        with self._readonly_pool_lock:
                            was_registered = self._readonly_connections.get(ident) == (conn, reader_lock)
                            if was_registered:
                                self._readonly_connections.pop(ident, None)
                                self._readonly_depths.pop(ident, None)
                                self._readonly_threads.pop(ident, None)
                        if was_registered:
                            try:
                                if conn.in_transaction:
                                    conn.rollback()
                            finally:
                                conn.close()
                    raise
            self._readonly_depths[ident] = depth + 1
            try:
                yield conn
            finally:
                new_depth = self._readonly_depths.get(ident, 1) - 1
                self._readonly_depths[ident] = new_depth
                if new_depth == 0:
                    if close_on_exit:
                        with self._readonly_pool_lock:
                            was_registered = self._readonly_connections.get(ident) == (conn, reader_lock)
                            if was_registered:
                                self._readonly_connections.pop(ident, None)
                                self._readonly_depths.pop(ident, None)
                                self._readonly_threads.pop(ident, None)
                        if was_registered:
                            try:
                                if conn.in_transaction:
                                    conn.rollback()
                            finally:
                                conn.close()
                    elif conn.in_transaction:
                        conn.rollback()
        finally:
            reader_lock.release()

    def __enter__(self):
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _assert_connection_usable(self):
        if self._commit_connection_unknown is not None:
            raise StorageIsolationError("Kernel commit connection identity is unconfirmed; outcome may be committed")
        if self._transaction_cleanup_unknown is not None:
            raise StorageIsolationError("Kernel transaction cleanup remains unconfirmed") from self._transaction_cleanup_unknown[0]

    def _fence_commit_connection(self, connection, prior_owner):
        # Retain both objects even if a later caller rewrites _connection. The
        # physical commit outcome and the replacement's provenance must not
        # be inferred from this Kernel again.
        if self._connection is not prior_owner:
            self._commit_connection_unknown = (connection, prior_owner, self._connection)
            _UNKNOWN_KERNEL_TRANSACTIONS[id(self)] = self

    def _retain_transaction_cleanup(self, *errors):
        self._transaction_cleanup_unknown = errors
        _UNKNOWN_KERNEL_TRANSACTIONS[id(self)] = self

    def _raise_transaction_cleanup(self, original, cleanup, *prior):
        errors = tuple(error for error in (original, *prior, cleanup) if error is not None)
        self._retain_transaction_cleanup(*errors)
        priority = next((error for error in errors if not isinstance(error, Exception)), errors[0])
        if priority is errors[0] and len(errors) > 1:
            raise priority from errors[-1]
        if priority is not errors[0]:
            raise priority from errors[0]
        raise priority

    @contextmanager
    def _read_snapshot(self):
        # Caller holds a Kernel lock. Never roll back another scope's work.
        self._assert_connection_usable()
        connection = self._connection
        if connection.in_transaction:
            raise StorageIsolationError("Kernel read snapshot requires an idle connection")
        try:
            connection.execute("BEGIN")
            yield connection
            if self._connection is not connection:
                raise StorageIsolationError("Kernel read snapshot connection changed")
        finally:
            original = sys.exc_info()[1]
            if self._transaction_cleanup_unknown is not None and original is None:
                self._assert_connection_usable()
            if self._transaction_cleanup_unknown is None and connection.in_transaction:
                try:
                    connection.rollback()
                except BaseException as cleanup:
                    self._unknown_transaction_connection = connection
                    self._raise_transaction_cleanup(original, cleanup)

    @contextmanager
    def _read_lock(self):
        deadlines = [deadline for kernel, deadline in _CALLER_CONTROL_DEADLINES.get()
                     if kernel is self]
        if deadlines:
            # Use the same admission and SQLite deadline as control reads;
            # scope entry itself never acquires a Kernel lock.
            with self._control_lock(None):
                yield
        else:
            with self._lock:
                self._assert_connection_usable()
                yield

    @staticmethod
    def _number(value: Any, name: str, *, minimum: float) -> float:
        if type(value) not in {int, float}:
            raise ValueError(f"{name} must be a finite number")
        try:
            converted = float(value)
        except (OverflowError, TypeError, ValueError) as exc:
            raise ValueError(f"{name} must be a finite number") from exc
        if not math.isfinite(converted) or converted < minimum:
            raise ValueError(f"{name} must be finite and >= {minimum}")
        return converted

    @classmethod
    def _positive_duration(cls, value: Any, name: str) -> float:
        converted = cls._number(value, name, minimum=0.0)
        if converted <= 0:
            raise ValueError(f"{name} must be finite and positive")
        return converted

    @classmethod
    def _nonnegative_duration(cls, value: Any, name: str) -> float:
        return cls._number(value, name, minimum=0.0)

    @classmethod
    def _checked_add(cls, base: Any, delta: Any, name: str) -> float:
        left = cls._number(base, "clock value", minimum=0.0)
        right = cls._number(delta, name, minimum=0.0)
        result = left + right
        if not math.isfinite(result):
            raise ValueError(f"{name} addition overflowed the finite clock range")
        if right > 0 and result <= left:
            raise ValueError(f"{name} is too small to advance the logical clock")
        return result

    def _wall_time(self) -> float:
        return self._number(self._now(), "clock", minimum=0.0)

    def _ack_completion_clock(self, timestamp: float) -> None:
        # A confirmed COMMIT made at least this pre-savepoint floor durable.
        # This process-local hint confers no authority across threads/restarts.
        try:
            ack = (self._connection, self._completion_clock_store_id,
                timestamp, os.getpid(), threading.current_thread(), time.perf_counter_ns())
        except Exception:
            return
        self._completion_clock_ack = ack

    def current_time(self) -> float:
        """Return logical now without mutating the durable watermark."""

        wall = self._wall_time()
        with self._readonly_connection(None) as connection:
            row = connection.execute(
                "SELECT watermark FROM kernel_clock WHERE singleton = 1"
            ).fetchone()
        if row is None:
            raise RuntimeError("kernel logical clock row is missing")
        return max(wall, self._number(row["watermark"], "clock watermark", minimum=0.0))

    def _advance_clock(self, connection: sqlite3.Connection) -> float:
        row = connection.execute(
            "SELECT watermark FROM kernel_clock WHERE singleton = 1"
        ).fetchone()
        if row is None:
            raise RuntimeError("kernel logical clock row is missing")
        old = self._number(row["watermark"], "clock watermark", minimum=0.0)
        timestamp = max(old, self._wall_time())
        cursor = connection.execute(
            "UPDATE kernel_clock SET watermark = ? WHERE singleton = 1 AND watermark = ?",
            (timestamp, row["watermark"]),
        )
        self._cas(cursor, "logical clock advance")
        return timestamp

    @staticmethod
    def _check_run_deadline(deadline_at: float, timestamp: float) -> None:
        if deadline_at <= timestamp:
            error = CASConflictError("managed Run deadline has elapsed")
            error._budget_deadline = {
                "source": "run", "deadline_at": deadline_at, "observed_at": timestamp}
            error._claim_authority_failure = True
            raise error

    @contextmanager
    def _busy_timeout_access(self, connection=None):
        # Python 3.10 cannot disable an authorizer with None. Permit only the
        # internal busy_timeout pragma while retaining all other restrictions.
        def authorize(action, first, second, database, source):
            if action == sqlite3.SQLITE_PRAGMA and first == "busy_timeout" and source is None:
                return sqlite3.SQLITE_OK
            return self._authorizer(action, first, second, database, source)

        connection = self._connection if connection is None else connection
        if connection is self._connection:
            self._current_busy_timeout_ms = None
        connection.set_authorizer(authorize)
        try:
            yield
        finally:
            if connection is self._connection:
                self._current_busy_timeout_ms = None
            connection.set_authorizer(self._authorizer)

    @contextmanager
    def _internal_maintenance_access(self, connection=None):
        """Temporarily allow internal SDK WAL sync, vacuum, and settled pruning."""
        def authorize(action, first, second, database, source):
            if source is None and action == sqlite3.SQLITE_PRAGMA and first in {
                "synchronous", "wal_checkpoint", "incremental_vacuum",
                "auto_vacuum", "freelist_count", "page_count", "data_version",
            }:
                return sqlite3.SQLITE_OK
            if source is None and action in {sqlite3.SQLITE_DELETE, sqlite3.SQLITE_UPDATE}:
                return sqlite3.SQLITE_OK
            return self._authorizer(action, first, second, database, source)

        connection = self._connection if connection is None else connection
        if connection is self._connection:
            self._current_busy_timeout_ms = None
        connection.set_authorizer(authorize)
        try:
            yield
        finally:
            if connection is self._connection:
                self._current_busy_timeout_ms = None
            connection.set_authorizer(self._authorizer)

    def _mark_sync_boundary(self) -> None:
        self._precommit_sync_boundary = True

    @contextmanager
    def _caller_control_deadline(self, deadline: float):
        """Bound this caller's Kernel operations without taking a Kernel lock.

        Keeping admission outside this scope avoids reversing the application's
        normal app-to-Kernel lock order. Other threads and Kernels are unchanged.
        """
        if type(deadline) not in (int, float) or not math.isfinite(deadline):
            raise ValueError('caller control deadline must be finite')
        inherited = _CALLER_CONTROL_DEADLINES.get()
        token = _CALLER_CONTROL_DEADLINES.set((*inherited, (self, deadline)))
        try:
            yield
        finally:
            _CALLER_CONTROL_DEADLINES.reset(token)

    @contextmanager
    def _control_lock(self, timeout_seconds: float | None, *, _retry_until=None, _retry_check=None,
                      _admission_failure=None):
        """Bound control admission without changing persistent SQLite settings."""
        if self._default_control_timeout is not None:
            timeout_seconds = (self._default_control_timeout if timeout_seconds is None
                else min(timeout_seconds, self._default_control_timeout))
        duration = None if timeout_seconds is None else self._positive_duration(timeout_seconds, "timeout_seconds")
        deadline = None if duration is None else time.monotonic() + duration
        retry_limit = _retry_until
        for kernel, caller_deadline in _CALLER_CONTROL_DEADLINES.get():
            if kernel is self:
                deadline = caller_deadline if deadline is None else min(deadline, caller_deadline)
                if retry_limit is not None:
                    retry_limit = min(retry_limit, caller_deadline)
        if retry_limit is not None:
            deadline = min(deadline, retry_limit) if deadline is not None else retry_limit
        if deadline is not None:
            duration = deadline - time.monotonic()
            if duration <= 0:
                raise _ControlAdmissionTimeout("Kernel control admission budget elapsed")
            duration = min(duration, threading.TIMEOUT_MAX)
        already_owned = self._lock._is_owned()
        previous_deadline = None
        deadline_tracking = False
        old_timeout = None
        control_connection = None
        refusal = None

        def refuse(message):
            nonlocal refusal
            refusal = _ControlAdmissionTimeout(message)
            raise refusal

        try:
            if not already_owned:
                while True:
                    acquired = self._lock.acquire() if duration is None else self._lock.acquire(timeout=duration)
                    if acquired:
                        break
                    if retry_limit is None or time.monotonic() >= retry_limit:
                        refuse("Kernel control lock admission timed out")
                    if _retry_check is not None:
                        tightened = _retry_check()
                        if tightened is not None:
                            retry_limit = min(retry_limit, tightened)
                    if time.monotonic() >= retry_limit:
                        refuse("Kernel control lock admission timed out")
                    deadline = min(time.monotonic() + timeout_seconds, retry_limit)
                    duration = min(max(0, deadline - time.monotonic()), threading.TIMEOUT_MAX)
            if retry_limit is not None:
                if _retry_check is not None:
                    tightened = _retry_check()
                    if tightened is not None:
                        retry_limit = min(retry_limit, tightened)
                deadline = min(deadline, retry_limit) if deadline is not None else retry_limit
                if time.monotonic() >= retry_limit:
                    refuse("Kernel control admission budget elapsed")
                if not already_owned:
                    # Acquisition can succeed just before its short slice
                    # ends (or immediately before check), leaving sub-ms
                    # headroom for the caller body. Refresh the bounded slice
                    # inside the same original retry window.
                    deadline = min(time.monotonic() + timeout_seconds, retry_limit) if timeout_seconds is not None else retry_limit
            # Read only while owning the RLock; never inherit another thread's
            # deadline. Mark restoration before changing the deadline.
            previous_deadline = getattr(self, "_control_deadline", None)
            if previous_deadline is not None:
                deadline = previous_deadline if deadline is None else min(deadline, previous_deadline)
            deadline_tracking = True
            self._control_deadline = deadline
            # Restore the exact handle changed, even if it is replaced.
            control_connection = self._connection
            self._assert_connection_usable()
            if deadline is None:
                yield
                return
            if deadline <= time.monotonic() and retry_limit is not None:
                # Admission has not yielded or performed SQL. A lock acquired
                # near the end of its short slice may spend that slice checking
                # the connection. Continue only inside the original caller and
                # work limits, with the same stop/authority checks as lock wait.
                if _retry_check is not None:
                    tightened = _retry_check()
                    if tightened is not None:
                        retry_limit = min(retry_limit, tightened)
                deadline = min(time.monotonic() + timeout_seconds, retry_limit)
                if previous_deadline is not None:
                    deadline = min(deadline, previous_deadline)
                self._control_deadline = deadline
            if deadline <= time.monotonic():
                refuse("Kernel control admission budget elapsed")
            if previous_deadline is None:
                cached_timeout = (
                    getattr(self, "_current_busy_timeout_ms", None)
                    if control_connection is self._connection
                    else None
                )
                if cached_timeout == 0:
                    old_timeout = None
                else:
                    with self._busy_timeout_access(control_connection):
                        if cached_timeout is None:
                            old_timeout = control_connection.execute("PRAGMA busy_timeout").fetchone()[0]
                        else:
                            old_timeout = cached_timeout
                        if old_timeout == 0:
                            old_timeout = None
                        else:
                            control_connection.execute("PRAGMA busy_timeout=0")
                    if control_connection is self._connection:
                        self._current_busy_timeout_ms = 0
            yield
        finally:
            original_error = sys.exc_info()[1]
            try:
                if old_timeout is not None and self._transaction_cleanup_unknown is None:
                    with self._busy_timeout_access(control_connection):
                        control_connection.execute(f"PRAGMA busy_timeout={old_timeout}")
                    if control_connection is self._connection:
                        self._current_busy_timeout_ms = old_timeout
            finally:
                if deadline_tracking:
                    self._control_deadline = previous_deadline
                # Acquisition may have succeeded before it was interrupted.
                # A pre-owned RLock was never recursively acquired here.
                if not already_owned and self._lock._is_owned():
                    self._lock.release()

            # Publish evidence only after this context's cleanup completed.
            # Only our own pre-yield refusal qualifies; connection, body and
            # cleanup exceptions never enter this branch.
            if (refusal is not None and original_error is refusal
                    and refusal.__cause__ is None and _admission_failure is not None
                    and not _admission_failure):
                connection = control_connection if control_connection is not None else self._connection
                _admission_failure.append((refusal, connection))

    @contextmanager
    def _transaction(self, *, timeout_seconds: float | None = None,
                     _observe_clock: bool = True,
                     strict_deadline: float | None = None,
                     _begin_failure: list | None = None,
                     _completion_work_deadline: float | None = None) -> Iterator[tuple[sqlite3.Connection, float]]:
        if _completion_work_deadline is not None:
            if (type(_completion_work_deadline) not in (int, float)
                    or not math.isfinite(_completion_work_deadline)):
                raise ValueError('completion work deadline must be finite')
            # Preserve independently inherited caller deadlines, rather than
            # treating the short BEGIN admission slice as a work deadline.
            limits = [_completion_work_deadline]
            limits.extend(d for kernel, d in _CALLER_CONTROL_DEADLINES.get() if kernel is self)
            if self._lock._is_owned() and self._control_deadline is not None:
                limits.append(self._control_deadline)
            _completion_work_deadline = min(limits)
            remaining = _completion_work_deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('Kernel transaction control deadline elapsed')
            timeout_seconds = remaining if timeout_seconds is None else min(timeout_seconds, remaining)
        if strict_deadline is not None:
            remaining = strict_deadline - time.monotonic()
            if remaining <= 0:
                raise _TransactionAdmissionDeadlineExceeded('Kernel transaction control deadline elapsed')
            timeout_seconds = remaining if timeout_seconds is None else min(timeout_seconds, remaining)
        with self._control_lock(timeout_seconds, _admission_failure=_begin_failure):
            # The yielded handle owns BEGIN, commit and every cleanup step.
            # Never inspect or roll back a replacement connection instead.
            connection = self._connection
            deadline = self._control_deadline
            if strict_deadline is not None:
                deadline = strict_deadline if deadline is None else min(deadline, strict_deadline)
            commit_deadline = (deadline if _completion_work_deadline is None else
                               min(_completion_work_deadline, strict_deadline)
                               if strict_deadline is not None else _completion_work_deadline)
            check_commit_deadline = strict_deadline is not None or _completion_work_deadline is not None
            if connection.in_transaction:
                raise StorageIsolationError("Kernel transaction requires an idle connection")
            busy_error = None
            busy_delay = .001
            def note_failed_begin(error):
                # A fresh caller-owned list records only an exhausted BEGIN
                # that left this exact usable connection idle. It is not proof
                # about a body, COMMIT, rollback, or control-lock cleanup.
                if _begin_failure is None or _begin_failure or error.__cause__ is not None:
                    return
                try:
                    if self._connection is not connection or connection.in_transaction:
                        return
                    self._assert_connection_usable()
                except Exception:
                    return
                _begin_failure.append((error, connection))
            while True:
                if deadline is not None and time.monotonic() >= deadline:
                    if busy_error is not None:
                        note_failed_begin(busy_error)
                        raise busy_error
                    raise TimeoutError("Kernel control admission budget elapsed")
                try:
                    connection.execute("BEGIN IMMEDIATE")
                    break
                except BaseException as exc:
                    # BEGIN can be interrupted after SQLite opened the transaction.
                    if connection.in_transaction:
                        try:
                            connection.rollback()
                        except BaseException as cleanup_error:
                            self._unknown_transaction_connection = connection
                            self._raise_transaction_cleanup(exc, cleanup_error)
                        raise
                    if (not isinstance(exc, sqlite3.OperationalError) or
                            deadline is None or not is_sqlite_contention(exc)):
                        raise
                    busy_error = exc
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        note_failed_begin(exc)
                        raise
                    time.sleep(min(busy_delay, remaining))
                    busy_delay = min(.004, busy_delay * 2)
            try:
                if commit_deadline is not None and time.monotonic() >= commit_deadline:
                    if busy_error is not None:
                        raise busy_error
                    raise TimeoutError("Kernel control admission budget elapsed")
                if _observe_clock:
                    timestamp = self._advance_clock(connection)
                else:
                    row = connection.execute(
                        "SELECT watermark FROM kernel_clock WHERE singleton=1").fetchone()
                    if row is None:
                        raise RuntimeError("kernel logical clock row is missing")
                    timestamp = self._number(row[0], "clock watermark", minimum=0.0)
                connection.execute("SAVEPOINT kernel_operation")
            except BaseException as original:
                try:
                    connection.rollback()
                except BaseException as cleanup_error:
                    self._unknown_transaction_connection = connection
                    self._raise_transaction_cleanup(original, cleanup_error)
                raise
            try:
                self._precommit_authority_checks = []
                self._precommit_budget_expiry = None
                self._precommit_run_deadline = None
                self._claim_continuation = None
                self._precommit_sync_boundary = False
                yield connection, timestamp
                self._assert_connection_usable()
                if self._connection is not connection:
                    raise StorageIsolationError("Kernel transaction connection changed")
                for check in self._precommit_authority_checks:
                    if check_commit_deadline and time.monotonic() >= commit_deadline:
                        raise TimeoutError("Kernel control admission budget elapsed")
                    check()
                    if check_commit_deadline and time.monotonic() >= commit_deadline:
                        raise TimeoutError("Kernel control admission budget elapsed")
                if self._connection is not connection:
                    raise StorageIsolationError("Kernel transaction connection changed")
                if self._precommit_run_deadline is not None or self._precommit_budget_expiry is not None:
                    observed = self._advance_clock(connection)
                    if self._precommit_run_deadline is not None:
                        self._check_run_deadline(self._precommit_run_deadline, observed)
                    if self._precommit_budget_expiry is not None and self._precommit_budget_expiry <= observed:
                        error = StorageIsolationError("application budget admission expired before commit")
                        error._claim_authority_failure = True
                        raise error
                if check_commit_deadline and time.monotonic() >= commit_deadline:
                    raise TimeoutError("Kernel control admission budget elapsed")
            except BaseException as original:
                cleanup_owner = self._connection
                # An inner scope may already have lost transaction cleanup.
                # Do not inspect or alter that connection through this owner.
                if self._transaction_cleanup_unknown is not None:
                    raise
                # SQLite may roll back the entire transaction itself on errors
                # such as SQLITE_FULL. In that case the savepoint no longer
                # exists, and attempting to roll it back would hide the actual
                # storage failure from the caller.
                if not connection.in_transaction:
                    raise
                try:
                    # Clock observations made by a failed operation must survive
                    # its savepoint rollback, or a later wall-clock rollback
                    # could revive an already expired authority.
                    # This is cleanup in the already admitted transaction: it
                    # does not authorize or commit the rolled-back operation.
                    observed = connection.execute(
                        "SELECT watermark FROM kernel_clock WHERE singleton=1").fetchone()[0]
                    connection.execute("ROLLBACK TO kernel_operation")
                    connection.execute("RELEASE kernel_operation")
                    connection.execute(
                        "UPDATE kernel_clock SET watermark=MAX(watermark, ?) WHERE singleton=1",
                        (observed,))
                    commit_owner = cleanup_owner
                    try:
                        connection.commit()
                    finally:
                        self._fence_commit_connection(connection, commit_owner)
                except BaseException as cleanup_error:
                    try:
                        if connection.in_transaction:
                            connection.rollback()
                    except BaseException as rollback_error:
                        self._unknown_transaction_connection = connection
                        self._raise_transaction_cleanup(original, rollback_error, cleanup_error)
                    if not isinstance(original, Exception):
                        raise original from cleanup_error
                    raise cleanup_error from original
                if self._commit_connection_unknown is not None:
                    raise original from StorageIsolationError(
                        "Kernel cleanup clock commit connection identity is unconfirmed")
                try:
                    if self._connection is connection:
                        self._ack_completion_clock(timestamp)
                except BaseException as ack_error:
                    if not isinstance(original, Exception) or isinstance(ack_error, Exception):
                        raise original from ack_error
                    raise ack_error from original
                if self._claim_continuation is not None and getattr(original, '_claim_authority_failure', False):
                    raise BudgetScanContinuation(self._claim_continuation) from None
                raise
            else:
                try:
                    connection.execute("RELEASE kernel_operation")
                    if self._connection is not connection:
                        raise StorageIsolationError("Kernel transaction connection changed")
                    if check_commit_deadline and time.monotonic() >= commit_deadline:
                        raise TimeoutError("Kernel control admission budget elapsed")
                    commit_owner = connection
                    try:
                        connection.commit()
                    finally:
                        self._fence_commit_connection(connection, commit_owner)
                    if self._commit_connection_unknown is not None:
                        raise StorageIsolationError(
                            "Kernel commit connection identity is unconfirmed; outcome may be committed")
                    self._tx_seq += 1
                except BaseException as original:
                    # A failed/interrupted COMMIT may leave the write
                    # transaction active. Preserve the original failure while
                    # releasing only a transaction that did not commit.
                    if connection.in_transaction:
                        try:
                            connection.rollback()
                        except BaseException as cleanup_error:
                            # Reads on this connection may now see the
                            # operation's uncommitted writes. Retain both
                            # errors and fence all further use and close.
                            self._unknown_transaction_connection = connection
                            self._retain_transaction_cleanup(original, cleanup_error)
                            if not isinstance(cleanup_error, Exception) and isinstance(original, Exception):
                                raise cleanup_error from original
                            raise original from cleanup_error
                    raise
                # A failure in this optional publication follows a confirmed
                # commit and must never be mistaken for a failed COMMIT.
                if self._connection is connection:
                    self._ack_completion_clock(timestamp)
                sync_boundary = bool(self._precommit_sync_boundary)
                if (
                    sync_boundary
                    and self.durability == "tiered"
                    and self._completion_clock_connection_path is not None
                    and self._connection is connection
                    and not connection.in_transaction
                ):
                    with self._internal_maintenance_access(connection):
                        sync_wal_boundary(
                            connection,
                            db_path=self._completion_clock_connection_path,
                            durability=self.durability,
                        )
            finally:
                self._precommit_authority_checks = None
                self._precommit_budget_expiry = None
                self._precommit_run_deadline = None
                self._claim_continuation = None
                self._precommit_sync_boundary = False

    @staticmethod
    def _cas(cursor: sqlite3.Cursor, operation: str) -> None:
        if cursor.rowcount != 1:
            raise CASConflictError(f"revision CAS failed during {operation}")

    @staticmethod
    def _command(raw: str) -> ExecutionCommandV2:
        return ExecutionCommandV2.from_dict(json.loads(raw))

    @staticmethod
    def _result(raw: Optional[str]) -> Optional[ExecutionResultV2]:
        return None if raw is None else ExecutionResultV2.from_dict(json.loads(raw))

    @staticmethod
    def _lease(row: sqlite3.Row) -> Optional[ExecutionLease]:
        if row["lease_id"] is None:
            return None
        return ExecutionLease(
            execution_id=row["execution_id"],
            lease_id=row["lease_id"],
            owner=row["lease_owner"],
            fence=row["fence"],
            attempt=row["attempt"],
            expires_at=row["lease_expires_at"],
            revision=row["revision"],
        )

    def _snapshot(self, row: sqlite3.Row) -> ExecutionSnapshot:
        return ExecutionSnapshot(
            execution_id=row["execution_id"],
            state=row["state"],
            revision=row["revision"],
            attempt=row["attempt"],
            fence=row["fence"],
            redelivery_count=row["redelivery_count"],
            command=self._command(row["command_json"]),
            lease=self._lease(row),
            result=self._result(row["result_json"]),
            recovery_effect_id=row["recovery_effect_id"],
            recovery_target_state=row["recovery_target_state"],
            recovery_reason=row["recovery_reason"],
            next_attempt_at=row["next_attempt_at"],
            started_at=row["started_at"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _get_row(connection: sqlite3.Connection, execution_id: str) -> sqlite3.Row:
        row = connection.execute(
            "SELECT * FROM kernel_executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        if row is None:
            raise ExecutionNotFoundError(execution_id)
        return row

    def get(self, execution_id: str) -> ExecutionSnapshot:
        with self._readonly_connection(None) as connection:
            return self._snapshot(self._get_row(connection, execution_id))

    snapshot = get

    def _observe_execution_generation(self, execution_id: str, *, deadline: float) -> tuple[int, int]:
        """Read the committed generation without waiting on the live writer's lock."""
        path = self._completion_clock_connection_path
        if path is None:
            raise StorageIsolationError("generation observation requires a file-backed Kernel")
        expired = TimeoutError("Kernel generation observation timed out")

        def read():
            with closing(_connect_readonly(path, timeout=0)) as connection:
                connection.execute("PRAGMA query_only=ON")
                connection.execute("PRAGMA trusted_schema=OFF")
                return connection.execute(
                    "SELECT k.store_id, e.attempt, e.fence FROM kernel_store_identity AS k "
                    "LEFT JOIN kernel_executions AS e ON e.execution_id=? WHERE k.singleton=1",
                    (execution_id,),
                ).fetchone()

        row = retry_sqlite_admission(read, deadline=deadline, expired=expired)
        if time.monotonic() >= deadline:
            raise expired
        if row is None or row[0] != self._completion_clock_store_id:
            raise StorageIsolationError("Kernel generation observation store identity changed")
        if row[1] is None:
            raise ExecutionNotFoundError(execution_id)
        return row[1], row[2]

    def pending_recoveries(self, *, limit: int = 100) -> list[ExecutionSnapshot]:
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        with self._readonly_connection(None) as connection:
            rows = connection.execute(
                """SELECT * FROM kernel_executions
                   WHERE state = 'recovery_required'
                   ORDER BY updated_at, execution_id LIMIT ?""",
                (limit,),
            ).fetchall()
        return [self._snapshot(row) for row in rows]

    def _assert_lease(
        self,
        connection: sqlite3.Connection,
        lease: ExecutionLease,
        *,
        timestamp: float,
        states: Optional[set[str]] = None,
        settlement: bool = False,
    ) -> sqlite3.Row:
        if type(lease) is not ExecutionLease:
            raise TypeError("operation requires ExecutionLease")
        row = self._get_row(connection, lease.execution_id)
        return self._assert_lease_row(row, lease, timestamp=timestamp,
            states=states, settlement=settlement)

    def _assert_lease_row(self, row, lease: ExecutionLease, *, timestamp: float,
                          states: Optional[set[str]] = None, settlement: bool = False):
        """Apply the same lease authority checks to an already read row."""
        if type(lease) is not ExecutionLease:
            raise TypeError("operation requires ExecutionLease")
        context = {
            "execution_id": lease.execution_id,
            "lease_id": lease.lease_id,
            "expected_revision": lease.revision,
            "actual_revision": row["revision"],
            "attempt": lease.attempt,
            "actual_attempt": row["attempt"],
            "fence": lease.fence,
            "actual_fence": row["fence"],
            "state": row["state"],
        }
        if row["state"] in TERMINAL_STATES:
            raise StaleFenceError("terminal execution has no active lease", context=context)
        if states is not None and row["state"] not in states:
            raise StaleFenceError("lease is not valid for the current state", context=context)
        if (
            row["lease_id"] != lease.lease_id
            or row["lease_owner"] != lease.owner
            or row["revision"] != lease.revision
            or row["attempt"] != lease.attempt
            or row["fence"] != lease.fence
            or row["lease_expires_at"] != lease.expires_at
        ):
            raise StaleFenceError("lease attempt, fence, or revision is stale", context=context)
        if row["lease_expires_at"] is None or (not settlement and row["lease_expires_at"] <= timestamp):
            raise StaleFenceError("lease has expired", context=context)
        return row

    def _event(
        self,
        connection: sqlite3.Connection,
        *,
        execution_id: str,
        revision: int,
        event_type: str,
        from_state: Optional[str],
        to_state: str,
        data: Any,
        timestamp: float,
    ) -> Event:
        clock = connection.execute(
            "SELECT event_sequence FROM kernel_clock WHERE singleton = 1"
        ).fetchone()
        if clock is None or type(clock["event_sequence"]) is not int:
            raise RuntimeError("kernel event sequence is invalid")
        if clock["event_sequence"] >= MAX_SQLITE_INTEGER:
            raise OverflowError("kernel event sequence exhausted")
        sequence = clock["event_sequence"] + 1
        cursor = connection.execute(
            """UPDATE kernel_clock SET event_sequence = ?
               WHERE singleton = 1 AND event_sequence = ?""",
            (sequence, clock["event_sequence"]),
        )
        self._cas(cursor, "global event sequence")
        event = Event(
            sequence=sequence,
            event_id=f"{execution_id}:{revision}",
            execution_id=execution_id,
            revision=revision,
            event_type=event_type,
            from_state=from_state,
            to_state=to_state,
            data=data,
            created_at=timestamp,
        )
        cursor = connection.execute(
            """INSERT INTO kernel_events
               (sequence, event_id, execution_id, revision, event_type, from_state,
                to_state, data_json, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                event.sequence,
                event.event_id,
                event.execution_id,
                event.revision,
                event.event_type,
                event.from_state,
                event.to_state,
                encode_json(event.data),
                event.created_at,
            ),
        )
        self._cas(cursor, "execution event append")
        return event

    @staticmethod
    def _event_contract(row: sqlite3.Row) -> Event:
        return Event(
            sequence=row["sequence"],
            event_id=row["event_id"],
            execution_id=row["execution_id"],
            revision=row["revision"],
            event_type=row["event_type"],
            from_state=row["from_state"],
            to_state=row["to_state"],
            data=json.loads(row["data_json"]),
            created_at=row["created_at"],
        )

    def events_since(self, after_sequence: int, limit: int = 100) -> list[Event]:
        if type(after_sequence) is not int or after_sequence < 0:
            raise ValueError("after_sequence must be a non-negative integer")
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        with self._readonly_connection(None) as connection:
            rows = connection.execute(
                """SELECT * FROM kernel_events WHERE sequence > ?
                   ORDER BY sequence LIMIT ?""",
                (after_sequence, limit),
            ).fetchall()
        return [self._event_contract(row) for row in rows]

    def events(self, execution_id: str) -> list[dict[str, Any]]:
        with self._readonly_connection(None) as connection:
            rows = connection.execute(
                """SELECT * FROM kernel_events WHERE execution_id = ?
                   ORDER BY revision""",
                (execution_id,),
            ).fetchall()
        return [self._event_contract(row).to_dict() for row in rows]
