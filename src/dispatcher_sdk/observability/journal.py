"""Separate bounded telemetry storage; execution control remains Kernel-owned."""
from __future__ import annotations

import base64
from contextlib import closing, contextmanager
from functools import lru_cache
import json
import math
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Iterator, Mapping
import weakref

_STDLIB_CONNECT = sqlite3.connect


def _close_read_pool_entries(pool_map: dict[int, dict[str, Any]], writer_holder: list[Any] | None = None) -> None:
    entries = list(pool_map.values())
    pool_map.clear()
    for entry in entries:
        conn = entry.get("conn")
        lock = entry.get("lock")
        if conn is None:
            continue
        acquired = lock.acquire(timeout=0.5) if lock is not None else True
        if not acquired:
            continue
        try:
            try:
                if conn.in_transaction:
                    conn.rollback()
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
        finally:
            entry["conn"] = None
            if lock is not None:
                lock.release()
    if writer_holder is not None:
        w_conn = writer_holder[0]
        writer_holder[0] = None
        writer_holder[1] = None
        writer_holder[2] = None
        if w_conn is not None:
            try:
                if w_conn.in_transaction:
                    w_conn.rollback()
            except Exception:
                pass
            try:
                w_conn.close()
            except Exception:
                pass

from .._inspection import InspectionBudget, InspectionBudgetExceeded
from .._sqlite_admission import inprocess_write_gate, retry_sqlite_admission
from .._sqlite_errors import is_sqlite_contention
from ..durability import Durability, sync_wal_boundary, validate_durability
from .contracts import ObservationError, ObservationIdentity, ObservationOptions, ObservationTransactionResult, identifier, positive


SCHEMA_VERSION = 1


def _record_cleanup_error(error: BaseException, cleanup_error: BaseException) -> None:
    """Retain cleanup failures even on Python versions without add_note."""
    error.observation_cleanup_errors = (*getattr(error, "observation_cleanup_errors", ()), cleanup_error)
    if hasattr(error, "add_note"):
        error.add_note(f"Observation cleanup failed: {cleanup_error!r}")


class _ObservationWriteBudgetExceeded(TimeoutError):
    """One write attempt expired; retry requires a confirmed rollback."""
    rollback_confirmed = False


SCHEMA = """
CREATE TABLE obs_meta(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 version INTEGER NOT NULL CHECK(version=1), kernel_path TEXT NOT NULL, source_id TEXT NOT NULL);
CREATE TABLE obs_current(execution_id TEXT PRIMARY KEY, attempt INTEGER NOT NULL,
 fence INTEGER NOT NULL, identity_json TEXT NOT NULL, bound_at REAL NOT NULL);
CREATE TABLE obs_sources(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 source_id TEXT NOT NULL, sequence INTEGER NOT NULL, identity_json TEXT NOT NULL,
 metrics_json TEXT NOT NULL, tails_json TEXT NOT NULL, captured_at REAL NOT NULL,
 persisted_at REAL NOT NULL, gaps INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'active',
 source_scope TEXT, incarnation INTEGER, coverage_json TEXT NOT NULL DEFAULT '[]',
 PRIMARY KEY(execution_id,attempt,fence,source_id));
CREATE INDEX obs_sources_active ON obs_sources(execution_id,attempt,fence,state);
CREATE TABLE obs_collector_scopes(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 source_scope TEXT NOT NULL, generation INTEGER NOT NULL, current_source_id TEXT,
 history_metrics_json TEXT NOT NULL DEFAULT '{}',
 PRIMARY KEY(execution_id,attempt,fence,source_scope));
CREATE TABLE obs_collectors(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 source_id TEXT NOT NULL, source_scope TEXT NOT NULL, incarnation INTEGER NOT NULL,
 coverage_json TEXT NOT NULL, state TEXT NOT NULL, registered_at REAL NOT NULL,
 PRIMARY KEY(execution_id,attempt,fence,source_id));
CREATE TABLE obs_events(sequence INTEGER PRIMARY KEY AUTOINCREMENT,
 execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 source_id TEXT NOT NULL, kind TEXT NOT NULL, captured_at REAL NOT NULL,
 persisted_at REAL NOT NULL, payload TEXT NOT NULL);
CREATE INDEX obs_events_execution ON obs_events(execution_id,attempt,fence,sequence);
CREATE TABLE obs_phases(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 phase TEXT NOT NULL, captured_at REAL NOT NULL, persisted_at REAL NOT NULL, details TEXT NOT NULL,
 PRIMARY KEY(execution_id,attempt,fence,phase));
CREATE TABLE obs_processes(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 process_id TEXT NOT NULL, registration TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'unknown',
 observed_at REAL, persisted_at REAL NOT NULL, evidence TEXT NOT NULL, unknown_reason TEXT,
 PRIMARY KEY(execution_id,attempt,fence,process_id));
CREATE TABLE obs_waits(execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 wait_id TEXT NOT NULL, state TEXT NOT NULL, started_at REAL NOT NULL, ended_at REAL,
 details TEXT NOT NULL, persisted_at REAL NOT NULL,
 PRIMARY KEY(execution_id,attempt,fence,wait_id));
CREATE TABLE obs_policies(policy_id TEXT NOT NULL, version INTEGER NOT NULL,
 execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 policy_json TEXT NOT NULL, target_json TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'active',
 revision INTEGER NOT NULL DEFAULT 1, baseline_at REAL, next_sample_at REAL,
 continuity_id TEXT, progress_revision INTEGER NOT NULL DEFAULT 0,
 consecutive INTEGER NOT NULL DEFAULT 0, episode_id TEXT,
 PRIMARY KEY(policy_id,version,execution_id,attempt,fence));
CREATE TABLE obs_windows(window_id TEXT PRIMARY KEY, policy_id TEXT NOT NULL, version INTEGER NOT NULL,
 execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 started_at REAL NOT NULL, ended_at REAL NOT NULL, state TEXT NOT NULL,
 baseline_revision INTEGER, end_revision INTEGER, details TEXT NOT NULL,
 window_revision INTEGER NOT NULL,
 UNIQUE(policy_id,version,execution_id,attempt,fence,window_revision));
CREATE TABLE obs_episodes(episode_id TEXT PRIMARY KEY, policy_id TEXT NOT NULL, version INTEGER NOT NULL,
 execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, fence INTEGER NOT NULL,
 progress_revision INTEGER NOT NULL, state TEXT NOT NULL, started_at REAL NOT NULL, ended_at REAL,
 notification_id TEXT NOT NULL UNIQUE, details TEXT NOT NULL);
CREATE TABLE obs_outbox(notification_id TEXT PRIMARY KEY, episode_id TEXT NOT NULL UNIQUE,
 payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', created_at REAL NOT NULL,
 bridged_at REAL, last_error TEXT, attempts INTEGER NOT NULL DEFAULT 0,
 max_attempts INTEGER NOT NULL DEFAULT 5, lease_id TEXT, owner TEXT, expires_at REAL,
 next_attempt_at REAL NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 1);
CREATE INDEX obs_outbox_pending ON obs_outbox(state,next_attempt_at);
"""


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _bounded_json(value: Any, maximum: int) -> str:
    """Reject large input containers before allocating their serialized form."""
    remaining = maximum
    nodes = 0
    def visit(item: Any, depth: int) -> None:
        nonlocal remaining, nodes
        nodes += 1
        if depth > 8 or nodes > 256:
            raise ValueError("observation payload is too complex")
        if isinstance(item, str):
            if len(item) > remaining:
                raise ValueError("observation payload exceeds its byte limit")
            remaining -= len(item.encode("utf-8"))
        elif isinstance(item, dict):
            if len(item) > 64:
                raise ValueError("observation payload has too many fields")
            for key, child in item.items():
                if not isinstance(key, str):
                    raise ValueError("observation field names must be strings")
                visit(key, depth + 1)
                visit(child, depth + 1)
        elif isinstance(item, (tuple, list)):
            if len(item) > 128:
                raise ValueError("observation payload has too many items")
            for child in item:
                visit(child, depth + 1)
        elif item is not None and type(item) not in (int, float, bool):
            raise ValueError("observation payload must contain JSON values")
        if remaining < 0:
            raise ValueError("observation payload exceeds its byte limit")
    visit(value, 0)
    encoded = _json(value)
    if len(encoded.encode("utf-8")) > maximum:
        raise ValueError("observation payload exceeds its byte limit")
    return encoded


def _execute_schema(connection: sqlite3.Connection) -> None:
    for statement in SCHEMA.split(";"):
        if statement.strip():
            connection.execute(statement)


def _install_child_schema(connection: sqlite3.Connection) -> None:
    # The scheduling component owns these tables. They are installed only
    # with a new journal, never implicitly by a diagnostic read/open.
    from ..execution_kernel.children import CHILD_SCHEMA
    for statement in CHILD_SCHEMA.split(";"):
        if statement.strip():
            connection.execute(statement)


def _key(identity: ObservationIdentity) -> tuple[str, int, int]:
    return identity.execution_id, identity.attempt, identity.fence


def _json_size(value: Any, budget: InspectionBudget, maximum: int) -> int:
    """One streaming pass, checking Python serialization against its deadline."""
    size = 0
    for chunk in json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":")).iterencode(value):
        budget.check()
        size += len(chunk.encode("utf-8"))
        if size > maximum:
            return maximum + 1
    budget.check()
    return size


_OBS_SCHEMA_QUERY = "SELECT type,name,sql FROM sqlite_master WHERE name GLOB 'obs_*' ORDER BY type,name"


@lru_cache(maxsize=1)
def _expected_obs_schema_rows() -> tuple[tuple[Any, ...], ...]:
    reference = sqlite3.connect(":memory:")
    try:
        _execute_schema(reference)
        return tuple(tuple(row) for row in reference.execute(_OBS_SCHEMA_QUERY))
    finally:
        reference.close()


class _ReadLimitExceeded(RuntimeError):
    pass


class ObservationJournal:
    """An opt-in sidecar bound to a host-supplied storage identity.

    Only writer construction initializes a new file. Reader construction opens
    mode=ro and neither creates files nor runs persistent PRAGMAs or DDL.
    Every operation has its own connection so telemetry cannot hold a shared
    Kernel connection or Python execution-control lock.
    """

    def __init__(self, path: str | Path, *, kernel_path: str | Path, source_id: str,
                 options: ObservationOptions | None = None, writer: bool = True,
                 clock=None, durability: Durability = "full", _existing_only: bool = False) -> None:
        if type(_existing_only) is not bool or (_existing_only and not writer):
            raise ValueError("existing writer attachment requires a writable journal")
        if str(path) == ":memory:" or str(kernel_path) == ":memory:":
            raise ValueError("observation storage requires durable file paths")
        self.path = Path(path).resolve()
        self.kernel_path = str(Path(kernel_path).resolve())
        if str(self.path) == self.kernel_path:
            raise ValueError("observation journal must be separate from Kernel storage")
        self.source_id = identifier(source_id, "source_id")
        self.options = options or ObservationOptions()
        self.writer = writer
        self.clock = clock or time.time
        self.durability = validate_durability(durability)
        self._schema_pending = _existing_only
        self._read_pool_enabled = False
        self._read_pool_lock = threading.Lock()
        self._read_pool: dict[int, dict[str, Any]] = {}
        self._read_pool_finalizer = None
        self._writer_pool_holder: list[Any] = [None, None, None]
        if _existing_only:
            # Runtime supplied an already initialized sidecar. Each first
            # operation validates it inside that operation's original bound.
            # Constructing a child capability must not need SQLite admission.
            return
        if writer:
            self.initialize()
        else:
            with self._read_connection(self.options.query_timeout) as (connection, _):
                self._validate(connection)

    @classmethod
    def open_readonly(cls, path: str | Path, *, kernel_path: str | Path,
                      source_id: str, options: ObservationOptions | None = None,
                      clock=None) -> ObservationJournal:
        return cls(path, kernel_path=kernel_path, source_id=source_id,
                   options=options, writer=False, clock=clock)

    @classmethod
    def _open_existing_writer(cls, path: str | Path, *, kernel_path: str | Path,
                              source_id: str, options: ObservationOptions | None = None,
                              clock=None, durability: Durability = "full") -> ObservationJournal:
        """Attach Runtime's initialized sidecar without recreating or opening it."""
        return cls(path, kernel_path=kernel_path, source_id=source_id, options=options,
                   clock=clock, durability=durability, _existing_only=True)

    def _validate_existing_writer(self, connection: sqlite3.Connection, *, deadline: float) -> None:
        if not self._schema_pending:
            return
        self._validate(connection)
        if connection.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            raise ObservationError("existing observation journal requires WAL mode")
        if time.monotonic() >= deadline:
            raise _ObservationWriteBudgetExceeded("observation schema admission budget elapsed")
        self._schema_pending = False

    def _validate(self, connection: sqlite3.Connection) -> None:
        self._validate_binding(connection)
        if tuple(tuple(row) for row in connection.execute(_OBS_SCHEMA_QUERY)) != _expected_obs_schema_rows():
            raise ObservationError("observation schema differs from its declared version")

    def _validate_binding(self, connection: sqlite3.Connection) -> None:
        row = connection.execute("SELECT * FROM obs_meta").fetchall()
        if len(row) != 1 or tuple(row[0]) != (1, SCHEMA_VERSION, self.kernel_path, self.source_id):
            raise ObservationError("observation schema or source binding differs")

    def initialize(self) -> None:
        if not self.writer:
            raise ObservationError("read-only observation journal cannot initialize")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if os.path.lexists(self.path.parent / ".sdk-snapshot-readonly"):
            raise PermissionError("authenticated snapshot requires explicit activation; SDK writers are disabled")
        from ..storage_connection import _assert_not_retired
        _assert_not_retired(self.path)
        try:
            zero_file = (
                (not self.path.exists() or os.path.getsize(self.path) == 0)
                and not os.path.exists(str(self.path) + "-wal")
            )
        except OSError:
            zero_file = False
        connection = sqlite3.connect(self.path, timeout=self.options.write_timeout, isolation_level=None)
        try:
            def _create_journal_tables() -> None:
                connection.execute("BEGIN IMMEDIATE")
                # Recheck after obtaining the write lock for concurrent opens.
                if connection.execute("SELECT 1 FROM sqlite_master WHERE name='obs_meta'").fetchone():
                    self._validate(connection)
                else:
                    _execute_schema(connection)
                    _install_child_schema(connection)
                    connection.execute("INSERT INTO obs_meta VALUES(1,?,?,?)",
                                       (SCHEMA_VERSION, self.kernel_path, self.source_id))
                connection.commit()

            def _ensure_wal(*, empty_db: bool) -> None:
                # Unlike the shared durability helper, negotiation never retries
                # for 30 seconds: telemetry uses its configured short busy bound.
                mode_row = connection.execute("PRAGMA journal_mode").fetchone()
                mode = mode_row[0] if mode_row is not None else None
                if mode != "wal":
                    if empty_db:
                        connection.execute("PRAGMA synchronous=0")
                    mode = connection.execute("PRAGMA journal_mode=WAL").fetchone()[0]
                if mode != "wal":
                    raise ObservationError("observation journal requires WAL mode")

            if zero_file:
                connection.execute("PRAGMA synchronous=0")
                connection.execute("PRAGMA auto_vacuum=INCREMENTAL")
                _create_journal_tables()
                _ensure_wal(empty_db=False)
                connection.execute(f"PRAGMA synchronous={2 if self.durability == 'full' else 1}")
                return
            tables = connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            if tables:
                self._validate(connection)
            _ensure_wal(empty_db=not tables)
            if tables:
                connection.execute(f"PRAGMA synchronous={2 if self.durability == 'full' else 1}")
                # A validated existing journal needs no write transaction.
                # Workers opening it must not contend with activity flushes.
                return
            connection.execute("PRAGMA synchronous=1")
            _create_journal_tables()
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise
        finally:
            connection.close()

    @contextmanager
    def _transaction(self, *, timeout_seconds: float | None = None,
                     _deadline: float | None = None,
                     operation: str = "observation_write_transaction",
                     _connection: sqlite3.Connection | None = None) -> Iterator[tuple[sqlite3.Connection, float]]:
        if not self.writer:
            raise ObservationError("read-only observation journal cannot write")
        if os.path.lexists(self.path.parent / ".sdk-snapshot-readonly"):
            raise PermissionError("authenticated snapshot requires explicit activation; SDK writers are disabled")
        from ..storage_connection import _assert_not_retired
        _assert_not_retired(self.path)
        duration = self.options.write_timeout if timeout_seconds is None else min(
            self.options.write_timeout, positive(timeout_seconds, "timeout_seconds"))
        deadline = time.monotonic() + duration
        budget_source = "write_timeout" if timeout_seconds is None or self.options.write_timeout <= timeout_seconds else "timeout_seconds"
        if _deadline is not None:
            if _deadline < deadline:
                budget_source = "caller_deadline"
            deadline = min(deadline, _deadline)
        owns_connection = _connection is None
        connection = _connection
        entered = False
        phase = "admission"
        failure = None
        use_pooled_writer = False
        pooled_holder = getattr(self, "_writer_pool_holder", None)
        def admit(operation, *, commit=False):
            return retry_sqlite_admission(operation, deadline=deadline,
                expired=_ObservationWriteBudgetExceeded("observation write admission budget elapsed"),
                transaction_retained=(lambda: connection.in_transaction) if commit else None)
        def _gate_expired():
            err = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
            err.rollback_confirmed = True
            err.observation_transaction = ObservationTransactionResult(
                operation=operation, phase="admission",
                sqlite_errorcode=None, sqlite_errorname=None,
                budget_source=budget_source, transaction_entered=False,
                rollback_confirmed=True, outcome="not_applied",
                replay_safe=None, rollback_error=None)
            return err
        with inprocess_write_gate(self.path, deadline=deadline, expired_factory=_gate_expired):
            try:
                if time.monotonic() >= deadline:
                    raise _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
                if connection is None:
                    use_pooled_writer = (
                        pooled_holder is not None
                        and getattr(self, "_read_pool_enabled", False)
                        and sqlite3.connect is _STDLIB_CONNECT
                    )
                    w_stamp = None
                    if use_pooled_writer:
                        try:
                            st = os.stat(self.path)
                            w_stamp = (st.st_dev, st.st_ino)
                        except OSError:
                            use_pooled_writer = False
                    if use_pooled_writer:
                        sync_val = 2 if self.durability == "full" else 1
                        w_conn = pooled_holder[0]
                        if w_conn is not None and (pooled_holder[1] != w_stamp or w_conn.in_transaction):
                            pooled_holder[0] = None
                            pooled_holder[1] = None
                            pooled_holder[2] = None
                            try:
                                w_conn.close()
                            except Exception:
                                pass
                            w_conn = None
                        if w_conn is None:
                            w_conn = sqlite3.connect(
                                self.path.as_uri() + "?mode=rw",
                                uri=True,
                                timeout=0,
                                check_same_thread=False,
                            )
                            w_conn.row_factory = sqlite3.Row
                            w_conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                            try:
                                admit(lambda: w_conn.execute("PRAGMA trusted_schema=OFF"))
                                admit(lambda: w_conn.execute(f"PRAGMA synchronous={sync_val}"))
                            except BaseException:
                                try:
                                    w_conn.close()
                                except Exception:
                                    pass
                                raise
                            pooled_holder[0] = w_conn
                            pooled_holder[1] = w_stamp
                            pooled_holder[2] = sync_val
                        else:
                            w_conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                            if pooled_holder[2] != sync_val:
                                admit(lambda: w_conn.execute(f"PRAGMA synchronous={sync_val}"))
                                pooled_holder[2] = sync_val
                        connection = w_conn
                        owns_connection = False
                    else:
                        connection = sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True, timeout=0)
                connection.row_factory = sqlite3.Row
                if not use_pooled_writer:
                    sync_val = 2 if self.durability == "full" else 1
                    is_pooled_external = pooled_holder is not None and connection is pooled_holder[0]
                    if not is_pooled_external:
                        connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                        if owns_connection:
                            admit(lambda: connection.execute("PRAGMA trusted_schema=OFF"))
                        admit(lambda: connection.execute(f"PRAGMA synchronous={sync_val}"))
                    elif pooled_holder[2] != sync_val:
                        admit(lambda: connection.execute(f"PRAGMA synchronous={sync_val}"))
                        pooled_holder[2] = sync_val
                admit(lambda: connection.execute("BEGIN IMMEDIATE"))
                entered = True
                phase = "validation"
                admit(lambda: self._validate_binding(connection))
                admit(lambda: self._validate_existing_writer(connection, deadline=deadline))
                if time.monotonic() >= deadline:
                    raise _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
                now = float(self.clock())
                if not math.isfinite(now):
                    raise ObservationError("observation wall clock is not finite")
                phase = "body"
                yield connection, now
                if time.monotonic() >= deadline:
                    raise _ObservationWriteBudgetExceeded("observation write operation budget elapsed")
                phase = "commit"
                admit(connection.commit, commit=True)
                phase = "committed"
                if self.durability == "tiered" and operation != "write_batch" and not connection.in_transaction:
                    try:
                        connection.set_progress_handler(None, 0)
                    except Exception:
                        pass
                    sync_wal_boundary(connection, db_path=self.path, durability=self.durability)
            except BaseException as error:
                failure = error
                rollback_error = None
                rollback_confirmed = not entered
                if connection is not None and connection.in_transaction:
                    try:
                        connection.rollback()
                        rollback_confirmed = not connection.in_transaction
                    except BaseException as rollback_failure:
                        rollback_error = rollback_failure
                        rollback_confirmed = False
                if isinstance(error, _ObservationWriteBudgetExceeded):
                    error.rollback_confirmed = rollback_confirmed
                if (use_pooled_writer and not rollback_confirmed and pooled_holder is not None
                        and connection is pooled_holder[0]):
                    pooled_holder[0] = None
                    pooled_holder[1] = None
                    pooled_holder[2] = None
                    owns_connection = True
                error.observation_transaction = ObservationTransactionResult(
                    operation=operation, phase=phase,
                    sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                    sqlite_errorname=getattr(error, "sqlite_errorname", None),
                    budget_source=budget_source, transaction_entered=entered,
                    rollback_confirmed=rollback_confirmed,
                    outcome="not_applied" if rollback_confirmed else "unknown",
                    replay_safe=None, rollback_error=rollback_error)
                if rollback_error is not None:
                    _record_cleanup_error(error, rollback_error)
                raise
            finally:
                if use_pooled_writer and connection is not None:
                    try:
                        connection.set_progress_handler(None, 0)
                    except Exception:
                        pass
                    if not owns_connection and not getattr(self, "_read_pool_enabled", False):
                        if pooled_holder is not None and connection is pooled_holder[0]:
                            pooled_holder[0] = None
                            pooled_holder[1] = None
                            pooled_holder[2] = None
                        owns_connection = True
                if owns_connection and connection is not None:
                    try:
                        connection.close()
                    except BaseException as close_error:
                        if failure is None:
                            close_error.observation_transaction = ObservationTransactionResult(
                                operation=operation, phase="close",
                                sqlite_errorcode=getattr(close_error, "sqlite_errorcode", None),
                                sqlite_errorname=getattr(close_error, "sqlite_errorname", None),
                                budget_source=budget_source, transaction_entered=entered,
                                rollback_confirmed=False,
                                outcome="applied" if phase == "committed" else "unknown",
                                replay_safe=None)
                            raise
                        _record_cleanup_error(failure, close_error)

    @contextmanager
    def _flush_anchor(self):
        """Keep WAL admission warm only while its owning flusher is alive.

        This idle readonly connection has no transaction or retained cursor.
        Writes still use their original independent connections and durability.
        Admission is best effort; failed physical close retains this worker's
        ownership until the same connection actually closes.
        """
        connection = None
        try:
            budget = InspectionBudget(min(self.options.write_timeout,
                                          self.options.query_timeout), None)
            budget.check()
            connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=0)
            budget.install(connection)
            for statement in ("PRAGMA query_only=ON", "PRAGMA trusted_schema=OFF"):
                with closing(connection.execute(statement)):
                    budget.check()
            with closing(connection.execute("PRAGMA journal_mode")) as cursor:
                if cursor.fetchone() != ("wal",):
                    raise ObservationError("observation flush anchor requires WAL mode")
            with closing(connection.execute(
                    "SELECT singleton=1 AND version=? AND kernel_path=? AND source_id=? "
                    "FROM obs_meta LIMIT 2", (SCHEMA_VERSION, self.kernel_path, self.source_id))) as cursor:
                if cursor.fetchall() != [(1,)]:
                    raise ObservationError("observation flush anchor binding differs")
            budget.check()
            if connection.in_transaction:
                raise ObservationError("observation flush anchor retained a transaction")
            InspectionBudget.clear(connection)
        except Exception:
            # An optimization cannot prevent the ordinary independently
            # bounded flusher from attempting its original telemetry work.
            # Failed setup may still own an unfinished statement/snapshot;
            # discard it before ordinary work, retaining the worker if that
            # physical release itself is unresolved.
            if connection is not None:
                self._close_flush_anchor(connection)
                connection = None
        try:
            yield
        finally:
            if connection is not None:
                self._close_flush_anchor(connection)

    @staticmethod
    def _close_flush_anchor(connection) -> None:
        while True:
            try:
                connection.close()
                return
            except Exception:
                # No flush replay or new business allowance. Runtime keeps
                # this live worker/storage/capacity charged until release.
                time.sleep(.05)

    def enable_read_pool(self) -> None:
        if os.name == "nt":
            return
        with self._read_pool_lock:
            self._read_pool_enabled = True
            if self._read_pool_finalizer is None:
                self._read_pool_finalizer = weakref.finalize(
                    self, _close_read_pool_entries, self._read_pool, self._writer_pool_holder
                )

    def close_read_pool(self) -> None:
        with self._read_pool_lock:
            self._read_pool_enabled = False
            entries = list(self._read_pool.values())
            self._read_pool.clear()
            fin = self._read_pool_finalizer
            self._read_pool_finalizer = None
            if fin is not None:
                fin.detach()
        for entry in entries:
            conn = entry.get("conn")
            lock = entry.get("lock")
            if conn is None:
                continue
            acquired = lock.acquire(timeout=0.5) if lock is not None else True
            if not acquired:
                continue
            try:
                try:
                    if conn.in_transaction:
                        conn.rollback()
                except Exception:
                    pass
                try:
                    conn.close()
                except Exception:
                    pass
            finally:
                entry["conn"] = None
                if lock is not None:
                    lock.release()
        holder = getattr(self, "_writer_pool_holder", None)
        if holder is not None and self.writer:
            w_conn = None
            try:
                with inprocess_write_gate(
                    self.path,
                    deadline=time.monotonic() + 0.5,
                    expired_factory=lambda: TimeoutError("close_read_pool"),
                ):
                    w_conn = holder[0]
                    holder[0] = None
                    holder[1] = None
                    holder[2] = None
            except TimeoutError:
                pass
            if w_conn is not None:
                try:
                    if not w_conn.in_transaction and self.durability == "tiered":
                        try:
                            sync_wal_boundary(w_conn, db_path=self.path, durability=self.durability, truncate=True)
                        except Exception:
                            pass
                    if w_conn.in_transaction:
                        w_conn.rollback()
                except Exception:
                    pass
                try:
                    w_conn.close()
                except Exception:
                    pass

    @contextmanager
    def _read_connection(self, timeout: float, budget: InspectionBudget | None = None):
        budget = budget or InspectionBudget(positive(timeout, "timeout"), None)
        budget.check()
        if getattr(self, "_read_pool_enabled", False) and sqlite3.connect is _STDLIB_CONNECT:
            try:
                st = os.stat(self.path)
                stamp: tuple[int, int] | None = (st.st_dev, st.st_ino)
            except OSError:
                stamp = None
            if stamp is not None:
                tid = threading.get_ident()
                evicted: list[sqlite3.Connection] = []
                with self._read_pool_lock:
                    if self._read_pool_enabled:
                        entry = self._read_pool.get(tid)
                        if entry is not None:
                            if entry["thread"]() is not threading.current_thread():
                                entry["thread"] = weakref.ref(threading.current_thread())
                        else:
                            if len(self._read_pool) >= 32:
                                for k in list(self._read_pool):
                                    v = self._read_pool[k]
                                    t_obj = v["thread"]()
                                    if t_obj is None or not t_obj.is_alive():
                                        lk = v["lock"]
                                        if lk.acquire(blocking=False):
                                            try:
                                                c = v.get("conn")
                                                if (c is None or not c.in_transaction) and v.get("depth", 0) == 0:
                                                    self._read_pool.pop(k, None)
                                                    if c is not None:
                                                        evicted.append(c)
                                                    v["conn"] = None
                                            finally:
                                                lk.release()
                                while len(self._read_pool) >= 32:
                                    evicted_one = False
                                    for k in list(self._read_pool):
                                        if k == tid:
                                            continue
                                        v = self._read_pool[k]
                                        lk = v["lock"]
                                        if lk.acquire(blocking=False):
                                            try:
                                                c = v.get("conn")
                                                if (c is None or not c.in_transaction) and v.get("depth", 0) == 0:
                                                    self._read_pool.pop(k, None)
                                                    if c is not None:
                                                        evicted.append(c)
                                                    v["conn"] = None
                                                    evicted_one = True
                                                    break
                                            finally:
                                                lk.release()
                                    if not evicted_one:
                                        break
                            entry = {
                                "conn": None,
                                "lock": threading.RLock(),
                                "thread": weakref.ref(threading.current_thread()),
                                "stamp": None,
                                "depth": 0,
                            }
                            self._read_pool[tid] = entry
                    else:
                        entry = None
                for old in evicted:
                    try:
                        old.close()
                    except Exception:
                        pass
                if entry is not None:
                    with entry["lock"]:
                        depth = int(entry.get("depth", 0))
                        conn = entry.get("conn")
                        if depth == 0 and conn is not None and entry.get("stamp") != stamp and not conn.in_transaction:
                            try:
                                conn.close()
                            except Exception:
                                pass
                            entry["conn"] = None
                            conn = None
                        if conn is None:
                            conn = sqlite3.connect(
                                self.path.as_uri() + "?mode=ro",
                                uri=True,
                                timeout=0,
                                isolation_level=None,
                                check_same_thread=False,
                            )
                            conn.row_factory = sqlite3.Row
                            try:
                                conn.execute("PRAGMA query_only=ON")
                                conn.execute("PRAGMA trusted_schema=OFF")
                            except BaseException:
                                conn.close()
                                raise
                            entry["conn"] = conn
                            entry["stamp"] = stamp
                        if depth == 0:
                            entry["broken"] = False
                        entry["depth"] = depth + 1
                        try:
                            if depth == 0:
                                budget.install(conn)
                                conn.execute("BEGIN")
                                while True:
                                    budget.check()
                                    try:
                                        self._validate_binding(conn)
                                        break
                                    except sqlite3.OperationalError as error:
                                        code = getattr(error, "sqlite_errorcode", None)
                                        contention = (
                                            code & 255 in (5, 6)
                                            if type(code) is int
                                            else str(error).lower() in {
                                                "database is locked",
                                                "database table is locked",
                                                "database schema is locked",
                                            }
                                        )
                                        if not contention:
                                            raise
                                        budget.check()
                                        time.sleep(min(.01, budget.sqlite_timeout_seconds))
                                budget.check()
                                self._validate_existing_writer(
                                    conn, deadline=time.monotonic() + budget.sqlite_timeout_seconds
                                )
                            budget.check()
                            yield conn, budget
                        except BaseException:
                            entry["broken"] = True
                            raise
                        finally:
                            new_depth = int(entry.get("depth", 1)) - 1
                            entry["depth"] = new_depth
                            if new_depth == 0:
                                broken = bool(entry.get("broken"))
                                entry["broken"] = False
                                try:
                                    InspectionBudget.clear(conn)
                                except Exception:
                                    broken = True
                                try:
                                    if conn.in_transaction:
                                        conn.rollback()
                                except Exception:
                                    broken = True
                                if broken or not self._read_pool_enabled:
                                    entry["conn"] = None
                                    try:
                                        conn.close()
                                    except Exception:
                                        pass
                    return
        # SQLite's busy handler counts requested sleep durations, which can
        # overrun a wall-clock budget on a coarse or delayed host scheduler.
        # Let the Python admission loop observe the original deadline between
        # immediate reads instead of spending it inside native busy sleeps.
        connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True,
                                     timeout=0)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("PRAGMA query_only=ON")
            connection.execute("PRAGMA trusted_schema=OFF")
            budget.install(connection)
            connection.execute("BEGIN")
            while True:
                budget.check()
                try:
                    self._validate_binding(connection)
                    break
                except sqlite3.OperationalError as error:
                    code = getattr(error, "sqlite_errorcode", None)
                    contention = (code & 255 in (5, 6) if type(code) is int else str(error).lower() in {
                        "database is locked", "database table is locked", "database schema is locked"})
                    if not contention:
                        raise
                    budget.check()
                    time.sleep(min(.01, budget.sqlite_timeout_seconds))
            budget.check()
            self._validate_existing_writer(connection, deadline=time.monotonic() + budget.sqlite_timeout_seconds)
            budget.check()
            yield connection, budget
        finally:
            connection.close()

    def bind_current(self, identity: ObservationIdentity) -> bool:
        """Bind an authoritative current identity; old bindings cannot regress it."""
        with self._transaction(operation="bind_current") as (connection, now):
            return self._bind_current_in_tx(connection, identity, now)

    @staticmethod
    def _bind_current_in_tx(connection: sqlite3.Connection, identity: ObservationIdentity, now: float) -> bool:
        row = connection.execute("SELECT * FROM obs_current WHERE execution_id=?",
                                 (identity.execution_id,)).fetchone()
        encoded = _json(identity.to_dict())
        if row is not None:
            old = json.loads(row["identity_json"])
            old_order = (old["generation"], row["attempt"], row["fence"])
            order = (identity.generation, identity.attempt, identity.fence)
            if order < old_order:
                return False
            if order == old_order:
                if row["identity_json"] != encoded:
                    raise ObservationError("current identity was rebound with different provenance")
                return True
        connection.execute(
            "INSERT INTO obs_current VALUES(?,?,?,?,?) ON CONFLICT(execution_id) DO UPDATE SET "
            "attempt=excluded.attempt,fence=excluded.fence,identity_json=excluded.identity_json,bound_at=excluded.bound_at",
            (*_key(identity), encoded, now))
        return True

    def _event(self, connection, identity, source_id, kind, captured_at, details, now):
        encoded = _bounded_json(details, min(4096, self.options.batch_bytes))
        inserted = connection.execute("INSERT INTO obs_events(execution_id,attempt,fence,source_id,kind,"
                                      "captured_at,persisted_at,payload) VALUES(?,?,?,?,?,?,?,?)",
                                      (*_key(identity), source_id, kind, captured_at, now, encoded))
        if kind == "phase":
            phase = identifier(details["phase"], "phase")
            connection.execute("INSERT INTO obs_phases VALUES(?,?,?,?,?,?,?) "
                               "ON CONFLICT(execution_id,attempt,fence,phase) DO UPDATE SET "
                               "captured_at=MAX(captured_at,excluded.captured_at),persisted_at=excluded.persisted_at,details=excluded.details",
                               (*_key(identity), phase, captured_at, now, encoded))
        elif kind == "native_activity":
            source = identifier(details["source"], "native activity source")
            slot = "phase" if "phase" in details else "state"
            summary = _bounded_json({**details, "sequence": inserted.lastrowid, "collector_id": source_id},
                                    min(4096, self.options.batch_bytes))
            connection.execute("INSERT INTO obs_phases SELECT ?,?,?,?,?,?,? WHERE EXISTS ("
                               "SELECT 1 FROM obs_collector_scopes WHERE execution_id=? AND attempt=? AND fence=? "
                               "AND source_scope='handler' AND current_source_id=?) "
                               "ON CONFLICT(execution_id,attempt,fence,phase) DO UPDATE SET "
                               "captured_at=excluded.captured_at,persisted_at=excluded.persisted_at,details=excluded.details",
                               (*_key(identity), f"native_activity:{source}:{slot}", captured_at, now, summary,
                                *_key(identity), source_id))
        elif kind in ("wait_begin", "wait_end"):
            wait_id = identifier(details["wait_id"], "wait_id")
            started = details["started_at"]
            if type(started) not in (int, float) or not math.isfinite(started):
                raise ValueError("wait capture time must be finite")
            wait_details = _bounded_json({**details["wait"], "_collector_source_id": source_id}, 4096)
            old = connection.execute("SELECT started_at,details FROM obs_waits WHERE execution_id=? AND attempt=? AND fence=? AND wait_id=?",
                                     (*_key(identity), wait_id)).fetchone()
            if old is not None and (old["started_at"] != started or old["details"] != wait_details):
                raise ObservationError("wait identity was replayed with different original facts")
            ended = captured_at if kind == "wait_end" else None
            connection.execute("INSERT INTO obs_waits VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(execution_id,attempt,fence,wait_id) DO NOTHING",
                               (*_key(identity), wait_id, "ended" if ended is not None else "waiting",
                                started, ended, wait_details, now))
            if ended is not None:
                connection.execute("UPDATE obs_waits SET state='ended',ended_at=CASE WHEN ended_at IS NULL THEN ? ELSE MAX(ended_at,?) END,persisted_at=? "
                                   "WHERE execution_id=? AND attempt=? AND fence=? AND wait_id=?",
                                   (ended, ended, now, *_key(identity), wait_id))

    def phase(self, identity: ObservationIdentity, phase: str, *, captured_at: float | None = None,
              details: Mapping[str, Any] | None = None, source_id: str = "runtime",
              timeout_seconds: float | None = None) -> None:
        identifier(phase, "phase")
        with self._transaction(timeout_seconds=timeout_seconds, operation="phase") as (connection, now):
            self._event(connection, identity, source_id, "phase", now if captured_at is None else captured_at,
                        {"phase": phase, "details": dict(details or {})}, now)

    def _validate_batch_inputs(self, identity: ObservationIdentity, *, source_id: str, sequence: int,
                               metrics: Mapping[str, Any], captured_at: float,
                               tails: Mapping[str, bytes] | None, gaps: int,
                               events: tuple[dict[str, Any], ...]) -> tuple[str, str]:
        identifier(source_id, "source_id")
        if type(captured_at) not in (int, float) or not math.isfinite(captured_at):
            raise ValueError("capture time must be finite")
        if type(sequence) is not int or sequence < 1 or type(gaps) is not int or gaps < 0:
            raise ValueError("sequence must be positive and gaps nonnegative")
        if len(metrics) > 32 or len(events) > self.options.batch_summaries:
            raise ValueError("too many metrics or events in one observation batch")
        for name, metric in metrics.items():
            self._metric_name(name)
            if type(metric.get("count")) is not int or metric["count"] < 0:
                raise ValueError("metric counts must be nonnegative integers")
            if set(metric) - {"count", "first_at", "last_at"}:
                raise ValueError("metric summary contains unsupported fields")
            for field in ("first_at", "last_at"):
                value = metric.get(field)
                if value is not None and (type(value) not in (int, float) or not math.isfinite(value)):
                    raise ValueError("metric timestamps must be finite")
        encoded_metrics = _json(dict(metrics))
        encoded_tails = _json({name: base64.b64encode(value[-self.options.tail_bytes:]).decode("ascii")
                               for name, value in (tails or {}).items() if name in ("stdout", "stderr")})
        if len(encoded_metrics.encode("utf-8")) + len(encoded_tails) + len(_json(events).encode("utf-8")) > self.options.batch_bytes:
            raise ValueError("observation batch exceeds its byte limit")
        if not self.writer:
            raise ObservationError("read-only observation journal cannot write")
        return encoded_metrics, encoded_tails

    def _write_batch_in_tx(self, connection: sqlite3.Connection, identity: ObservationIdentity, *,
                           source_id: str, sequence: int, metrics: Mapping[str, Any],
                           encoded_metrics: str, encoded_tails: str, captured_at: float,
                           gaps: int, events: tuple[dict[str, Any], ...],
                           source_scope: str | None, collector_incarnation: int | None,
                           now: float) -> bool:
        coverage_json, state = '[]', 'active'
        previous = connection.execute("SELECT * FROM obs_sources WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                                      (*_key(identity), source_id)).fetchone()
        if previous is not None:
            if previous["sequence"] >= sequence:
                return False
            if previous["identity_json"] != _json(identity.to_dict()):
                raise ObservationError("source identity was rebound with different provenance")
            if previous["source_scope"] != source_scope:
                raise ObservationError("source collector scope differs")
            old = json.loads(previous["metrics_json"])
            if any(name not in metrics or metrics[name]["count"] < metric["count"] for name, metric in old.items()):
                raise ObservationError("cumulative metric counters regressed")
        if source_scope is not None:
            collector = connection.execute("SELECT * FROM obs_collectors WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                                           (*_key(identity), source_id)).fetchone()
            if collector is None or (collector["source_scope"], collector["incarnation"]) != (source_scope, collector_incarnation):
                raise ObservationError("collector scope registration is unavailable or differs")
            coverage_json = collector["coverage_json"]
            if not set(metrics).issubset(json.loads(coverage_json)):
                raise ObservationError("metric is outside declared collector coverage")
            state = self._activate_collector(connection, identity, collector, now)
        if previous is not None and previous["tails_json"] == encoded_tails:
            connection.execute("UPDATE obs_sources SET sequence=?,metrics_json=?,captured_at=?,persisted_at=?,gaps=?,state=? "
                               "WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                               (sequence, encoded_metrics, captured_at, now, gaps, state, *_key(identity), source_id))
        else:
            connection.execute("INSERT INTO obs_sources VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                               "ON CONFLICT(execution_id,attempt,fence,source_id) DO UPDATE SET "
                               "sequence=excluded.sequence,metrics_json=excluded.metrics_json,tails_json=excluded.tails_json,"
                               "captured_at=excluded.captured_at,persisted_at=excluded.persisted_at,gaps=excluded.gaps,state=excluded.state",
                               (*_key(identity), source_id, sequence, _json(identity.to_dict()), encoded_metrics,
                                encoded_tails, captured_at, now, gaps, state, source_scope, collector_incarnation, coverage_json))
        for event in events:
            if event["kind"] == "native_activity" and source_scope != "handler":
                raise ObservationError("native activity requires a handler collector")
            self._event(connection, identity, source_id, event["kind"], event["captured_at"], event["details"], now)
        return True

    def _flush_collector_batch(self, identity: ObservationIdentity, *, source_id: str, sequence: int,
                               metrics: Mapping[str, Any], captured_at: float,
                               tails: Mapping[str, bytes] | None = None, gaps: int = 0,
                               events: tuple[dict[str, Any], ...] = (),
                               source_scope: str | None = None,
                               collector_incarnation: int | None = None,
                               bind_current: bool = False,
                               metric_coverage: tuple[str, ...] = (),
                               close_source: bool = False,
                               _process_updates: tuple[dict[str, Any], ...] = ()) -> dict[str, Any]:
        encoded_metrics, encoded_tails = self._validate_batch_inputs(
            identity, source_id=source_id, sequence=sequence, metrics=metrics,
            captured_at=captured_at, tails=tails, gaps=gaps, events=events)
        prepared_procs: list[dict[str, Any]] = []
        for proc in _process_updates:
            process_id = identifier(proc["process_id"], "process_id")
            state = proc["state"]
            if state not in ("alive", "exited", "unknown"):
                raise ValueError("invalid process observation state")
            unknown_reason = proc.get("unknown_reason")
            reg_encoded = None
            if proc.get("register"):
                role = identifier(proc["role"], "role")
                reg_encoded = _bounded_json(
                    {"role": role, "pid": proc.get("pid"), "birth_identity": proc.get("birth_identity"),
                     "namespace": proc.get("namespace"), "source": proc.get("source", "runtime")}, 4096)
            prepared_procs.append({
                "process_id": process_id,
                "register": bool(proc.get("register")),
                "reg_encoded": reg_encoded,
                "state": state,
                "observed_at": proc.get("observed_at"),
                "evidence": proc.get("evidence"),
                "obs_encoded": _bounded_json(dict(proc.get("evidence") or {}), 4096),
                "unknown_reason": unknown_reason,
                "effective_unknown_reason": (unknown_reason or "observer_did_not_establish_state") if state == "unknown" else None,
            })
        need_register = source_scope is not None and collector_incarnation is None
        coverage_json = None
        if need_register:
            identifier(source_scope, "source_scope")
            if not metric_coverage or len(metric_coverage) > 32:
                raise ValueError("collector coverage must contain 1 to 32 metric names")
            for name in metric_coverage:
                self._metric_name(name)
            coverage_json = _json(sorted(set(metric_coverage)))
        deadline = time.monotonic() + self.options.write_timeout
        with self._batch_connection(deadline) as connection:
            if self._committed_batch_replay(identity, source_id, sequence, deadline, connection):
                if time.monotonic() >= deadline:
                    expired = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
                    expired.rollback_confirmed = True
                    raise expired
                incarnation = collector_incarnation
                if need_register:
                    row = connection.execute(
                        "SELECT incarnation FROM obs_collectors WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                        (*_key(identity), source_id)).fetchone()
                    if row is not None:
                        incarnation = row["incarnation"]
                closed = False
                if close_source:
                    src = connection.execute(
                        "SELECT state FROM obs_sources WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                        (*_key(identity), source_id)).fetchone()
                    closed = src is not None and src["state"] == "closed"
                return {"applied": False, "incarnation": incarnation, "source_closed": closed}
            with self._transaction(_deadline=deadline, _connection=connection,
                                   operation="write_batch") as (connection, now):
                if bind_current:
                    self._bind_current_in_tx(connection, identity, now)
                if need_register:
                    collector_incarnation = self._register_collector_in_tx(
                        connection, identity, source_id, source_scope=source_scope,
                        coverage=coverage_json, now=now)
                applied = self._write_batch_in_tx(
                    connection, identity, source_id=source_id, sequence=sequence, metrics=metrics,
                    encoded_metrics=encoded_metrics, encoded_tails=encoded_tails,
                    captured_at=captured_at, gaps=gaps, events=events,
                    source_scope=source_scope, collector_incarnation=collector_incarnation, now=now)
                for proc in prepared_procs:
                    if proc["register"]:
                        self._register_process_in_tx(
                            connection, identity, proc["process_id"], proc["reg_encoded"], now)
                    self._observe_process_in_tx(
                        connection, identity, proc["process_id"], proc["state"],
                        observed_at=proc["observed_at"], evidence=proc["evidence"],
                        encoded=proc["obs_encoded"], unknown_reason=proc["unknown_reason"],
                        effective_unknown_reason=proc["effective_unknown_reason"], now=now)
                closed = False
                if close_source:
                    connection.execute(
                        "UPDATE obs_sources SET state='closed',persisted_at=? "
                        "WHERE execution_id=? AND attempt=? AND fence=? AND source_id=? AND state!='retired'",
                        (now, *_key(identity), source_id))
                    closed = True
                return {"applied": applied, "incarnation": collector_incarnation, "source_closed": closed}

    def write_batch(self, identity: ObservationIdentity, *, source_id: str, sequence: int,
                    metrics: Mapping[str, Any], captured_at: float,
                    tails: Mapping[str, bytes] | None = None, gaps: int = 0,
                    events: tuple[dict[str, Any], ...] = (), source_scope: str | None = None,
                    collector_incarnation: int | None = None) -> bool:
        """Replace one source's cumulative summary once per increasing sequence.

        Late attempts are stored under their own key. They never change the
        separate current binding. Sequence replay cannot double-count deltas.
        """
        encoded_metrics, encoded_tails = self._validate_batch_inputs(
            identity, source_id=source_id, sequence=sequence, metrics=metrics,
            captured_at=captured_at, tails=tails, gaps=gaps, events=events)
        deadline = time.monotonic() + self.options.write_timeout
        with self._batch_connection(deadline) as connection:
            if self._committed_batch_replay(identity, source_id, sequence, deadline, connection):
                if time.monotonic() >= deadline:
                    expired = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
                    expired.rollback_confirmed = True  # The read snapshot ended without a write.
                    raise expired
                return False
            with self._transaction(_deadline=deadline, _connection=connection,
                                   operation="write_batch") as (connection, now):
                return self._write_batch_in_tx(
                    connection, identity, source_id=source_id, sequence=sequence, metrics=metrics,
                    encoded_metrics=encoded_metrics, encoded_tails=encoded_tails,
                    captured_at=captured_at, gaps=gaps, events=events,
                    source_scope=source_scope, collector_incarnation=collector_incarnation, now=now)

    @contextmanager
    def _batch_connection(self, deadline: float) -> Iterator[sqlite3.Connection]:
        """Own one connection across factual replay and atomic publication."""
        if time.monotonic() >= deadline:
            expired = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
            expired.rollback_confirmed = True
            expired.observation_transaction = ObservationTransactionResult(
                operation="write_batch", phase="admission", sqlite_errorcode=None,
                sqlite_errorname=None, budget_source="write_timeout", transaction_entered=False,
                rollback_confirmed=True, outcome="not_applied", replay_safe=None)
            raise expired

        def _batch_gate_expired():
            err = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
            err.rollback_confirmed = True
            err.observation_transaction = ObservationTransactionResult(
                operation="write_batch", phase="admission", sqlite_errorcode=None,
                sqlite_errorname=None, budget_source="write_timeout", transaction_entered=False,
                rollback_confirmed=True, outcome="not_applied", replay_safe=None)
            return err

        pooled_holder = getattr(self, "_writer_pool_holder", None)
        want_pool = (
            pooled_holder is not None
            and getattr(self, "_read_pool_enabled", False)
            and sqlite3.connect is _STDLIB_CONNECT
        )
        gate_ctx = inprocess_write_gate(self.path, deadline=deadline, expired_factory=_batch_gate_expired)
        with gate_ctx:
            owns_connection = True
            connection = None
            w_stamp = None
            if want_pool:
                try:
                    st = os.stat(self.path)
                    w_stamp = (st.st_dev, st.st_ino)
                except OSError:
                    want_pool = False
            if want_pool and pooled_holder is not None:
                sync_val = 2 if self.durability == "full" else 1
                w_conn = pooled_holder[0]
                if w_conn is not None and (pooled_holder[1] != w_stamp or w_conn.in_transaction):
                    pooled_holder[0] = None
                    pooled_holder[1] = None
                    pooled_holder[2] = None
                    try:
                        w_conn.close()
                    except Exception:
                        pass
                    w_conn = None
                if w_conn is None:
                    try:
                        w_conn = sqlite3.connect(
                            self.path.as_uri() + "?mode=rw",
                            uri=True,
                            timeout=0,
                            check_same_thread=False,
                        )
                    except BaseException as error:
                        error.observation_transaction = ObservationTransactionResult(
                            operation="write_batch", phase="connection",
                            sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                            sqlite_errorname=getattr(error, "sqlite_errorname", None),
                            budget_source="write_timeout", transaction_entered=False,
                            rollback_confirmed=True, outcome="not_applied", replay_safe=None)
                        raise
                    try:
                        w_conn.row_factory = sqlite3.Row
                        w_conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                        retry_sqlite_admission(lambda: w_conn.execute("PRAGMA trusted_schema=OFF"),
                            deadline=deadline,
                            expired=_ObservationWriteBudgetExceeded("observation write admission budget elapsed"))
                        retry_sqlite_admission(lambda: w_conn.execute(f"PRAGMA synchronous={sync_val}"),
                            deadline=deadline,
                            expired=_ObservationWriteBudgetExceeded("observation write admission budget elapsed"))
                    except BaseException as error:
                        if not hasattr(error, "observation_transaction"):
                            error.observation_transaction = ObservationTransactionResult(
                                operation="write_batch", phase="admission",
                                sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                                sqlite_errorname=getattr(error, "sqlite_errorname", None),
                                budget_source="write_timeout", transaction_entered=False,
                                rollback_confirmed=True, outcome="not_applied", replay_safe=None)
                        try:
                            w_conn.close()
                        except Exception:
                            pass
                        raise
                    pooled_holder[0] = w_conn
                    pooled_holder[1] = w_stamp
                    pooled_holder[2] = sync_val
                else:
                    w_conn.row_factory = sqlite3.Row
                    w_conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                    if pooled_holder[2] != sync_val:
                        try:
                            retry_sqlite_admission(lambda: w_conn.execute(f"PRAGMA synchronous={sync_val}"),
                                deadline=deadline,
                                expired=_ObservationWriteBudgetExceeded("observation write admission budget elapsed"))
                        except BaseException as error:
                            if not hasattr(error, "observation_transaction"):
                                error.observation_transaction = ObservationTransactionResult(
                                    operation="write_batch", phase="admission",
                                    sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                                    sqlite_errorname=getattr(error, "sqlite_errorname", None),
                                    budget_source="write_timeout", transaction_entered=False,
                                    rollback_confirmed=True, outcome="not_applied", replay_safe=None)
                            raise
                        pooled_holder[2] = sync_val
                connection = w_conn
                owns_connection = False
            else:
                try:
                    connection = sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True, timeout=0)
                except BaseException as error:
                    error.observation_transaction = ObservationTransactionResult(
                        operation="write_batch", phase="connection",
                        sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                        sqlite_errorname=getattr(error, "sqlite_errorname", None),
                        budget_source="write_timeout", transaction_entered=False,
                        rollback_confirmed=True, outcome="not_applied", replay_safe=None)
                    raise
            initial_changes = 0
            completed = False
            failure = None
            yielded = False
            try:
                if owns_connection:
                    connection.row_factory = sqlite3.Row
                    connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                    retry_sqlite_admission(lambda: connection.execute("PRAGMA trusted_schema=OFF"),
                        deadline=deadline,
                        expired=_ObservationWriteBudgetExceeded("observation write admission budget elapsed"))
                initial_changes = 0 if owns_connection else connection.total_changes
                yielded = True
                yield connection
                completed = True
            except _ObservationWriteBudgetExceeded as error:
                failure = error
                if hasattr(error, "observation_transaction"):
                    raise
                try:
                    transaction_was_open = connection.in_transaction
                    connection.rollback()
                    error.rollback_confirmed = (getattr(error, "rollback_confirmed", False)
                        or not connection.in_transaction
                        and (transaction_was_open or connection.total_changes == initial_changes))
                except BaseException as rollback_error:
                    error.rollback_confirmed = False
                    _record_cleanup_error(error, rollback_error)
                    error.observation_transaction = ObservationTransactionResult(
                        operation="observation_write_batch", phase="admission",
                        sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                        sqlite_errorname=getattr(error, "sqlite_errorname", None),
                        budget_source="write_timeout", transaction_entered=False,
                        rollback_confirmed=False, outcome="unknown", replay_safe=None,
                        rollback_error=rollback_error)
                if (not error.rollback_confirmed and not owns_connection and pooled_holder is not None
                        and connection is pooled_holder[0]):
                    pooled_holder[0] = None
                    pooled_holder[1] = None
                    pooled_holder[2] = None
                    owns_connection = True
                if not hasattr(error, "observation_transaction"):
                    error.observation_transaction = ObservationTransactionResult(
                        operation="write_batch", phase="replay_read" if yielded else "admission",
                        sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                        sqlite_errorname=getattr(error, "sqlite_errorname", None),
                        budget_source="write_timeout", transaction_entered=False,
                        rollback_confirmed=error.rollback_confirmed,
                        outcome="not_applied" if error.rollback_confirmed else "unknown", replay_safe=None)
                raise
            except BaseException as error:
                failure = error
                if not yielded and not hasattr(error, "observation_transaction"):
                    error.observation_transaction = ObservationTransactionResult(
                        operation="write_batch", phase="admission",
                        sqlite_errorcode=getattr(error, "sqlite_errorcode", None),
                        sqlite_errorname=getattr(error, "sqlite_errorname", None),
                        budget_source="write_timeout", transaction_entered=False,
                        rollback_confirmed=True, outcome="not_applied", replay_safe=None)
                if (connection.in_transaction and not owns_connection and pooled_holder is not None
                        and connection is pooled_holder[0]):
                    try:
                        connection.rollback()
                    except BaseException:
                        pooled_holder[0] = None
                        pooled_holder[1] = None
                        pooled_holder[2] = None
                        owns_connection = True
                raise
            finally:
                no_changes = None
                if completed:
                    try:
                        no_changes = connection.total_changes == initial_changes
                    except BaseException as accounting_error:
                        failure = accounting_error
                        if not owns_connection and pooled_holder is not None and connection is pooled_holder[0]:
                            pooled_holder[0] = None
                            pooled_holder[1] = None
                            pooled_holder[2] = None
                            owns_connection = True
                if not owns_connection:
                    try:
                        connection.set_progress_handler(None, 0)
                    except Exception:
                        pass
                    if (not getattr(self, "_read_pool_enabled", False) and pooled_holder is not None
                            and connection is pooled_holder[0]):
                        pooled_holder[0] = None
                        pooled_holder[1] = None
                        pooled_holder[2] = None
                        owns_connection = True
                if owns_connection:
                    try:
                        connection.close()
                    except BaseException as close_error:
                        if failure is None:
                            failure = close_error
                        else:
                            _record_cleanup_error(failure, close_error)
                if completed and failure is not None:
                    failure.observation_transaction = ObservationTransactionResult(
                        operation="observation_write_batch", phase="close",
                        sqlite_errorcode=getattr(failure, "sqlite_errorcode", None),
                        sqlite_errorname=getattr(failure, "sqlite_errorname", None),
                        budget_source="write_timeout", transaction_entered=no_changes is False,
                        rollback_confirmed=False, outcome="applied" if no_changes is False else "unknown",
                        replay_safe=None)
                    raise failure
                if completed and no_changes and time.monotonic() >= deadline:
                    expired = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
                    expired.rollback_confirmed = True
                    expired.observation_transaction = ObservationTransactionResult(
                        operation="write_batch", phase="close", sqlite_errorcode=None,
                        sqlite_errorname=None, budget_source="write_timeout", transaction_entered=False,
                        rollback_confirmed=True, outcome="not_applied", replay_safe=None)
                    raise expired

    def _committed_batch_replay(self, identity: ObservationIdentity, source_id: str,
                                sequence: int, deadline: float, connection: sqlite3.Connection) -> bool:
        """Prove an already committed no-op without acquiring a writer.

        The read snapshot cannot see an unfinished publication. A miss ends
        that snapshot and rechecks atomically using the same connection,
        spending only what remains of the same operation's allowance.
        """
        if time.monotonic() >= deadline:
            expired = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
            expired.rollback_confirmed = True  # No connection or write was admitted.
            raise expired

        def admitted(operation):
            if time.monotonic() >= deadline:
                raise _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
            return operation()

        initial_changes = connection.total_changes
        failure = None
        try:
            admitted(lambda: connection.execute("BEGIN"))
            admitted(lambda: self._validate_binding(connection))
            with closing(admitted(lambda: connection.execute(
                    "SELECT sequence FROM obs_sources WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                    (*_key(identity), source_id)))) as cursor:
                previous = cursor.fetchone()
            if time.monotonic() >= deadline:
                raise _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
            replay = previous is not None and previous["sequence"] >= sequence
            if replay:
                admitted(lambda: self._validate_existing_writer(connection, deadline=deadline))
            return replay
        except _ObservationWriteBudgetExceeded as error:
            failure = error
            raise
        except sqlite3.OperationalError as error:
            if is_sqlite_contention(error):
                return False
            code = getattr(error, "sqlite_errorcode", None)
            interrupted = (type(code) is int and code & 255 == 9
                           or code is None and str(error).lower() == "interrupted")
            # This connection's only interrupt source is the deadline progress
            # handler. Preserve its raw SQLite error as the cause without
            # relying on a second clock read after SQLite returns.
            if interrupted:
                expired = _ObservationWriteBudgetExceeded("observation write admission budget elapsed")
                expired.sqlite_errorcode = getattr(error, "sqlite_errorcode", None)
                expired.sqlite_errorname = getattr(error, "sqlite_errorname", None)
                failure = expired
                raise expired from error
            failure = error
            raise
        except BaseException as error:
            failure = error
            raise
        finally:
            try:
                # An expired progress handler would also interrupt ROLLBACK,
                # leaving the read transaction's outcome unnecessarily unknown.
                connection.set_progress_handler(None, 0)
                connection.rollback()
                if isinstance(failure, _ObservationWriteBudgetExceeded):
                    failure.rollback_confirmed = not connection.in_transaction and connection.total_changes == initial_changes
                if failure is not None and not hasattr(failure, "observation_transaction"):
                    failure.observation_transaction = ObservationTransactionResult(
                        operation="write_batch", phase="replay_read",
                        sqlite_errorcode=getattr(failure, "sqlite_errorcode", None),
                        sqlite_errorname=getattr(failure, "sqlite_errorname", None),
                        budget_source="write_timeout", transaction_entered=False,
                        rollback_confirmed=True, outcome="not_applied", replay_safe=None)
            except BaseException as rollback_error:
                if failure is None:
                    rollback_error.observation_transaction = ObservationTransactionResult(
                        operation="observation_write_batch", phase="replay_read_rollback",
                        sqlite_errorcode=getattr(rollback_error, "sqlite_errorcode", None),
                        sqlite_errorname=getattr(rollback_error, "sqlite_errorname", None),
                        budget_source="write_timeout", transaction_entered=False,
                        rollback_confirmed=False, outcome="unknown", replay_safe=None,
                        rollback_error=rollback_error)
                    raise
                if isinstance(failure, _ObservationWriteBudgetExceeded):
                    failure.rollback_confirmed = False
                _record_cleanup_error(failure, rollback_error)
                failure.observation_transaction = ObservationTransactionResult(
                    operation="observation_write_batch", phase="replay_read",
                    sqlite_errorcode=getattr(failure, "sqlite_errorcode", None),
                    sqlite_errorname=getattr(failure, "sqlite_errorname", None),
                    budget_source="write_timeout", transaction_entered=False,
                    rollback_confirmed=False, outcome="unknown", replay_safe=None,
                    rollback_error=rollback_error)

    @staticmethod
    def _metric_name(name: str) -> None:
        if type(name) is not str or not name.strip() or len(name) > 128 or len(name.encode("utf-8")) > 128:
            raise ValueError("metric names must be nonempty strings of at most 128 bytes")

    def register_collector(self, identity: ObservationIdentity, source_id: str, *,
                           source_scope: str, metric_coverage: tuple[str, ...]) -> int:
        """Allocate a durable scope incarnation; only explicit scopes replace."""
        identifier(source_id, "source_id")
        identifier(source_scope, "source_scope")
        if not metric_coverage or len(metric_coverage) > 32:
            raise ValueError("collector coverage must contain 1 to 32 metric names")
        for name in metric_coverage:
            self._metric_name(name)
        coverage = _json(sorted(set(metric_coverage)))
        with self._transaction(operation="register_collector") as (connection, now):
            return self._register_collector_in_tx(
                connection, identity, source_id, source_scope=source_scope, coverage=coverage, now=now)

    @staticmethod
    def _register_collector_in_tx(connection: sqlite3.Connection, identity: ObservationIdentity,
                                  source_id: str, *, source_scope: str, coverage: str, now: float) -> int:
        source = connection.execute("SELECT source_scope FROM obs_sources WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                                    (*_key(identity), source_id)).fetchone()
        if source is not None and source[0] != source_scope:
            raise ObservationError("existing source has a different collector scope")
        old = connection.execute("SELECT * FROM obs_collectors WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                                 (*_key(identity), source_id)).fetchone()
        if old is not None:
            if old["source_scope"] != source_scope or old["coverage_json"] != coverage:
                raise ObservationError("collector incarnation was registered with different coverage")
            return old["incarnation"]
        row = connection.execute("SELECT generation FROM obs_collector_scopes WHERE execution_id=? AND attempt=? AND fence=? AND source_scope=?",
                                 (*_key(identity), source_scope)).fetchone()
        generation = 1 if row is None else row[0] + 1
        connection.execute("INSERT INTO obs_collector_scopes(execution_id,attempt,fence,source_scope,generation,current_source_id) VALUES(?,?,?,?,?,NULL) "
                           "ON CONFLICT(execution_id,attempt,fence,source_scope) DO UPDATE SET generation=excluded.generation",
                           (*_key(identity), source_scope, generation))
        connection.execute("INSERT INTO obs_collectors VALUES(?,?,?,?,?,?,?,'pending',?)",
                           (*_key(identity), source_id, source_scope, generation, coverage, now))
        return generation

    def _activate_collector(self, connection, identity, collector, now):
        if collector["state"] == "retired":
            return "retired"
        scope_key = (*_key(identity), collector["source_scope"])
        scope = connection.execute("SELECT current_source_id,history_metrics_json FROM obs_collector_scopes WHERE execution_id=? AND attempt=? AND fence=? AND source_scope=?", scope_key).fetchone()
        current = None if scope[0] is None else connection.execute("SELECT incarnation FROM obs_collectors WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?", (*_key(identity), scope[0])).fetchone()
        if current is not None and current[0] > collector["incarnation"]:
            connection.execute("UPDATE obs_collectors SET state='retired' WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                               (*_key(identity), collector["source_id"]))
            return "retired"
        old = connection.execute("SELECT source_id,metrics_json,incarnation FROM obs_sources WHERE execution_id=? AND attempt=? AND fence=? AND source_scope=? AND state!='retired' AND source_id!=?",
                                 (*scope_key, collector["source_id"])).fetchall()
        coverage = set(json.loads(collector["coverage_json"]))
        if any(row["incarnation"] > collector["incarnation"] for row in old):
            return "active"  # An older incarnation cannot retire a newer collector.
        if any(not set(json.loads(row["metrics_json"])).issubset(coverage) for row in old):
            return "active"  # Older unknown collector remains visible.
        history = {name: value for name, value in json.loads(scope["history_metrics_json"]).items() if name in coverage}
        for row in old:
            for name, metric in json.loads(row["metrics_json"]).items():
                self._merge_metric(history, name, metric)
            connection.execute("UPDATE obs_sources SET state='retired' WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?", (*_key(identity), row["source_id"]))
            connection.execute("UPDATE obs_collectors SET state='retired' WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?", (*_key(identity), row["source_id"]))
            self._event(connection, identity, collector["source_id"], "collector_replaced", now,
                        {"source_scope": collector["source_scope"], "retired_source_id": row["source_id"],
                         "source_id": collector["source_id"], "incarnation": collector["incarnation"],
                         "reason": "collection_continuity_gap"}, now)
        connection.execute("UPDATE obs_collector_scopes SET current_source_id=?,history_metrics_json=? WHERE execution_id=? AND attempt=? AND fence=? AND source_scope=?",
                           (collector["source_id"], _json(history), *scope_key))
        connection.execute("UPDATE obs_collectors SET state='active' WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                           (*_key(identity), collector["source_id"]))
        return "active"

    @staticmethod
    def _merge_metric(metrics, name, metric):
        total = metrics.setdefault(name, {"count": 0, "first_at": None, "last_at": None})
        total["count"] += metric["count"]
        for field, operation in (("first_at", min), ("last_at", max)):
            value = metric.get(field)
            if value is not None:
                total[field] = value if total[field] is None else operation(total[field], value)

    def close_source(self, identity: ObservationIdentity, source_id: str) -> None:
        with self._transaction(operation="close_source") as (connection, now):
            connection.execute("UPDATE obs_sources SET state='closed',persisted_at=? WHERE execution_id=? AND attempt=? AND fence=? AND source_id=? AND state!='retired'",
                               (now, *_key(identity), source_id))

    def register_process(self, identity: ObservationIdentity, process_id: str, *, role: str,
                         pid: int | None = None, birth_identity: Any = None,
                         namespace: str | None = None, source: str = "runtime") -> None:
        identifier(process_id, "process_id")
        identifier(role, "role")
        details = {"role": role, "pid": pid, "birth_identity": birth_identity,
                   "namespace": namespace, "source": source}
        encoded = _bounded_json(details, 4096)
        with self._transaction(operation="register_process") as (connection, now):
            self._register_process_in_tx(connection, identity, process_id, encoded, now)

    @staticmethod
    def _register_process_in_tx(connection: sqlite3.Connection, identity: ObservationIdentity,
                                process_id: str, encoded: str, now: float) -> None:
        old = connection.execute("SELECT registration FROM obs_processes WHERE execution_id=? AND attempt=? AND fence=? AND process_id=?",
                                 (*_key(identity), process_id)).fetchone()
        if old is not None and old[0] != encoded:
            raise ObservationError("process registration identity differs")
        if old is None and connection.execute("SELECT COUNT(*) FROM obs_processes WHERE execution_id=? AND attempt=? AND fence=?",
                                              _key(identity)).fetchone()[0] >= 32:
            raise ObservationError("execution process observation capacity exhausted")
        connection.execute("INSERT OR IGNORE INTO obs_processes VALUES(?,?,?,?,?,'unknown',NULL,?,'{}','not_observed')",
                           (*_key(identity), process_id, encoded, now))

    def observe_process(self, identity: ObservationIdentity, process_id: str, state: str, *,
                        observed_at: float | None = None, evidence: Mapping[str, Any] | None = None,
                        unknown_reason: str | None = None) -> None:
        if state not in ("alive", "exited", "unknown"):
            raise ValueError("invalid process observation state")
        encoded = _bounded_json(dict(evidence or {}), 4096)
        effective_unknown_reason = (unknown_reason or "observer_did_not_establish_state") if state == "unknown" else None
        with self._transaction(operation="observe_process") as (connection, now):
            self._observe_process_in_tx(
                connection, identity, process_id, state, observed_at=observed_at,
                evidence=evidence, encoded=encoded, unknown_reason=unknown_reason,
                effective_unknown_reason=effective_unknown_reason, now=now)

    def register_and_observe_process(self, identity: ObservationIdentity, process_id: str, *,
                                     role: str, pid: int | None = None, birth_identity: Any = None,
                                     namespace: str | None = None, source: str = "runtime",
                                     state: str, observed_at: float | None = None,
                                     evidence: Mapping[str, Any] | None = None,
                                     unknown_reason: str | None = None) -> None:
        identifier(process_id, "process_id")
        identifier(role, "role")
        if state not in ("alive", "exited", "unknown"):
            raise ValueError("invalid process observation state")
        reg_encoded = _bounded_json(
            {"role": role, "pid": pid, "birth_identity": birth_identity,
             "namespace": namespace, "source": source}, 4096)
        obs_encoded = _bounded_json(dict(evidence or {}), 4096)
        effective_unknown_reason = (unknown_reason or "observer_did_not_establish_state") if state == "unknown" else None
        with self._transaction(operation="observe_process") as (connection, now):
            self._register_process_in_tx(connection, identity, process_id, reg_encoded, now)
            self._observe_process_in_tx(
                connection, identity, process_id, state, observed_at=observed_at,
                evidence=evidence, encoded=obs_encoded, unknown_reason=unknown_reason,
                effective_unknown_reason=effective_unknown_reason, now=now)

    def _observe_process_in_tx(self, connection: sqlite3.Connection, identity: ObservationIdentity,
                               process_id: str, state: str, *, observed_at: float | None,
                               evidence: Mapping[str, Any] | None, encoded: str,
                               unknown_reason: str | None, effective_unknown_reason: str | None,
                               now: float) -> None:
        observed = now if observed_at is None else observed_at
        prior = connection.execute(
            "SELECT state, observed_at, evidence, unknown_reason FROM obs_processes "
            "WHERE execution_id=? AND attempt=? AND fence=? AND process_id=?",
            (*_key(identity), process_id),
        ).fetchone()
        if prior is None:
            raise ObservationError("process must be registered before observing")
        changed = connection.execute("UPDATE obs_processes SET state=?,observed_at=?,persisted_at=?,evidence=?,unknown_reason=? "
                                     "WHERE execution_id=? AND attempt=? AND fence=? AND process_id=? "
                                     "AND (observed_at IS NULL OR observed_at<=?)",
                                     (state, observed, now, encoded,
                                      effective_unknown_reason,
                                      *_key(identity), process_id, observed))
        if changed.rowcount and (
            prior["observed_at"] is None
            or prior["state"] != state
            or prior["unknown_reason"] != effective_unknown_reason
            or prior["evidence"] != encoded
        ):
            self._event(connection, identity, "process:" + process_id, "process", observed,
                        {"process_id": process_id, "state": state, "evidence": dict(evidence or {}),
                         "unknown_reason": unknown_reason if state == "unknown" else None}, now)

    def record_wait(self, identity: ObservationIdentity, wait_id: str, *, details: Mapping[str, Any],
                    started_at: float | None = None) -> None:
        identifier(wait_id, "wait_id")
        legacy_details = dict(details)
        legacy_details.pop("_collector_source_id", None)
        encoded = _bounded_json(legacy_details, 4096)
        with self._transaction(operation="record_wait") as (connection, now):
            connection.execute("INSERT OR IGNORE INTO obs_waits VALUES(?,?,?,?,'waiting',?,NULL,?,?)",
                               (*_key(identity), wait_id, now if started_at is None else started_at, encoded, now))

    def end_wait(self, identity: ObservationIdentity, wait_id: str, *, state: str = "ended",
                 ended_at: float | None = None) -> None:
        with self._transaction(operation="end_wait") as (connection, now):
            connection.execute("UPDATE obs_waits SET state=?,ended_at=?,persisted_at=? WHERE execution_id=? AND attempt=? AND fence=? AND wait_id=?",
                               (state, now if ended_at is None else ended_at, now, *_key(identity), wait_id))

    def inspect(self, execution_id: str, *, attempt: int | None = None, fence: int | None = None,
                timeout: float | None = None) -> dict[str, Any]:
        identifier(execution_id, "execution_id")
        duration = self.options.query_timeout if timeout is None else timeout
        budget = InspectionBudget(duration, None)
        report: dict[str, Any] = {"execution_id": execution_id, "observed_at": float(self.clock()),
                                 "view": "persisted", "current": False, "identity": None,
                                 "captured_at": None, "persisted_at": None, "metrics": {}, "tails": {},
                                 "phases": [], "processes": [], "waits": [], "sources": [],
                                 "complete": True, "truncated": False, "collection_gaps": 0, "unknown_reason": None}
        try:
            with self._read_connection(duration, budget) as (connection, _):
                self._inspect(connection, report, execution_id, attempt, fence, budget)
        except _ReadLimitExceeded:
            report.update(complete=False, truncated=True, unknown_reason="query_read_byte_limit")
        except InspectionBudgetExceeded:
            report.update(complete=False, truncated=True, timed_out=True, unknown_reason="query_timeout")
        except sqlite3.Error as error:
            if not budget.interrupted(error):
                raise
            report.update(complete=False, truncated=True, timed_out=True, unknown_reason="query_timeout")
        except (ValueError, TypeError):
            report.update(complete=False, truncated=True, unknown_reason="observation_data_invalid")
        return self._bound_report(report, budget)

    def _inspect(self, connection, report, execution_id, attempt, fence, budget):
        read_remaining = self.options.query_bytes
        def consume(row):
            nonlocal read_remaining
            budget.check()
            for value in row:
                if isinstance(value, str):
                    read_remaining -= len(value.encode("utf-8"))
            if read_remaining < 0:
                raise _ReadLimitExceeded()
            budget.check()
        current = connection.execute("SELECT * FROM obs_current WHERE execution_id=?", (execution_id,)).fetchone()
        if current is not None:
            consume(current)
        if attempt is None:
            if current is None:
                report.update(complete=False, unknown_reason="execution_not_observed")
                return
            attempt, fence = current["attempt"], current["fence"]
        elif fence is None:
            row = connection.execute("SELECT fence FROM obs_sources WHERE execution_id=? AND attempt=? ORDER BY fence DESC LIMIT 1",
                                     (execution_id, attempt)).fetchone()
            if row is None:
                report.update(complete=False, unknown_reason="attempt_not_observed")
                return
            fence = row[0]
        key = (execution_id, attempt, fence)
        report["current"] = current is not None and key == (execution_id, current["attempt"], current["fence"])
        if report["current"]:
            report["identity"] = json.loads(current["identity_json"])
        sources = connection.execute("SELECT source_id,sequence,identity_json,metrics_json,captured_at,persisted_at,gaps,state,"
                                     "source_scope,incarnation,coverage_json FROM obs_sources "
                                     "WHERE execution_id=? AND attempt=? AND fence=? AND state!='retired' ORDER BY source_id LIMIT ?",
                                     (*key, self.options.batch_summaries + 1))
        newest = None
        merged_scopes = set()
        for index, row in enumerate(sources):
            if index >= self.options.batch_summaries:
                report.update(complete=False, truncated=True)
                break
            consume(row)
            report["identity"] = report["identity"] or json.loads(row["identity_json"])
            report["captured_at"] = max(report["captured_at"] or row["captured_at"], row["captured_at"])
            report["persisted_at"] = max(report["persisted_at"] or row["persisted_at"], row["persisted_at"])
            report["collection_gaps"] += row["gaps"]
            report["sources"].append({"source_id": row["source_id"], "sequence": row["sequence"],
                                      "state": row["state"], "captured_at": row["captured_at"],
                                      "persisted_at": row["persisted_at"], "gaps": row["gaps"],
                                      "source_scope": row["source_scope"], "incarnation": row["incarnation"],
                                      "metric_coverage": json.loads(row["coverage_json"])})
            source_age = report["observed_at"] - row["captured_at"]
            if row["state"] == "active" and (source_age < 0 or source_age > self.options.process_freshness):
                report["sources"][-1]["continuity"] = "unknown"
                report["complete"] = False
                report["unknown_reason"] = "collector_not_recently_observed"
            else:
                report["sources"][-1]["continuity"] = "observed"
            if row["gaps"]:
                report["complete"] = False
            for name, metric in json.loads(row["metrics_json"]).items():
                budget.check()
                self._metric_name(name)
                self._merge_metric(report["metrics"], name, metric)
            if row["source_scope"] is not None and row["source_scope"] not in merged_scopes:
                history_row = connection.execute("SELECT current_source_id,history_metrics_json FROM obs_collector_scopes "
                    "WHERE execution_id=? AND attempt=? AND fence=? AND source_scope=?", (*key, row["source_scope"])).fetchone()
                if history_row["current_source_id"] == row["source_id"]:
                    consume(history_row)
                    # Historical offsets preserve first/last facts and
                    # cumulative totals only for currently installed metrics.
                    known = json.loads(row["metrics_json"])
                    for name, metric in json.loads(history_row["history_metrics_json"]).items():
                        budget.check()
                        if name in known:
                            self._merge_metric(report["metrics"], name, metric)
                    merged_scopes.add(row["source_scope"])
            if newest is None or row["captured_at"] > newest["captured_at"]:
                newest = row
        if newest is not None:
            tail = connection.execute("SELECT CASE WHEN length(tails_json)<=? THEN tails_json ELSE NULL END "
                                      "FROM obs_sources WHERE execution_id=? AND attempt=? AND fence=? AND source_id=?",
                                      (read_remaining, *key, newest["source_id"])).fetchone()
            if tail[0] is None:
                report.update(complete=False, truncated=True)
            else:
                consume(tail)
                report["tails"] = {name: base64.b64decode(value).decode("utf-8", errors="replace")
                                   for name, value in json.loads(tail[0]).items()}
        for table, destination in (("obs_phases", "phases"), ("obs_processes", "processes"), ("obs_waits", "waits")):
            budget.check()
            rows = connection.execute(f"SELECT * FROM {table} WHERE execution_id=? AND attempt=? AND fence=? LIMIT ?",
                                      (*key, self.options.page_events + 1))
            for index, row in enumerate(rows):
                if index >= self.options.page_events:
                    report.update(complete=False, truncated=True)
                    break
                consume(row)
                value = dict(row)
                for name in ("details", "registration", "evidence"):
                    if name in value:
                        value[name] = json.loads(value[name])
                if table == "obs_processes":
                    value["last_observed_state"] = value["state"]
                    if value["state"] == "alive" and (value["observed_at"] is None or
                            report["observed_at"] < value["observed_at"] or
                            report["observed_at"] - value["observed_at"] > self.options.process_freshness):
                        value["state"], value["unknown_reason"] = "unknown", "observation_stale"
                report[destination].append(value)
        # Authoritative scheduling waits are readable even if their
        # optional diagnostic mirror has not reached obs_waits yet.
        if connection.execute("SELECT 1 FROM sqlite_master WHERE name='sdk_child_waits'").fetchone():
            rows = connection.execute("SELECT wait_id,target_execution_id,reason,started_at,deadline_at,state,updated_at,error_json "
                                      "FROM sdk_child_waits WHERE source_id=? AND parent_execution_id=? AND parent_attempt=? AND parent_fence=? LIMIT ?",
                                      (self.source_id, *key, self.options.page_events + 1)).fetchall()
            report["child_waits"] = []
            for row in rows[:self.options.page_events]:
                consume(row)
                report["child_waits"].append(dict(row))
            if len(rows) > self.options.page_events:
                report["complete"] = False
                report["truncated"] = True
            rows = connection.execute("SELECT request_id,child_execution_id,depth,action,state,wait_id,created_at,updated_at,error_json "
                                      "FROM sdk_child_requests WHERE source_id=? AND parent_execution_id=? AND parent_attempt=? AND parent_fence=? LIMIT ?",
                                      (self.source_id, *key, self.options.page_events + 1)).fetchall()
            report["child_requests"] = []
            for row in rows[:self.options.page_events]:
                consume(row)
                report["child_requests"].append(dict(row))
            if len(rows) > self.options.page_events:
                report["complete"] = False
                report["truncated"] = True
        report["retired_sources"] = []
        for row in connection.execute("SELECT source_id,source_scope,incarnation,captured_at,persisted_at,state "
                                      "FROM obs_sources WHERE execution_id=? AND attempt=? AND fence=? AND state='retired' LIMIT ?",
                                      (*key, self.options.page_events)):
            consume(row)
            report["retired_sources"].append(dict(row))
        if not report["sources"]:
            report.update(complete=False, unknown_reason="activity_not_collected")
        report["output"] = {}
        for stream in ("stdout", "stderr"):
            metric = report["metrics"].get(stream + "_bytes")
            report["output"][stream] = {"known": metric is not None,
                                         "first_missing": None if metric is None else metric["first_at"] is None}

    @classmethod
    def _bound_without_storage(cls, report, *, options, budget):
        """Use the same pure report bounds even when journal opening failed."""
        bounder = cls.__new__(cls)
        bounder.options = options
        return bounder._bound_report(report, budget=budget)

    def _bound_report(self, report: dict[str, Any], budget: InspectionBudget | None = None) -> dict[str, Any]:
        budget = budget or InspectionBudget(self.options.query_timeout, None)
        sections = ("supervisor_handoff", "metrics", "sources", "waits", "child_waits", "child_requests", "processes", "phases", "retired_sources", "tails",
                    "diagnostics", "local_cancellation_diagnostics", "settlement_obligations", "result", "budget", "settlement", "supervision",
                    "output", "script_output_fact")
        original = {name: report[name] for name in sections if isinstance(report.get(name), (dict, list))}
        for name in original:
            report[name] = {} if isinstance(original[name], dict) else []
        try:
            # Reserve space for the explicit truncation explanation so a cut
            # never needs a second quadratic pass over already retained data.
            used = _json_size(report, budget, self.options.query_bytes) + 128
            if used > self.options.query_bytes:
                report["identity"] = None
                for name in tuple(report):
                    if name not in {"execution_id", "view", "observed_at", "current", "identity", "captured_at",
                                    "persisted_at", "complete", "truncated", "collection_gaps", "unknown_reason",
                                    "output", "timed_out", "elapsed_seconds", *sections}:
                        del report[name]
                report.update(complete=False, truncated=True, unknown_reason="query_byte_limit")
                used = _json_size(report, budget, self.options.query_bytes) + 128
                if used > self.options.query_bytes:
                    return self._partial_report(report, original, "query_byte_limit", budget)
            for name, values in original.items():
                if isinstance(values, dict):
                    for key, value in values.items():
                        size = _json_size(key, budget, self.options.query_bytes) + 1 + _json_size(value, budget, self.options.query_bytes) + 1
                        if used + size > self.options.query_bytes:
                            report.update(complete=False, truncated=True, unknown_reason="query_byte_limit")
                            break
                        report[name][key] = value
                        used += size
                else:
                    for value in values:
                        size = _json_size(value, budget, self.options.query_bytes) + 1
                        if used + size > self.options.query_bytes:
                            report.update(complete=False, truncated=True, unknown_reason="query_byte_limit")
                            break
                        report[name].append(value)
                        used += size
            if _json_size(report, budget, self.options.query_bytes) > self.options.query_bytes:
                return self._partial_report(report, original, "query_byte_limit", budget)
        except InspectionBudgetExceeded:
            return self._partial_report(report, original, "query_timeout", budget)
        report["elapsed_seconds"] = budget.elapsed_seconds
        return report

    def _partial_report(self, report, sections, reason, budget):
        # An expired query budget cannot authorize another walk over large
        # results or diagnostic evidence. Return a constant-size envelope.
        execution_id = report.get("execution_id", "")
        execution_id = execution_id[:self.options.query_bytes // 16] if isinstance(execution_id, str) else None
        partial = {"execution_id": execution_id, "view": "persisted", "current": False,
            "identity": None, "complete": False, "truncated": True, "unknown_reason": reason,
            "timed_out": reason == "query_timeout", "elapsed_seconds": budget.elapsed_seconds}
        for name, value in sections.items():
            partial[name] = {} if isinstance(value, dict) else []
        return partial

    def events(self, execution_id: str, *, after: int = 0, limit: int | None = None,
               attempt: int | None = None, fence: int | None = None,
               timeout: float | None = None) -> dict[str, Any]:
        identifier(execution_id, "execution_id")
        if type(after) is not int or after < 0:
            raise ValueError("event cursor must be a nonnegative integer")
        requested = self.options.page_events if limit is None else limit
        if type(requested) is not int or requested < 1:
            raise ValueError("event limit must be positive")
        maximum = min(requested, self.options.page_events)
        report: dict[str, Any] = {"events": [], "cursor": after, "has_more": False, "complete": True}
        duration = self.options.query_timeout if timeout is None else timeout
        budget = InspectionBudget(duration, None)
        try:
            with self._read_connection(duration, budget) as (connection, _):
                rows = connection.execute("SELECT * FROM obs_events WHERE execution_id=? AND sequence>? "
                                          "AND (? IS NULL OR attempt=?) AND (? IS NULL OR fence=?) ORDER BY sequence LIMIT ?",
                                          (execution_id, after, attempt, attempt, fence, fence, maximum + 1))
                used = _json_size(report, budget, self.options.query_bytes) + 128
                for index, row in enumerate(rows):
                    budget.check()
                    if index >= maximum:
                        report["has_more"] = True
                        break
                    event = dict(row)
                    event["payload"] = json.loads(event["payload"])
                    size = _json_size(event, budget, self.options.query_bytes) + 1
                    if used + size > self.options.query_bytes:
                        report.update(has_more=True, complete=False, truncated=True)
                        if not report["events"]:
                            event = {"sequence": row["sequence"], "execution_id": execution_id,
                                     "attempt": row["attempt"], "fence": row["fence"],
                                     "payload": {"truncated": True, "reason": "query_byte_limit"}}
                            report["events"].append(event)
                            report["cursor"] = row["sequence"]
                        break
                    report["events"].append(event)
                    report["cursor"] = row["sequence"]
                    used += size
        except InspectionBudgetExceeded:
            report.update(has_more=True, complete=False, timed_out=True, unknown_reason="query_timeout")
        except sqlite3.Error as error:
            if not budget.interrupted(error):
                raise
            report.update(has_more=True, complete=False, timed_out=True, unknown_reason="query_timeout")
        report["elapsed_seconds"] = budget.elapsed_seconds
        return report

    def _native_activity_events(self, identity: ObservationIdentity, *, timeout: float) -> dict[str, Any]:
        """Read the latest bounded native facts for only the selected generation."""
        budget = InspectionBudget(timeout, None)
        maximum = self.options.page_events
        with self._read_connection(timeout, budget) as (connection, _):
            collector = connection.execute(
                "SELECT s.source_id,s.gaps,s.persisted_at,s.state,s.incarnation FROM obs_collector_scopes AS c "
                "JOIN obs_sources AS s ON s.execution_id=c.execution_id AND s.attempt=c.attempt AND s.fence=c.fence "
                "AND s.source_id=c.current_source_id WHERE c.execution_id=? AND c.attempt=? AND c.fence=? "
                "AND c.source_scope='handler'", _key(identity)).fetchone()
            if collector is None:
                return {"events": [], "history_truncated": False, "collection_gaps": None,
                        "last_collection_at": None, "summaries": [], "collector_state": None,
                        "collector_replaced": False}
            summaries = []
            for row in connection.execute(
                "SELECT details,captured_at,persisted_at FROM obs_phases WHERE execution_id=? AND attempt=? "
                "AND fence=? AND phase >= 'native_activity:' AND phase < 'native_activity;' LIMIT 8", _key(identity)):
                budget.check()
                summary = json.loads(row["details"])
                if summary.pop("collector_id", None) != collector["source_id"]:
                    continue
                summary.update(captured_at=row["captured_at"], persisted_at=row["persisted_at"])
                summaries.append(summary)
            rows = connection.execute(
                "SELECT e.sequence,e.payload,e.captured_at,e.persisted_at FROM obs_events AS e "
                "WHERE e.execution_id=? AND e.attempt=? AND e.fence=? AND e.kind='native_activity' "
                "AND e.source_id=? ORDER BY e.sequence DESC LIMIT ?", (*_key(identity), collector["source_id"], maximum + 1))
            events = []
            used = 256
            truncated = False
            for row in rows:
                budget.check()
                event = json.loads(row["payload"])
                event.update(sequence=row["sequence"], captured_at=row["captured_at"],
                             persisted_at=row["persisted_at"])
                used += _json_size(event, budget, self.options.query_bytes) + 1
                if len(events) >= maximum or used > self.options.query_bytes:
                    truncated = True
                    break
                events.append(event)
            events.reverse()
            return {"events": events, "history_truncated": truncated,
                    "collection_gaps": collector["gaps"], "last_collection_at": collector["persisted_at"],
                    "summaries": summaries, "collector_state": collector["state"],
                    "collector_replaced": collector["incarnation"] > 1}


def inspect_execution(path: str | Path, execution_id: str, *, kernel_path: str | Path,
                      source_id: str, attempt: int | None = None, fence: int | None = None,
                      options: ObservationOptions | None = None, timeout: float | None = None,
                      settlement_journal_path: str | Path | None = None) -> dict[str, Any]:
    """Inspect persisted activity and, for an exact generation, raw supervisor facts.

    Handoff observations do not authenticate cleanup or authorize result
    settlement; unavailable or truncated evidence remains unknown.
    A complete independent telemetry view requires the selected generation's
    delivered driver-close fact. This does not establish that other lifecycle
    or cancellation producers have finished.
    """
    from dataclasses import replace
    from ..execution_kernel.settlement import SettlementJournal, merge_diagnostic_notes
    settings = options or ObservationOptions()
    duration = settings.query_timeout if timeout is None else timeout
    budget = InspectionBudget(duration, None)
    report: dict[str, Any] = {"execution_id": execution_id, "view": "persisted", "complete": False}
    exact_handoff = attempt is not None and fence is not None and attempt > 0 and fence > 0
    if exact_handoff:
        identity = {'execution_id': execution_id, 'attempt': attempt, 'fence': fence}
        unknown_handoff = {'identity': identity, 'authority': 'not_established',
            'facts': {}, 'unknown_reason': 'inspection_unavailable'}
        report['supervisor_handoff'] = unknown_handoff
    reader = None
    try:
        reader = ObservationJournal.open_readonly(path, kernel_path=kernel_path, source_id=source_id,
            options=replace(settings, query_timeout=max(.001, duration-budget.elapsed_seconds)))
        budget.check()
        report = reader.inspect(execution_id, attempt=attempt, fence=fence,
            timeout=max(.001, duration-budget.elapsed_seconds))
        if exact_handoff:
            report['supervisor_handoff'] = unknown_handoff
        budget.check()
        settlement_path = (str(Path(kernel_path).resolve()) + ".settlements.sqlite3"
                           if settlement_journal_path is None else settlement_journal_path)
        settlement = SettlementJournal.open_readonly(settlement_path,
            source_id=source_id, kernel_path=kernel_path,
            timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)))
        budget.check()
        obligations = settlement.inspect(execution_id,
            timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)),
            max_bytes=min(256 * 1024, max(1024, settings.query_bytes // 2)))
        report["settlement_obligations"] = obligations
        if any(item.get("truncated") or item.get("more") or item.get("unknown_reason") for item in obligations):
            report.update(complete=False, unknown_reason="settlement_query_incomplete")
        budget.check()
        if exact_handoff:
            try:
                report['supervisor_handoff'] = settlement.inspect_supervisor_handoff(
                    identity, timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)),
                    max_bytes=min(256 * 1024, max(1024, settings.query_bytes // 2)))
            except Exception as error:
                report.update(complete=False, supervisor_handoff_error=f'{type(error).__name__}: {error}')
        budget.check()
        notes = settlement.inspect_notes(execution_id,
            timeout_seconds=min(.1, max(.001, duration-budget.elapsed_seconds)),
            max_bytes=min(256 * 1024, max(1024, settings.query_bytes // 2)))
        merge_diagnostic_notes(report, notes, process_freshness=settings.process_freshness)
        selected = (identity if exact_handoff else report.get('identity')) or {}
        selected_attempt, selected_fence = selected.get('attempt'), selected.get('fence')
        if (type(selected_attempt) is int and selected_attempt > 0 and
                type(selected_fence) is int and selected_fence > 0):
            closed = (notes.get('complete') and not notes.get('has_more') and any(
                note.get('phase') == 'driver_close' and
                note.get('identity') == {'execution_id': execution_id,
                    'attempt': selected_attempt, 'fence': selected_fence}
                for note in notes.get('notes', ())))
            if not closed:
                report['complete'] = False
                if not report.get('unknown_reason'):
                    report['unknown_reason'] = 'driver_close_unobserved'
        if report.get("collection_gaps", 0) > 0:
            report.update(complete=False, unknown_reason="telemetry_collection_incomplete")
        budget.check()
    except Exception as error:
        report.update(complete=False, unknown_reason="diagnostic_observation_unavailable",
            error=f"{type(error).__name__}: {error}")
    return (ObservationJournal._bound_without_storage(report, options=settings, budget=budget)
            if reader is None else reader._bound_report(report, budget=budget))


__all__ = ["ObservationJournal", "inspect_execution"]
