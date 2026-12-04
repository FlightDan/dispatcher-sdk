"""SQLite connections that participate in stable-path maintenance exclusion."""

from __future__ import annotations

from contextlib import contextmanager
import os
import sqlite3
import threading
import time
import weakref
from pathlib import Path
from typing import Any

from .durability import Durability, configure_sqlite_connection, sync_wal_boundary, validate_durability
from .maintenance import _assert_not_retired, storage_participant

# An exit with unknown outcome must keep its exact connection and receipt
# alive. It is intentionally not retried or discarded automatically.
_UNKNOWN_PARTICIPATION_EXITS = {}
_UNKNOWN_PARTICIPATION_OPENS = {}


class _ParticipatingConnection(sqlite3.Connection):
    _participation = None

    def __init__(self, *args, **kwargs):
        self._participation_close_lock = threading.RLock()
        self._participation_exit_state = "pre_exit"
        self._participation_closing = False
        super().__init__(*args, **kwargs)

    def close(self):
        with self._participation_close_lock:
            if self._participation_exit_state == "confirmed_exit":
                # The physical close and participation exit were confirmed,
                # but an interrupt may have stopped their bookkeeping. Only
                # this state permits dropping the retained receipt and owner.
                self._participation = None
                _UNKNOWN_PARTICIPATION_EXITS.pop(id(self), None)
                return
            if self._participation_exit_state == "unknown":
                raise RuntimeError("storage participation exit outcome is unknown")
            if self._participation_closing:
                raise RuntimeError("storage participation close is already in progress")
            try:
                self._participation_closing = True
                self._close_participation()
            finally:
                self._participation_closing = False

    def _close_participation(self):
            # Keep participation until SQLite has successfully closed. A
            # failed SQLite close leaves the exit unattempted.
            super().close()
            if self._participation is None:
                self._participation_exit_state = "confirmed_exit"
                return
            # Record ownership and unknown *before* calling exit. An exception
            # before the call or before confirmation is conservatively unknown.
            _UNKNOWN_PARTICIPATION_EXITS[id(self)] = self
            self._participation_exit_state = "unknown"
            self._participation.__exit__(None, None, None)
            self._participation_exit_state = "confirmed_exit"
            self._participation = None
            # A same-thread reentrant close may already have removed this
            # confirmed entry while the RLock is held.
            _UNKNOWN_PARTICIPATION_EXITS.pop(id(self), None)

    def __del__(self):
        if getattr(self, "_participation_exit_state", None) == "confirmed_exit":
            return
        try:
            self.close()
        except BaseException:
            # Finalizers must not mask an exception or interpreter shutdown.
            pass


def _connect_with_participation(database, participation, **options):
    """Retain the exact connection before SQLite initialization can begin."""
    owner = {'participation': participation, 'connection': None}
    _UNKNOWN_PARTICIPATION_OPENS[id(owner)] = owner

    class OwnedConnection(_ParticipatingConnection):
        def __init__(self, *args, **kwargs):
            # No SQLite connection exists before the base initializer. The
            # owner is installed first so interruption after SQLite opens can
            # never leave a live connection without its participant.
            owner['connection'] = self
            self._participation = participation
            super().__init__(*args, **kwargs)

    try:
        connection = sqlite3.connect(database, factory=OwnedConnection, **options)
        _UNKNOWN_PARTICIPATION_OPENS.pop(id(owner), None)
        return connection
    except BaseException as primary:
        # The interruption may arrive after successful handoff bookkeeping
        # removed this entry but before the return completed. Reinstate the
        # exact owner before attempting any potentially uncertain cleanup.
        _UNKNOWN_PARTICIPATION_OPENS[id(owner)] = owner
        connection = owner['connection']
        try:
            if connection is None:
                participation.__exit__(None, None, None)
            else:
                connection.close()
        except BaseException as cleanup:
            # A partial initializer or ambiguous close must retain the exact
            # owner and receipt; neither the connection nor lock is retried.
            try:
                primary.storage_connection_cleanup_error = cleanup
            except Exception:
                pass
        else:
            _UNKNOWN_PARTICIPATION_OPENS.pop(id(owner), None)
        raise


def connect(
    database: str | os.PathLike[str],
    *,
    timeout: float = 5.0,
    detect_types: int = 0,
    isolation_level: str | None = "",
    check_same_thread: bool = True,
    cached_statements: int = 128,
) -> sqlite3.Connection:
    """Hold a shared maintenance lock for the whole connection lifetime.

    Maintenance code uses explicit SQLite connections while holding its exclusive
    lease. In-memory connections have no filesystem maintenance identity.
    This internal helper accepts filesystem paths or ':memory:', not SQLite
    URIs or custom factories; its connection factory owns the participation lock.
    """
    options = dict(timeout=timeout, detect_types=detect_types,
                   isolation_level=isolation_level, check_same_thread=check_same_thread,
                   cached_statements=cached_statements)
    if str(database) == ":memory:":
        return sqlite3.connect(database, **options)
    if os.path.lexists(Path(database).resolve().parent / ".sdk-snapshot-readonly"):
        raise PermissionError("authenticated snapshot requires explicit activation; SDK writers are disabled")
    _assert_not_retired(Path(database).expanduser().resolve(strict=False))
    participation = storage_participant(database)
    participation.__enter__()
    try:
        _assert_not_retired(Path(database).expanduser().resolve(strict=False))
    except BaseException:
        participation.__exit__(None, None, None)
        raise
    return _connect_with_participation(database, participation, **options)


def _connect_readonly(database: str | os.PathLike[str], *, timeout: float = 0,
                      check_same_thread: bool = True) -> sqlite3.Connection:
    """Own a file reader's maintenance receipt until SQLite actually closes.

    Readonly URI admission cannot create a missing store. Failed close retains
    the same connection-owned receipt, as it does for SDK writer connections.
    Opting out of thread affinity requires serialized use and positive proof
    that the reader body has left before another thread retries close.
    """
    path = Path(database).expanduser().resolve(strict=False)
    # A missing read-only target cannot be opened. Reject before acquiring a
    # participant, so repeated ordinary missing-file inspections do not leave
    # owners for an uninitialized SQLite object. A later removal racing the
    # SQLite open remains an ambiguous initialization and is retained.
    if not path.exists():
        raise sqlite3.OperationalError('unable to open database file')
    _assert_not_retired(path)
    participation = storage_participant(path, timeout=0)
    participation.__enter__()
    try:
        _assert_not_retired(path)
    except BaseException:
        participation.__exit__(None, None, None)
        raise
    return _connect_with_participation(path.as_uri() + "?mode=ro", participation,
        uri=True, timeout=timeout, isolation_level=None, check_same_thread=check_same_thread)


def _connect_reservation(database: str | os.PathLike[str], *, timeout: float = 0,
                         check_same_thread: bool = True) -> sqlite3.Connection:
    """Open an existing store for a writer reservation without SQL data writes.

    SQLite may still create or update journal and shared-memory files.  This
    requires write access and is not a read-only filesystem operation.
    """
    path = Path(database).expanduser().resolve(strict=False)
    if not path.exists():
        raise sqlite3.OperationalError('unable to open database file')
    if os.path.lexists(path.parent / '.sdk-snapshot-readonly'):
        raise PermissionError('authenticated snapshot requires explicit activation; SDK writers are disabled')
    _assert_not_retired(path)
    participation = storage_participant(path, timeout=0)
    participation.__enter__()
    try:
        _assert_not_retired(path)
    except BaseException:
        participation.__exit__(None, None, None)
        raise
    return _connect_with_participation(path.as_uri() + '?mode=rw', participation,
        uri=True, timeout=timeout, isolation_level=None, check_same_thread=check_same_thread)


def _file_stamp(db_path: Path) -> tuple[tuple[int, int] | None, int | None, int | None]:
    """Capture database inode and maintenance metadata stamp for staleness checks."""
    try:
        db_stat = db_path.stat()
        db_key: tuple[int, int] | None = (db_stat.st_dev, db_stat.st_ino)
    except FileNotFoundError:
        db_key = None
    meta_path = db_path.with_name(db_path.name + ".sdk-maintenance.json")
    try:
        meta_stat = meta_path.lstat()
        meta_mtime: int | None = meta_stat.st_mtime_ns
        meta_size: int | None = meta_stat.st_size
    except FileNotFoundError:
        meta_mtime = None
        meta_size = None
    return db_key, meta_mtime, meta_size


_LIVE_WAL_POOLS: weakref.WeakSet[SQLiteWALPool] = weakref.WeakSet()


def close_wal_pools_under(root: str | os.PathLike[str]) -> None:
    """Close live file-backed SQLite WAL pools inside a directory tree."""
    resolved_root = Path(root).resolve(strict=False)
    for pool in list(_LIVE_WAL_POOLS):
        path = getattr(pool, "path", None)
        if path is None:
            continue
        try:
            resolved_path = Path(path).resolve(strict=False)
            if resolved_path == resolved_root or resolved_root in resolved_path.parents:
                pool.close()
        except Exception:
            pass


class SQLiteWALPool:
    """Single-writer + per-thread mode=ro WAL connection pool.

    Writers share one persistent connection serialized by an RLock. Concurrent
    readers in other threads open isolated ``?mode=ro`` WAL connections without
    acquiring the writer lock, while same-thread calls inside an open write
    transaction read their own writes on the writer connection.
    """

    def __init__(
        self,
        database: str | os.PathLike[str],
        *,
        durability: Durability = "full",
        timeout: float = 5.0,
        use_participant: bool = False,
        foreign_keys: bool = False,
        enable_wal: bool = True,
        auto_vacuum_incremental: bool = False,
        max_readers: int = 32,
        on_open_writer=None,
        detect_types: int = 0,
        isolation_level: str | None = "",
        row_factory: Any = sqlite3.Row,
    ):
        self.durability = validate_durability(durability)
        self.database = ":memory:" if str(database) == ":memory:" else str(Path(database).expanduser().resolve(strict=False))
        self.is_memory = self.database == ":memory:"
        self.path = None if self.is_memory else Path(self.database)
        self.timeout = float(timeout)
        self.use_participant = bool(use_participant and not self.is_memory)
        self.foreign_keys = bool(foreign_keys)
        self.enable_wal = bool(enable_wal)
        self.auto_vacuum_incremental = bool(auto_vacuum_incremental)
        self.max_readers = max(1, int(max_readers))
        self._on_open_writer = on_open_writer
        self._detect_types = detect_types
        self._isolation_level = isolation_level
        self._row_factory = row_factory
        self._write_lock = threading.RLock()
        self._pool_lock = threading.Lock()
        self._epoch_lock = threading.Lock()
        self._conn_seq = 0
        self._conn_epochs: dict[int, int] = {}
        self._writer_conn: sqlite3.Connection | None = None
        self._writer_stamp: tuple | None = None
        self._writer_busy_ms: int | None = None
        self._writer_depth = 0
        self._closed = False
        self._readers: dict[int, dict[str, object]] = {}
        if not self.is_memory:
            _LIVE_WAL_POOLS.add(self)

    def _register_conn(self, conn: sqlite3.Connection) -> None:
        with self._epoch_lock:
            self._conn_seq += 1
            self._conn_epochs[id(conn)] = self._conn_seq

    def _unregister_conn(self, conn: sqlite3.Connection) -> None:
        with self._epoch_lock:
            self._conn_epochs.pop(id(conn), None)

    def connection_epoch(self, conn: sqlite3.Connection) -> int | None:
        with self._epoch_lock:
            return self._conn_epochs.get(id(conn))

    def _default_busy_ms(self) -> int:
        return max(1, int(self.timeout * 1000))

    def _close_all_readers_locked(self) -> list[sqlite3.Connection]:
        conns = []
        for entry in self._readers.values():
            conn = entry.get("conn")
            if conn is not None:
                conns.append(conn)
        self._readers.clear()
        return conns

    def _invalidate_writer_if_stale(self) -> None:
        if self._writer_conn is None or self.is_memory or self.path is None:
            return
        if self._writer_conn.in_transaction:
            return
        stamp = _file_stamp(self.path)
        if stamp[0] is None or stamp != self._writer_stamp:
            self._unregister_conn(self._writer_conn)
            try:
                self._writer_conn.close()
            finally:
                self._writer_conn = None
                self._writer_stamp = None
                self._writer_busy_ms = None
            stale_readers = []
            with self._pool_lock:
                stale_readers = self._close_all_readers_locked()
            for conn in stale_readers:
                self._unregister_conn(conn)
                try:
                    conn.close()
                except Exception:
                    pass

    def _open_writer(self, *, configure: bool = True, timeout_seconds: float | None = None) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True) if self.path is not None else None
        effective_timeout = self.timeout if timeout_seconds is None else max(0.0, float(timeout_seconds))
        conn = sqlite3.connect(
            self.database,
            timeout=effective_timeout,
            detect_types=self._detect_types,
            isolation_level=self._isolation_level,
            check_same_thread=False,
        )
        try:
            conn.row_factory = self._row_factory
            conn.execute("PRAGMA trusted_schema = OFF")
            if self.foreign_keys:
                conn.execute("PRAGMA foreign_keys = ON")
            if self.auto_vacuum_incremental and not self.is_memory:
                zero_file = False
                if self.path is not None:
                    try:
                        zero_file = os.path.getsize(self.path) == 0
                    except OSError:
                        zero_file = False
                if zero_file:
                    conn.execute("PRAGMA synchronous = 0")
                    conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
                    if not configure:
                        conn.execute(f"PRAGMA synchronous = {2 if self.durability == 'full' else 1}")
                else:
                    existing = conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
                    if existing is None:
                        conn.execute("PRAGMA synchronous = 0")
                        row = conn.execute("PRAGMA auto_vacuum").fetchone()
                        if row is not None and int(row[0]) == 0:
                            conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
                        if not configure:
                            conn.execute(f"PRAGMA synchronous = {2 if self.durability == 'full' else 1}")
            if configure:
                if self.enable_wal:
                    configure_sqlite_connection(
                        conn,
                        self.database,
                        durability=self.durability,
                        timeout_seconds=max(0.001, effective_timeout) if effective_timeout > 0 else self.timeout,
                    )
                else:
                    synchronous = 2 if self.durability == "full" else 1
                    conn.execute(f"PRAGMA synchronous = {synchronous}")
                if self._on_open_writer is not None:
                    self._on_open_writer(conn)
            self._writer_busy_ms = max(0, int(effective_timeout * 1000)) if timeout_seconds is not None else self._default_busy_ms()
            conn.execute(f"PRAGMA busy_timeout = {self._writer_busy_ms}")
        except BaseException:
            conn.close()
            raise
        self._register_conn(conn)
        self._writer_conn = conn
        self._writer_stamp = None if self.path is None else _file_stamp(self.path)
        return conn

    def _evict_readers_locked(self) -> list[sqlite3.Connection]:
        to_close: list[sqlite3.Connection] = []
        for tid in list(self._readers):
            entry = self._readers[tid]
            ref = entry.get("thread")
            thread_obj = ref() if isinstance(ref, weakref.ref) else None
            if thread_obj is None or not thread_obj.is_alive():
                lock = entry["lock"]
                if lock.acquire(blocking=False):
                    try:
                        conn = entry.get("conn")
                        if conn is not None and entry.get("depth", 0) == 0 and not conn.in_transaction:
                            self._readers.pop(tid, None)
                            to_close.append(conn)
                    finally:
                        lock.release()
        while len(self._readers) >= self.max_readers:
            evicted = False
            for tid in list(self._readers):
                if tid == threading.get_ident():
                    continue
                entry = self._readers[tid]
                lock = entry["lock"]
                if lock.acquire(blocking=False):
                    try:
                        conn = entry.get("conn")
                        if conn is not None and entry.get("depth", 0) == 0 and not conn.in_transaction:
                            self._readers.pop(tid, None)
                            to_close.append(conn)
                            evicted = True
                            break
                    finally:
                        lock.release()
            if not evicted:
                break
        return to_close

    @contextmanager
    def writer(
        self,
        *,
        configure: bool = True,
        busy_timeout_ms: int | None = None,
        participant_timeout: float | None = None,
        lock_deadline: float | None = None,
        lock_expired_factory=None,
    ):
        """Borrow the serialized persistent writer connection."""
        if self._closed:
            raise sqlite3.ProgrammingError("SQLiteWALPool is closed")
        if lock_deadline is None:
            self._write_lock.acquire()
        else:
            remaining = float(lock_deadline) - time.monotonic()
            if remaining <= 0 or not self._write_lock.acquire(timeout=remaining):
                raise (
                    lock_expired_factory()
                    if lock_expired_factory is not None
                    else TimeoutError("SQLite WAL writer lock deadline expired")
                )
        try:
            if self._closed:
                raise sqlite3.ProgrammingError("SQLiteWALPool is closed")
            if lock_deadline is not None and time.monotonic() >= float(lock_deadline):
                raise (
                    lock_expired_factory()
                    if lock_expired_factory is not None
                    else TimeoutError("SQLite WAL writer lock deadline expired")
                )
            outermost = self._writer_depth == 0
            participant_cm = None
            if outermost and self.path is not None:
                if os.path.lexists(self.path.parent / ".sdk-snapshot-readonly"):
                    raise PermissionError("authenticated snapshot requires explicit activation; SDK writers are disabled")
                _assert_not_retired(self.path)
            if outermost and self.use_participant and self.path is not None:
                base_timeout = self.timeout if participant_timeout is None else max(0.0, float(participant_timeout))
                if lock_deadline is not None:
                    p_timeout = min(base_timeout, max(0.0, float(lock_deadline) - time.monotonic()))
                else:
                    p_timeout = base_timeout
                participant_cm = storage_participant(self.path, timeout=p_timeout)
                participant_cm.__enter__()
            self._writer_depth += 1
            conn = None
            try:
                if outermost and self.path is not None:
                    self._invalidate_writer_if_stale()
                conn = self._writer_conn
                if conn is None:
                    t_sec = None if busy_timeout_ms is None else max(0.001, busy_timeout_ms / 1000.0)
                    conn = self._open_writer(configure=configure, timeout_seconds=t_sec)
                elif configure and self._writer_stamp is not None and self.path is not None:
                    self._writer_stamp = _file_stamp(self.path)
                if not conn.in_transaction:
                    target_ms = self._default_busy_ms() if busy_timeout_ms is None else max(0, int(busy_timeout_ms))
                    if self._writer_busy_ms != target_ms:
                        conn.execute(f"PRAGMA busy_timeout = {target_ms}")
                        self._writer_busy_ms = target_ms
                yield conn
                if self.path is not None and self._writer_conn is conn:
                    self._writer_stamp = _file_stamp(self.path)
            finally:
                if outermost and conn is not None:
                    try:
                        if conn.in_transaction:
                            conn.rollback()
                    except Exception:
                        pass
                self._writer_depth -= 1
                if outermost and self._closed and conn is not None and self._writer_conn is conn and not conn.in_transaction:
                    self._unregister_conn(conn)
                    try:
                        conn.close()
                    except Exception:
                        pass
                    finally:
                        self._writer_conn = None
                        self._writer_stamp = None
                        self._writer_busy_ms = None
                if participant_cm is not None:
                    participant_cm.__exit__(None, None, None)
        finally:
            self._write_lock.release()

    @contextmanager
    def reader(
        self,
        *,
        busy_timeout_ms: int | None = None,
        participant_timeout: float = 0.0,
    ):
        """Borrow a thread-local mode=ro reader (or active writer on same thread)."""
        if self._closed:
            raise sqlite3.ProgrammingError("SQLiteWALPool is closed")
        if self._write_lock._is_owned() and self._writer_conn is not None and self._writer_conn.in_transaction:
            yield self._writer_conn
            return
        if self.is_memory:
            with self.writer(busy_timeout_ms=busy_timeout_ms) as conn:
                yield conn
            return
        assert self.path is not None
        participant_cm = None
        if self.use_participant:
            participant_cm = storage_participant(self.path, timeout=max(0.0, float(participant_timeout)))
            participant_cm.__enter__()
        try:
            stamp = _file_stamp(self.path)
            if stamp[0] is None:
                raise sqlite3.OperationalError("unable to open database file")
            tid = threading.get_ident()
            evicted_conns: list[sqlite3.Connection] = []
            with self._pool_lock:
                entry = self._readers.get(tid)
                if entry is not None:
                    ref = entry.get("thread")
                    if not isinstance(ref, weakref.ref) or ref() is not threading.current_thread():
                        entry["thread"] = weakref.ref(threading.current_thread())
                else:
                    evicted_conns = self._evict_readers_locked()
                    entry = {
                        "conn": None,
                        "lock": threading.RLock(),
                        "thread": weakref.ref(threading.current_thread()),
                        "stamp": None,
                        "busy_ms": None,
                        "depth": 0,
                    }
                    self._readers[tid] = entry
            for old in evicted_conns:
                self._unregister_conn(old)
                try:
                    old.close()
                except Exception:
                    pass
            entry_lock = entry["lock"]
            with entry_lock:
                depth = int(entry.get("depth", 0))
                if depth == 0 and self._closed:
                    raise sqlite3.ProgrammingError("SQLiteWALPool is closed")
                conn = entry.get("conn")
                if depth == 0 and conn is not None and entry.get("stamp") != stamp and not conn.in_transaction:
                    self._unregister_conn(conn)
                    try:
                        conn.close()
                    finally:
                        entry["conn"] = None
                        conn = None
                if conn is None:
                    uri = self.path.as_uri() + "?mode=ro"
                    eff_ms = self._default_busy_ms() if busy_timeout_ms is None else max(0, int(busy_timeout_ms))
                    timeout_s = max(0.0, eff_ms / 1000.0)
                    conn = sqlite3.connect(
                        uri,
                        uri=True,
                        timeout=timeout_s,
                        isolation_level=None,
                        check_same_thread=False,
                    )
                    try:
                        conn.row_factory = self._row_factory
                        conn.execute("PRAGMA query_only = ON")
                        conn.execute("PRAGMA trusted_schema = OFF")
                        if int(timeout_s * 1000) != eff_ms:
                            conn.execute(f"PRAGMA busy_timeout = {eff_ms}")
                    except BaseException:
                        conn.close()
                        raise
                    self._register_conn(conn)
                    entry["conn"] = conn
                    entry["stamp"] = stamp
                    entry["busy_ms"] = eff_ms
                elif depth == 0:
                    target_ms = self._default_busy_ms() if busy_timeout_ms is None else max(0, int(busy_timeout_ms))
                    if entry.get("busy_ms") != target_ms and not conn.in_transaction:
                        conn.execute(f"PRAGMA busy_timeout = {target_ms}")
                        entry["busy_ms"] = target_ms
                entry["depth"] = depth + 1
                try:
                    yield conn
                finally:
                    new_depth = int(entry.get("depth", 1)) - 1
                    entry["depth"] = new_depth
                    if new_depth == 0:
                        try:
                            if conn.in_transaction:
                                conn.rollback()
                        except Exception:
                            pass
                        if getattr(self, "_closed", False) or entry.get("closed"):
                            entry["conn"] = None
                            self._unregister_conn(conn)
                            try:
                                conn.close()
                            except Exception:
                                pass
        finally:
            if participant_cm is not None:
                participant_cm.__exit__(None, None, None)

    def sync_boundary(self, *, truncate: bool = False) -> None:
        """Execute a WAL boundary sync on the persistent writer connection."""
        if self.is_memory:
            return
        with self._write_lock:
            if self._writer_conn is not None and not self._writer_conn.in_transaction:
                sync_wal_boundary(
                    self._writer_conn,
                    db_path=self.database,
                    durability=self.durability,
                    truncate=truncate,
                )

    def _close_pooled_connections(self, *, mark_closed: bool) -> None:
        with self._pool_lock:
            if mark_closed:
                self._closed = True
            entries = list(self._readers.values())
            for entry in entries:
                entry["closed"] = True
            self._readers.clear()
        for entry in entries:
            conn = entry.get("conn")
            lock = entry.get("lock")
            if conn is None:
                continue
            acquired = lock.acquire(timeout=0.5) if lock is not None else True
            if not acquired:
                continue
            try:
                if entry.get("depth", 0) != 0:
                    continue
                self._unregister_conn(conn)
                if conn.in_transaction:
                    conn.rollback()
                conn.close()
            except Exception:
                pass
            finally:
                if entry.get("depth", 0) == 0:
                    entry["conn"] = None
                if lock is not None:
                    lock.release()
        with self._write_lock:
            if self._writer_depth != 0:
                return
            conn = self._writer_conn
            if conn is not None:
                try:
                    if not conn.in_transaction and not self.is_memory and self.durability == "tiered":
                        try:
                            sync_wal_boundary(conn, db_path=self.database, durability=self.durability, truncate=True)
                        except Exception:
                            pass
                finally:
                    self._unregister_conn(conn)
                    try:
                        conn.close()
                    finally:
                        self._writer_conn = None
                        self._writer_stamp = None
                        self._writer_busy_ms = None

    def close_idle(self) -> None:
        """Close idle pooled connections while keeping the pool open for subsequent operations."""
        self._close_pooled_connections(mark_closed=False)

    def close(self) -> None:
        """Close the persistent writer connection and all pooled reader connections."""
        self._close_pooled_connections(mark_closed=True)
