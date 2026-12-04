"""Schema-1 agent intent store, separate from authoritative SDK execution data.

This module and its service registry write only Agent-owned tables. Execution
commands and results use public Orchestrator/Kernel interfaces.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
import math
import json
import os
from pathlib import Path
import sqlite3
import stat
import threading
import time
from uuid import uuid4
import weakref
from .._sqlite_errors import is_sqlite_contention
from ..durability import configure_sqlite_connection
from ..storage_connection import SQLiteWALPool

_STDLIB_CONNECT = sqlite3.connect

AGENT_SCHEMA_VERSION = 2

_AGENT_CORE_TABLES = frozenset({
    "agent_schema",
    "agent_configs",
    "agent_requests",
    "agent_nodes",
    "agent_node_meta",
    "agent_plans",
    "agent_controllers",
    "agent_node_bindings",
    "agent_artifacts",
    "agent_artifact_versions",
    "agent_groups",
    "agent_group_members",
    "agent_group_lineage",
    "agent_diagnostics",
})

_AGENT_V2_INDEXES: tuple[tuple[str, str], ...] = (
    (
        "agent_requests_state",
        "CREATE INDEX IF NOT EXISTS agent_requests_state ON agent_requests(state)",
    ),
    (
        "agent_requests_agent_created",
        "CREATE INDEX IF NOT EXISTS agent_requests_agent_created ON agent_requests(agent, created, invocation_id)",
    ),
    (
        "agent_requests_created",
        "CREATE INDEX IF NOT EXISTS agent_requests_created ON agent_requests(created, invocation_id)",
    ),
    (
        "agent_nodes_run",
        "CREATE INDEX IF NOT EXISTS agent_nodes_run ON agent_nodes(run_id, created, invocation_id)",
    ),
    (
        "agent_nodes_state",
        "CREATE INDEX IF NOT EXISTS agent_nodes_state ON agent_nodes(state)",
    ),
    (
        "agent_nodes_agent_created",
        "CREATE INDEX IF NOT EXISTS agent_nodes_agent_created ON agent_nodes(agent, created, invocation_id)",
    ),
    (
        "agent_nodes_created",
        "CREATE INDEX IF NOT EXISTS agent_nodes_created ON agent_nodes(created, invocation_id)",
    ),
    (
        "agent_node_meta_parent",
        "CREATE INDEX IF NOT EXISTS agent_node_meta_parent ON agent_node_meta(parent_invocation_id)",
    ),
    (
        "agent_plans_closed",
        "CREATE INDEX IF NOT EXISTS agent_plans_closed ON agent_plans(closed)",
    ),
    (
        "agent_groups_run",
        "CREATE INDEX IF NOT EXISTS agent_groups_run ON agent_groups(run_id)",
    ),
    (
        "agent_diagnostics_invocation_created",
        "CREATE INDEX IF NOT EXISTS agent_diagnostics_invocation_created ON agent_diagnostics(invocation_id, created)",
    ),
)
_AGENT_V2_INDEX_NAMES = frozenset(name for name, _ in _AGENT_V2_INDEXES)


_MANAGED_STATE_MARKERS = (
    "host.lock",
    "host.json",
    "execution.sqlite3",
    "budget.sqlite3",
    "knowledge.sqlite3",
    "invocations",
    "sessions",
    "instances",
    "native-receipts",
)


def _has_managed_state_markers(directory: Path) -> bool:
    return any(os.path.lexists(directory / name) for name in _MANAGED_STATE_MARKERS)


def upgrade_agent_store(
    state_dir,
    *,
    from_version: int = 1,
    allow_detached_file: bool = False,
) -> dict[str, int]:
    """Explicitly upgrade an Agent control store from schema v1 to v2 (adding core indexes).

    Accepts a stopped host state directory (containing ``control.sqlite3``) or a
    direct ``control.sqlite3`` file inside a stopped host state directory; both
    acquire the exclusive host directory lock. Set ``allow_detached_file=True``
    only when upgrading an offline standalone copy located outside any managed
    state directory.
    """
    if type(from_version) is not int or from_version != 1:
        raise ValueError("from_version must be 1")
    if type(allow_detached_file) is not bool:
        raise TypeError("allow_detached_file must be a bool")
    raw_target = Path(state_dir).absolute()
    target = raw_target if raw_target.is_symlink() else raw_target.parent.resolve(strict=False) / raw_target.name
    info = target.lstat()
    lock_fd = None
    from ._host_lock import acquire_host_lock, acquire_lock_file

    if stat.S_ISDIR(info.st_mode):
        if allow_detached_file:
            raise ValueError("allow_detached_file=True requires a standalone control database file path, not a directory")
        if os.name != "nt" and (info.st_uid != os.getuid() or info.st_mode & 0o077):
            raise PermissionError("upgrade requires an existing private host state directory")
        path = target / "control.sqlite3"
        file_info = path.lstat()
        if not stat.S_ISREG(file_info.st_mode) or (os.name != "nt" and file_info.st_uid != os.getuid()):
            raise PermissionError("upgrade requires the original host-owned control store")
        lock_fd = acquire_host_lock(target)
    elif stat.S_ISREG(info.st_mode):
        if os.name != "nt" and info.st_uid != os.getuid():
            raise PermissionError("upgrade requires the original host-owned control store")
        parent = target.parent
        parent_info = parent.lstat()
        if not stat.S_ISDIR(parent_info.st_mode):
            raise PermissionError("upgrade requires an existing host-owned parent directory")
        if not allow_detached_file:
            if target.name != "control.sqlite3":
                raise ValueError(
                    "managed control store path must name control.sqlite3 "
                    "(pass allow_detached_file=True for standalone offline copies)"
                )
            if os.name != "nt" and (parent_info.st_uid != os.getuid() or parent_info.st_mode & 0o077):
                raise PermissionError("upgrade requires an existing private host state directory")
            lock_fd = acquire_host_lock(parent)
        else:
            if _has_managed_state_markers(parent):
                raise ValueError(
                    "target resides in a managed agent state directory; "
                    "pass the stopped state directory without allow_detached_file"
                )
            if os.name != "nt" and (parent_info.st_uid != os.getuid() or parent_info.st_mode & 0o022):
                raise PermissionError("detached offline copy must reside in an owner-writable private directory")
            lock_fd = acquire_lock_file(
                Path(str(target) + ".upgrade.lock"),
                busy_message="another maintenance caller owns this detached control store",
            )
        path = target
    else:
        raise PermissionError("upgrade requires an existing private host state directory or control store")
    try:
        db = sqlite3.connect(path, timeout=5)
        try:
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("BEGIN IMMEDIATE")
            existing_tables = {
                row[0]
                for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'agent_%'"
                )
            }
            missing_tables = _AGENT_CORE_TABLES - existing_tables
            if missing_tables:
                raise ValueError(
                    f"incomplete agent control schema; missing tables: {sorted(missing_tables)!r}"
                )
            versions = db.execute("SELECT version FROM agent_schema").fetchall()
            if len(versions) != 1 or versions[0][0] != 1:
                raise ValueError("upgrade_agent_store requires an Agent control store at schema version 1")
            for _, ddl in _AGENT_V2_INDEXES:
                db.execute(ddl)
            db.execute("UPDATE agent_schema SET version=?", (AGENT_SCHEMA_VERSION,))
            db.commit()
            return {
                "from_version": 1,
                "version": AGENT_SCHEMA_VERSION,
                "indexes_created": len(_AGENT_V2_INDEXES),
            }
        except BaseException:
            if db.in_transaction:
                db.rollback()
            raise
        finally:
            db.close()
    finally:
        if lock_fd is not None:
            os.close(lock_fd)

_CALLER_STORE_DEADLINES = ContextVar("agent_store_caller_deadlines", default=())


class _StoreWriteGate:
    __slots__ = ("cond", "owner", "__weakref__")

    def __init__(self) -> None:
        self.cond = threading.Condition(threading.Lock())
        self.owner: int | None = None


_STORE_WRITE_GATES_LOCK = threading.Lock()
_STORE_WRITE_GATES: weakref.WeakValueDictionary[str, _StoreWriteGate] = weakref.WeakValueDictionary()


def _store_write_gate(path: Path) -> _StoreWriteGate | None:
    key = str(path)
    if key == ":memory:":
        return None
    with _STORE_WRITE_GATES_LOCK:
        gate = _STORE_WRITE_GATES.get(key)
        if gate is None:
            gate = _StoreWriteGate()
            _STORE_WRITE_GATES[key] = gate
        return gate


class AgentConflictError(ValueError):
    """A durable caller identity was reused with different content."""


class _CallerStoreDeadlineExpired(TimeoutError):
    """Only the store's own caller cutoff, never a transaction-body timeout."""


class _TransactionCleanupEvidence(RuntimeError):
    def __init__(self, primary, cleanup_errors):
        super().__init__("agent transaction cleanup did not complete cleanly")
        self.primary = primary
        self.primary_cause = None if primary is None else BaseException.__cause__.__get__(primary)
        self.primary_context = None if primary is None else BaseException.__context__.__get__(primary)
        self.cleanup_errors = tuple(cleanup_errors)


def _raise_transaction_cleanup(primary, cleanup_errors):
    evidence = _TransactionCleanupEvidence(primary, cleanup_errors)
    interrupt = next((error for error in cleanup_errors if not isinstance(error, Exception)), None)
    if primary is not None and not isinstance(primary, Exception):
        selected = primary
    elif interrupt is not None:
        selected = interrupt
    elif primary is not None:
        selected = primary
    else:
        selected = cleanup_errors[0]
    raise selected.with_traceback(selected.__traceback__) from evidence


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      allow_nan=False, separators=(",", ":"))


def _group_id(value, label):
    if type(value) is not str or not value.strip() or len(value) > 256:
        raise ValueError(f"{label} must be a nonempty string of at most 256 characters")
    return value


# Ordinary public and store group request IDs are limited to 256 characters.
# This longer fixed prefix therefore cannot collide with any ordinary key.
_ROUTE_GROUP_PREFIX = 'R' * 257


def _group_request_key(request_id, namespace):
    _group_id(request_id, 'request_id')
    if namespace == 'ordinary':
        return request_id
    if namespace == 'route':
        return _ROUTE_GROUP_PREFIX + request_id
    raise ValueError('unknown group request namespace')


def _group_origin(value):
    if type(value) is not dict:
        raise ValueError("origin must be a JSON object")
    def check(item, seen):
        if item is None or type(item) in (str, int, bool):
            return
        if type(item) is float:
            import math
            if math.isfinite(item):
                return
        if type(item) in (list, dict):
            identity = id(item)
            if identity in seen:
                raise ValueError("origin must be acyclic JSON")
            seen.add(identity)
            try:
                if type(item) is dict:
                    if any(type(key) is not str for key in item):
                        raise ValueError("origin keys must be strings")
                    values = item.values()
                else:
                    values = item
                for child in values:
                    check(child, seen)
            finally:
                seen.remove(identity)
            return
        raise ValueError("origin must contain only finite JSON values")
    try:
        check(value, set())
        return encode(value)
    except RecursionError as exc:
        raise ValueError("origin is too deeply nested") from exc


class AgentStore:
    def __init__(self, path, *, _initialize=None, durability="full"):
        self.path = Path(path).absolute()
        self.services = None
        self.task_instances = None
        self.triggers = None
        # Installed only after a host has completed dependency-store startup.
        # The hook runs in the original control transaction and may veto it.
        self._terminal_hook = None
        self._dependency_plan_modes = False
        self._write_seq = 0
        self._commit_listeners = []
        self._batch_local = threading.local()
        self._batch_read_local = threading.local()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._pool = SQLiteWALPool(
            self.path,
            durability=durability,
            timeout=5.0,
            use_participant=False,
            enable_wal=True,
            auto_vacuum_incremental=True,
        )
        self._pool_finalizer = weakref.finalize(self, self._pool.close)

        def _init_schema(db) -> None:
            if _initialize is not None and db.execute(
                    "SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' LIMIT 1").fetchone():
                raise ValueError("fresh Agent initialization requires an empty control store")
            db.execute("CREATE TABLE IF NOT EXISTS agent_schema(version INTEGER NOT NULL)")
            versions = db.execute("SELECT version FROM agent_schema").fetchall()
            is_fresh = not versions
            if is_fresh:
                db.execute("INSERT INTO agent_schema VALUES(?)", (AGENT_SCHEMA_VERSION,))
            elif len(versions) != 1 or versions[0][0] != AGENT_SCHEMA_VERSION:
                raise ValueError(
                    "unsupported agent control schema; explicit upgrade required "
                    "(call upgrade_agent_store)"
                )
            db.execute("""CREATE TABLE IF NOT EXISTS agent_configs(
                    version TEXT PRIMARY KEY, document TEXT NOT NULL UNIQUE, created REAL NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_requests(
                    request_id TEXT PRIMARY KEY, invocation_id TEXT NOT NULL UNIQUE,
                    run_id TEXT NOT NULL UNIQUE, content TEXT NOT NULL,
                    agent TEXT NOT NULL, config_version TEXT NOT NULL, config TEXT NOT NULL,
                    input TEXT NOT NULL, prompt TEXT NOT NULL, created REAL NOT NULL,
                    deadline REAL NOT NULL, state TEXT NOT NULL,
                    command TEXT, expected_revision INTEGER, session_id TEXT,
                    result TEXT, cancel_requested INTEGER NOT NULL DEFAULT 0)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_nodes(
                    request_id TEXT PRIMARY KEY, invocation_id TEXT NOT NULL UNIQUE,
                    run_id TEXT NOT NULL, content TEXT NOT NULL,
                    agent TEXT NOT NULL, config_version TEXT NOT NULL, config TEXT NOT NULL,
                    input TEXT NOT NULL, prompt TEXT NOT NULL, created REAL NOT NULL,
                    deadline REAL NOT NULL, state TEXT NOT NULL,
                    command TEXT, expected_revision INTEGER, session_id TEXT,
                    result TEXT, cancel_requested INTEGER NOT NULL DEFAULT 0)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_node_meta(
                    invocation_id TEXT PRIMARY KEY, root_invocation_id TEXT NOT NULL,
                    parent_invocation_id TEXT, problem_id TEXT NOT NULL, round INTEGER NOT NULL,
                    depth INTEGER NOT NULL, plan_key TEXT NOT NULL,
                    UNIQUE(root_invocation_id, round, plan_key))""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_plans(
                    run_id TEXT PRIMARY KEY, root_invocation_id TEXT NOT NULL UNIQUE,
                    document TEXT NOT NULL, closed INTEGER NOT NULL DEFAULT 0)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_controllers(
                    run_id TEXT PRIMARY KEY, root_invocation_id TEXT NOT NULL,
                    command TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'staged')""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_node_bindings(
                    invocation_id TEXT PRIMARY KEY, document TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_artifacts(
                    invocation_id TEXT NOT NULL, name TEXT NOT NULL, value TEXT NOT NULL,
                    created REAL NOT NULL, PRIMARY KEY(invocation_id,name))""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_artifact_versions(
                    invocation_id TEXT NOT NULL, name TEXT NOT NULL, version INTEGER NOT NULL,
                    step INTEGER NOT NULL, value TEXT NOT NULL, created REAL NOT NULL,
                    PRIMARY KEY(invocation_id,name,version), UNIQUE(invocation_id,name,step))""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_groups(
                    group_id TEXT PRIMARY KEY, owner_invocation_id TEXT NOT NULL,
                    root_invocation_id TEXT NOT NULL, run_id TEXT NOT NULL,
                    problem_id TEXT NOT NULL, round INTEGER NOT NULL,
                    open_request_id TEXT NOT NULL, open_origin TEXT NOT NULL,
                    state TEXT NOT NULL, close_request_id TEXT, close_origin TEXT,
                    UNIQUE(owner_invocation_id,open_request_id),
                    UNIQUE(owner_invocation_id,close_request_id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_group_members(
                    group_id TEXT NOT NULL, sequence INTEGER NOT NULL,
                    invocation_id TEXT NOT NULL UNIQUE,
                    PRIMARY KEY(group_id,sequence))""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_group_lineage(
                    group_id TEXT PRIMARY KEY, source_group_id TEXT NOT NULL UNIQUE,
                    review_invocation_id TEXT NOT NULL, logical_reviewer_id TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS agent_diagnostics(
                    invocation_id TEXT NOT NULL, detail TEXT NOT NULL, created REAL NOT NULL)""")
            if is_fresh:
                for _, ddl in _AGENT_V2_INDEXES:
                    db.execute(ddl)
            else:
                existing_indexes = {
                    row[0]
                    for row in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'agent_%'"
                    )
                }
                missing_indexes = _AGENT_V2_INDEX_NAMES - existing_indexes
                if missing_indexes:
                    raise ValueError(
                        "incomplete agent control schema v2 indexes; explicit upgrade required "
                        f"(missing: {sorted(missing_indexes)!r})"
                    )
            from .permissions import initialize_permissions
            initialize_permissions(db)
            # A fresh host may create its additional control schema in the
            # same transaction as the core, before either becomes visible.
            if _initialize is not None:
                _initialize(db)

        zero_file = False
        if (
            str(self.path) != ":memory:"
            and sqlite3.connect is _STDLIB_CONNECT
            and type(self).transaction is AgentStore.transaction
        ):
            try:
                zero_file = (
                    (not self.path.exists() or os.path.getsize(self.path) == 0)
                    and not os.path.exists(str(self.path) + "-wal")
                )
            except OSError:
                zero_file = False
        if zero_file:
            ok = False
            try:
                with self._pool.writer(configure=False) as db:
                    try:
                        db.execute("PRAGMA synchronous = 0")
                        db.execute("BEGIN IMMEDIATE")
                        changes_before = db.total_changes
                        _init_schema(db)
                        changes_after = db.total_changes
                        db.commit()
                    except BaseException:
                        if db.in_transaction:
                            db.rollback()
                        raise
                    configure_sqlite_connection(
                        db,
                        self.path,
                        durability=self._pool.durability,
                        timeout_seconds=5.0,
                    )
                    if changes_after != changes_before:
                        self._write_seq += 1
                    ok = True
            finally:
                if not ok:
                    self._pool.close()
            return
        cold_fast_init = False
        if self._pool.durability == "full" and sqlite3.connect is _STDLIB_CONNECT:
            with self._pool._write_lock:
                with self._pool.writer() as wdb:
                    cold_fast_init = (
                        wdb.execute(
                            "SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' LIMIT 1"
                        ).fetchone() is None
                    )
                    if cold_fast_init:
                        wdb.execute("PRAGMA synchronous = 1")
        try:
            with self.transaction() as db:
                _init_schema(db)
        finally:
            if cold_fast_init and self._pool._writer_conn is not None and not self._pool._writer_conn.in_transaction:
                self._pool._writer_conn.execute("PRAGMA synchronous = 2")

    @contextmanager
    def _caller_control_deadline(self, deadline):
        if type(deadline) not in (int, float) or not math.isfinite(deadline):
            raise ValueError("caller control deadline must be finite")
        token = _CALLER_STORE_DEADLINES.set((*_CALLER_STORE_DEADLINES.get(), (self, deadline)))
        try:
            yield
        finally:
            _CALLER_STORE_DEADLINES.reset(token)

    @contextmanager
    def _batch_transaction(self):
        if getattr(self._batch_local, "db", None) is not None or _CALLER_STORE_DEADLINES.get():
            with self.transaction() as db:
                yield db
            return
        with self._transaction() as db:
            self._batch_local.db = db
            try:
                yield db
            finally:
                self._batch_local.db = None

    @contextmanager
    def _batch_read_transaction(self):
        pool = getattr(self, "_pool", None)
        batch_read_local = getattr(self, "_batch_read_local", None)
        if (
            batch_read_local is None
            or pool is None
            or getattr(pool, "_closed", False)
            or sqlite3.connect is not _STDLIB_CONNECT
            or getattr(batch_read_local, "state", None) is not None
        ):
            yield
            return
        deadlines = [d for s, d in _CALLER_STORE_DEADLINES.get() if s is self]
        deadline = min(deadlines) if deadlines else None
        if deadline is not None and time.monotonic() >= deadline:
            raise _CallerStoreDeadlineExpired("Agent store caller deadline elapsed")
        busy_ms = 0 if deadline is not None else 5000
        with pool.reader(busy_timeout_ms=busy_ms) as db:
            if db.in_transaction:
                yield
                return
            state = [db, getattr(self, "_write_seq", 0), False]
            if deadline is None:
                db.execute("BEGIN")
            else:
                delay = .001
                while True:
                    if time.monotonic() >= deadline:
                        raise _CallerStoreDeadlineExpired("Agent store caller deadline elapsed")
                    try:
                        db.execute("BEGIN")
                        db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
                        if time.monotonic() >= deadline:
                            if db.in_transaction:
                                db.rollback()
                            raise _CallerStoreDeadlineExpired("Agent store caller deadline elapsed")
                        break
                    except sqlite3.OperationalError as error:
                        if db.in_transaction:
                            db.rollback()
                        if not is_sqlite_contention(error):
                            raise
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise _CallerStoreDeadlineExpired("Agent store lock admission timed out") from error
                        time.sleep(min(delay, remaining))
                        delay = min(.005, delay * 2)
            batch_read_local.state = state
            batch_read_local.cache = None
            try:
                yield
            except BaseException:
                state[2] = True
                raise
            finally:
                batch_read_local.state = None
                batch_read_local.cache = None
                if db.in_transaction:
                    db.rollback()

    @contextmanager
    def transaction(self, *, _commit_gate=None, _commit_identity=None, _read_only=False):
        deadlines = [deadline for store, deadline in _CALLER_STORE_DEADLINES.get() if store is self]
        deadline = min(deadlines) if deadlines else None
        if not _read_only and _commit_gate is None and deadline is None:
            batch_db = getattr(getattr(self, "_batch_local", None), "db", None)
            if batch_db is not None:
                yield batch_db
                return
        with self._transaction(_commit_gate=_commit_gate, _commit_identity=_commit_identity,
                               _caller_deadline=deadline, _read_only=_read_only) as db:
            yield db

    def close(self):
        """Close pooled SQLite connections."""
        pool = getattr(self, "_pool", None)
        if pool is not None:
            pool.close()

    @contextmanager
    def _transaction(self, *, _commit_gate=None, _commit_identity=None, _caller_deadline=None,
                     _read_only=False):
        if _read_only and _commit_gate is not None:
            raise ValueError('read-only transactions cannot own a root commit')
        commit_started = False

        def check_deadline():
            if _caller_deadline is not None and time.monotonic() >= _caller_deadline:
                raise _CallerStoreDeadlineExpired("Agent store caller deadline elapsed")

        def begin(db):
            if _caller_deadline is None:
                db.execute("BEGIN" if _read_only else "BEGIN IMMEDIATE")
                return
            delay = .001
            while True:
                check_deadline()
                try:
                    db.execute("BEGIN" if _read_only else "BEGIN IMMEDIATE")
                    if _read_only:
                        # Deferred BEGIN has not acquired a read snapshot yet.
                        # Admit it here so an exclusive writer is retried using
                        # the original cutoff, before any caller body executes.
                        db.execute('SELECT 1 FROM sqlite_master LIMIT 1').fetchone()
                    check_deadline()
                    return
                except sqlite3.OperationalError as error:
                    if not is_sqlite_contention(error):
                        raise
                    if _read_only and db.in_transaction:
                        db.rollback()
                    remaining = _caller_deadline - time.monotonic()
                    if remaining <= 0:
                        raise _CallerStoreDeadlineExpired("Agent store lock admission timed out") from error
                    time.sleep(min(delay, remaining))
                    delay = min(.005, delay * 2)

        def commit(db):
            nonlocal commit_started
            delay = .001
            while True:
                check_deadline()
                commit_started = True
                try:
                    db.commit()
                    return
                except sqlite3.OperationalError as error:
                    code = getattr(error, "sqlite_errorcode", None)
                    busy = ((code & 255) == 5 if isinstance(code, int)
                            else code is None and str(error).lower() == "database is locked")
                    if _caller_deadline is None or not busy or not db.in_transaction:
                        raise
                    # SQLITE_BUSY with the original transaction still active
                    # confirms this commit did not happen. Retry that commit,
                    # never the transaction body, within the original cutoff.
                    commit_started = False
                    remaining = _caller_deadline - time.monotonic()
                    if remaining <= 0:
                        raise _CallerStoreDeadlineExpired("Agent store commit admission timed out") from error
                    time.sleep(min(delay, remaining))
                    delay = min(.005, delay * 2)

        check_deadline()
        busy_ms = 0 if _caller_deadline is not None else 5000
        patched_connect = sqlite3.connect is not _STDLIB_CONNECT
        pool = getattr(self, "_pool", None)
        if _read_only:
            if patched_connect or pool is None or getattr(pool, "_closed", False):
                db = sqlite3.connect(
                    str(self.path),
                    timeout=max(0.0, busy_ms / 1000.0),
                    isolation_level=None,
                    check_same_thread=False,
                )
                try:
                    db.row_factory = sqlite3.Row
                    db.execute("PRAGMA query_only = ON")
                    db.execute("PRAGMA trusted_schema = OFF")
                    db.execute(f"PRAGMA busy_timeout = {busy_ms}")
                    begin(db)
                    yield db
                finally:
                    try:
                        if db.in_transaction:
                            db.rollback()
                    finally:
                        db.close()
                return
            if batch_read_state := getattr(getattr(self, "_batch_read_local", None), "state", None):
                batch_db, seq, broken = batch_read_state
                if not broken:
                    cur_seq = getattr(self, "_write_seq", 0)
                    if seq != cur_seq:
                        if batch_db.in_transaction:
                            batch_db.rollback()
                        if _caller_deadline is not None:
                            batch_db.execute("PRAGMA busy_timeout = 0")
                        begin(batch_db)
                        batch_read_state[1] = cur_seq
                    try:
                        yield batch_db
                    except BaseException:
                        batch_read_state[2] = True
                        if batch_db.in_transaction:
                            batch_db.rollback()
                        raise
                    return
            with pool.reader(busy_timeout_ms=busy_ms) as db:
                already_in_tx = db.in_transaction
                try:
                    if not already_in_tx:
                        begin(db)
                    yield db
                finally:
                    if not already_in_tx and db.in_transaction:
                        db.rollback()
            return

        @contextmanager
        def _writer_scope():
            if (
                pool is None
                or (
                    patched_connect
                    and not (
                        pool._write_lock._is_owned()
                        and pool._writer_conn is not None
                        and pool._writer_conn.in_transaction
                    )
                )
            ):
                if pool is None:
                    lock_ctx = nullcontext()
                elif _caller_deadline is None:
                    lock_ctx = pool._write_lock
                else:
                    @contextmanager
                    def _bounded_write_lock():
                        remaining = _caller_deadline - time.monotonic()
                        if remaining <= 0 or not pool._write_lock.acquire(timeout=remaining):
                            raise _CallerStoreDeadlineExpired("Agent store caller deadline elapsed")
                        try:
                            yield
                        finally:
                            pool._write_lock.release()

                    lock_ctx = _bounded_write_lock()
                durability = "full" if pool is None else pool.durability
                with lock_ctx:
                    db = sqlite3.connect(
                        str(self.path),
                        timeout=max(0.0, busy_ms / 1000.0),
                        isolation_level=None,
                        check_same_thread=False,
                    )
                    closed_by_caller = [False]
                    try:
                        yield db, False, closed_by_caller, durability
                    finally:
                        if not closed_by_caller[0]:
                            db.close()
            else:
                with pool.writer(
                    busy_timeout_ms=busy_ms,
                    lock_deadline=_caller_deadline,
                    lock_expired_factory=lambda: _CallerStoreDeadlineExpired("Agent store caller deadline elapsed"),
                ) as db:
                    yield db, True, [True], pool.durability

        def _configure_direct_writer(db, durability):
            db.row_factory = sqlite3.Row
            if pool is None:
                db.execute("PRAGMA synchronous=FULL")
                db.execute(f"PRAGMA busy_timeout={busy_ms}")
                return
            configure_sqlite_connection(
                db,
                self.path,
                durability=durability,
                timeout_seconds=max(0.001, busy_ms / 1000.0) if busy_ms > 0 else 5.0,
            )
            db.execute(f"PRAGMA busy_timeout = {busy_ms}")

        attempt = object() if _commit_gate is not None else None
        if _commit_gate is None:
            committed_changes = False
            with _writer_scope() as (db, using_pool, _, durability):
                try:
                    if not using_pool:
                        _configure_direct_writer(db, durability)
                    begin(db)
                    changes_before = db.total_changes
                    yield db
                    check_deadline()
                    changes_after = db.total_changes
                    commit(db)
                    committed_changes = (changes_after != changes_before)
                except BaseException:
                    if db.in_transaction:
                        db.rollback()
                    raise
            if committed_changes:
                self._write_seq = getattr(self, "_write_seq", 0) + 1
                for listener in tuple(getattr(self, "_commit_listeners", ())):
                    try:
                        listener()
                    except Exception:
                        pass
            return

        owner = None
        committed = False
        closed = False
        rollback_confirmed = False
        primary = None
        primary_traceback = None
        cleanup_errors = []
        gate = _store_write_gate(self.path)
        ident = threading.get_ident()
        acquired_gate = False
        if gate is not None:
            with gate.cond:
                while gate.owner is not None and gate.owner != ident:
                    check_deadline()
                    gate.cond.wait(0.005)
                if gate.owner is None:
                    gate.owner = ident
                    acquired_gate = True
        try:
            with _writer_scope() as (db, using_pool, closed_by_caller, durability):
                try:
                    if not using_pool:
                        _configure_direct_writer(db, durability)
                    begin(db)
                    yield db
                    check_deadline()
                    try:
                        owner = _commit_gate._begin_root_commit(_commit_identity, _attempt=attempt)
                    except BaseException:
                        fence = getattr(_commit_gate, "_root_commit_begin_failed", None)
                        if fence is not None:
                            try:
                                fence(_commit_identity, _attempt=attempt)
                            except BaseException as cleanup_error:
                                cleanup_errors.append(cleanup_error)
                        raise
                    _commit_gate._ack_root_commit(owner, _attempt=attempt)
                    check_deadline()
                    commit(db)
                    committed = True
                except BaseException as error:
                    primary, primary_traceback = error, error.__traceback__
                    try:
                        if db.in_transaction:
                            db.rollback()
                        rollback_confirmed = True
                    except BaseException as cleanup_error:
                        cleanup_errors.append(cleanup_error)
                finally:
                    try:
                        if not using_pool:
                            closed_by_caller[0] = True
                            db.close()
                        elif db.in_transaction:
                            try:
                                db.close()
                            finally:
                                pool._writer_conn = None
                                pool._writer_stamp = None
                                pool._writer_busy_ms = None
                        closed = True
                    except BaseException as cleanup_error:
                        cleanup_errors.append(cleanup_error)
                    finally:
                        if owner is not None:
                            try:
                                _commit_gate._end_root_commit(
                                    owner, complete=closed and (committed or (not commit_started and rollback_confirmed)))
                            except BaseException as cleanup_error:
                                cleanup_errors.append(cleanup_error)
        finally:
            if acquired_gate and gate is not None:
                with gate.cond:
                    if gate.owner == ident:
                        gate.owner = None
                        gate.cond.notify()
        if cleanup_errors:
            _raise_transaction_cleanup(primary, cleanup_errors)
        if primary is not None:
            raise primary.with_traceback(primary_traceback)
        if committed:
            self._write_seq = getattr(self, "_write_seq", 0) + 1
            for listener in tuple(getattr(self, "_commit_listeners", ())):
                try:
                    listener()
                except Exception:
                    pass

    def _request(self, row, db):
        if row is None:
            raise KeyError("unknown invocation")
        value = dict(row)
        from . import permissions as _perm_mod
        batch_local = getattr(self, "_batch_read_local", None)
        batch_state = None if batch_local is None else getattr(batch_local, "state", None)
        snap = None
        cur_write_seq = getattr(self, "_write_seq", 0)
        if (batch_state is not None and batch_state[0] is db
                and not batch_state[2] and batch_state[1] == cur_write_seq):
            cached = getattr(batch_local, "cache", None)
            if cached is not None and cached[0] is db and cached[1] == cur_write_seq:
                snap = cached[2]
            else:
                tables = frozenset(r[0] for r in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"))
                perm_roles = (
                    {r[0]: bool(r[1]) for r in db.execute(
                        "SELECT agent, denied FROM agent_permission_roles")}
                    if "agent_permission_roles" in tables else {}
                )
                has_perm_invs = (
                    "agent_permission_invocations" in tables
                    and db.execute("SELECT 1 FROM agent_permission_invocations LIMIT 1").fetchone() is not None
                )
                has_node_bindings = (
                    "agent_node_bindings" in tables
                    and db.execute("SELECT 1 FROM agent_node_bindings LIMIT 1").fetchone() is not None
                )
                has_node_meta = (
                    "agent_node_meta" in tables
                    and db.execute("SELECT 1 FROM agent_node_meta LIMIT 1").fetchone() is not None
                )
                snap = {
                    "perm_roles": perm_roles,
                    "has_perm_invs": has_perm_invs,
                    "has_node_bindings": has_node_bindings,
                    "has_node_meta": has_node_meta,
                    "has_perm_roles_table": "agent_permission_roles" in tables,
                }
                batch_local.cache = (db, cur_write_seq, snap)
        if (snap is not None
                and _perm_mod.permissions_status is _perm_mod._BASE_PERMISSIONS_STATUS):
            _perm_mod._identifier(value["agent"], "agent")
            value["permissions_denied"] = snap["perm_roles"].get(value["agent"], False)
        else:
            value["permissions_denied"] = _perm_mod.permissions_status(db, value["agent"])["denied"]
        if (snap is not None and not snap["has_perm_invs"]
                and _perm_mod.invocation_revocation is _perm_mod._BASE_INVOCATION_REVOCATION):
            _perm_mod._identifier(value["invocation_id"], "invocation_id")
            value["permission_revocation"] = None
        else:
            value["permission_revocation"] = _perm_mod.invocation_revocation(db, value["invocation_id"])
        for key in ("content", "config", "input", "command", "result"):
            if value[key] is not None:
                value[key] = json.loads(value[key])
        if snap is not None and not snap["has_node_meta"]:
            meta = None
        else:
            meta = db.execute("SELECT root_invocation_id,parent_invocation_id,problem_id,round,depth,plan_key FROM agent_node_meta WHERE invocation_id=?", (value["invocation_id"],)).fetchone()
        value.update(dict(meta) if meta else {"root_invocation_id": value["invocation_id"],
            "parent_invocation_id": None, "problem_id": value["run_id"], "round": 0,
            "depth": 0, "plan_key": "root"})
        if snap is not None and not snap["has_node_bindings"]:
            bindings = None
        else:
            bindings = db.execute("SELECT document FROM agent_node_bindings WHERE invocation_id=?", (value["invocation_id"],)).fetchone()
        value["bindings"] = json.loads(bindings[0]) if bindings else None
        value["service"] = None if self.services is None else self.services.metadata(db, value["invocation_id"])
        value["task"] = None if self.task_instances is None else self.task_instances.metadata(db, value["invocation_id"])
        return value

    def _record_terminal(self, db, invocation_id, *, observed_result=None, replay=False):
        if self._terminal_hook is not None:
            self._terminal_hook(db, invocation_id, observed_result=observed_result, replay=replay)

    def _validate_dependency_plan(self, db, row):
        if not self._dependency_plan_modes:
            return
        from .dependency_delivery import DependencyDeliveryError, plan_mode
        plan = db.execute("SELECT root_invocation_id,document FROM agent_plans WHERE run_id=?", (row["run_id"],)).fetchone()
        meta = db.execute("SELECT root_invocation_id,problem_id FROM agent_node_meta WHERE invocation_id=?",
                          (row["invocation_id"],)).fetchone()
        if plan is not None:
            root = db.execute("SELECT 1 FROM agent_requests WHERE invocation_id=? AND run_id=?",
                              (plan[0], row["run_id"])).fetchone()
            if root is None or meta is None or meta[0] != plan[0] or meta[1] != row["run_id"]:
                raise DependencyDeliveryError("request plan metadata is inconsistent")
            mode = plan_mode(db, row["run_id"], row["root_invocation_id"])
            if self.task_instances is not None:
                document = json.loads(plan[1])
                if type(document) is dict and 'task_epochs' in document:
                    root_row = db.execute("SELECT config_version FROM agent_requests WHERE invocation_id=?", (plan[0],)).fetchone()
                    self.task_instances.validate_frozen_plan(db, document, root_row[0])
                elif mode['mode'] == 'event':
                    self.task_instances.validate_unversioned_plan(document)
        elif (row["root_invocation_id"] != row["invocation_id"]
              or meta is not None
              or db.execute("SELECT 1 FROM agent_nodes WHERE invocation_id=?", (row["invocation_id"],)).fetchone()
              or db.execute("SELECT 1 FROM agent_dependency_plan_modes WHERE run_id=? OR root_invocation_id=?",
                            (row["run_id"], row["invocation_id"])).fetchone()):
            raise DependencyDeliveryError("request has orphaned plan metadata")

    @staticmethod
    def _table(db, invocation_id):
        for table in ("agent_requests", "agent_nodes"):
            if db.execute(f"SELECT 1 FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone():
                return table
        raise KeyError(invocation_id)

    def config(self, document):
        data = encode(document)
        with self.transaction(_read_only=True) as db:
            row = db.execute("SELECT version FROM agent_configs WHERE document=?", (data,)).fetchone()
            if row:
                return row[0]
        with self.transaction() as db:
            row = db.execute("SELECT version FROM agent_configs WHERE document=?", (data,)).fetchone()
            if row:
                return row[0]
            version = uuid4().hex
            db.execute("INSERT INTO agent_configs VALUES(?,?,?)", (version, data, time.time()))
            return version

    def accept(self, request_id, agent, config_version, config, input, prompt, plan=None, *, session_key=None,
               trigger=None, session_handoff=None, _commit_gate=None):
        if type(request_id) is not str or not request_id.strip():
            raise ValueError("request_id must be a nonempty string")
        content = {"agent": agent, "config_version": config_version, "input": input, "prompt": prompt}
        if session_handoff is not None:
            content["resume_from"] = session_handoff[0]
        content = encode(content)
        identity = ("root", request_id, agent, None if trigger is None else
                    (trigger["epoch"], trigger["source_id"]))
        with self.transaction(_commit_gate=_commit_gate, _commit_identity=identity) as db:
            row = db.execute("SELECT * FROM agent_requests WHERE request_id=?", (request_id,)).fetchone()
            if row:
                if row["content"] != content:
                    raise AgentConflictError("request_id already has different input or frozen configuration")
                self._validate_dependency_plan(db, self._request(row, db))
                if plan is not None:
                    existing = db.execute("SELECT document FROM agent_plans WHERE run_id=?", (row["run_id"],)).fetchone()
                    if existing is None:
                        raise AgentConflictError("request_id already has a different frozen plan")
                    saved = json.loads(existing[0])
                    if self.task_instances is not None and type(saved) is dict and 'task_epochs' in saved:
                        if type(plan) is not dict:
                            raise AgentConflictError("request_id already has a different frozen plan")
                        self.task_instances.validate_frozen_plan(db, saved, row["config_version"])
                        comparable = dict(saved)
                        if 'task_epochs' not in plan:
                            comparable.pop('task_epochs')
                        if encode(comparable) != encode(plan):
                            raise AgentConflictError("request_id already has a different frozen plan")
                    elif existing[0] != encode(plan):
                        raise AgentConflictError("request_id already has a different frozen plan")
                if self.task_instances is not None and self.task_instances.enabled(config):
                    frozen_plan = json.loads(db.execute("SELECT document FROM agent_plans WHERE run_id=?", (row["run_id"],)).fetchone()[0])
                    self.task_instances.validate_replay(self._request(row, db), session_key,
                        frozen_epoch=frozen_plan["task_epochs"][agent], db=db)
                elif self.services is not None:
                    self.services.validate_replay(self._request(row, db), session_key, db=db)
                if trigger is not None:
                    self.triggers.bind(db, agent, trigger["epoch"], trigger["source_id"], input,
                        request_id, row["invocation_id"], row["run_id"], slot=trigger.get("slot"))
                return self._request(row, db)
            from .permissions import assert_permissions
            assert_permissions(db, agent)
            identity, run_id = uuid4().hex, "agent-run:" + uuid4().hex
            now = time.time()
            db.execute("""INSERT INTO agent_requests(
                request_id,invocation_id,run_id,content,agent,config_version,config,input,
                prompt,created,deadline,state) VALUES(?,?,?,?,?,?,?,?,?,?,?,'accepted')""",
                (request_id, identity, run_id, content, agent, config_version, encode(config),
                 encode(input), prompt, now, now + config["budget"]["seconds"]))
            if plan is not None:
                if self.task_instances is not None:
                    plan = self.task_instances.freeze_plan(db, plan, config_version)
                if self._dependency_plan_modes:
                    try:
                        if plan['root'] != agent or encode(plan['agents'][agent]['config']) != encode(config):
                            raise AgentConflictError('root configuration differs from frozen plan')
                    except (KeyError, TypeError) as exc:
                        raise AgentConflictError('event plan has no matching root configuration') from exc
                    if self.task_instances is None:
                        from .task_instances import TaskRegistry
                        TaskRegistry.validate_unversioned_plan(plan)
                    from .dependency_delivery import create_event_plan
                    create_event_plan(db, run_id, identity, plan)
                else:
                    db.execute("INSERT INTO agent_plans VALUES(?,?,?,0)", (run_id, identity, encode(plan)))
                db.execute("INSERT INTO agent_node_meta VALUES(?,?,?,?,?,?,?)", (identity, identity, None, run_id, 0, 0, "root"))
            if self.task_instances is not None and self.task_instances.enabled(config):
                row = self._request(db.execute("SELECT * FROM agent_requests WHERE invocation_id=?", (identity,)).fetchone(), db)
                task = self.task_instances.attach(db, row, session_key, frozen_epoch=plan["task_epochs"][agent])
                if session_handoff is not None:
                    self.task_instances.handoff(db, row, task, *session_handoff)
            elif self.services is not None:
                row = self._request(db.execute("SELECT * FROM agent_requests WHERE invocation_id=?", (identity,)).fetchone(), db)
                self.services.attach(db, row, session_key)
            if trigger is not None:
                self.triggers.bind(db, agent, trigger["epoch"], trigger["source_id"], input,
                    request_id, identity, run_id, slot=trigger.get("slot"))
            return self._request(db.execute("SELECT * FROM agent_requests WHERE request_id=?", (request_id,)).fetchone(), db)

    def terminal_roots(self, agent):
        """Candidate source intents; only an SDK finish receipt proves an event."""
        with self.transaction(_read_only=True) as db:
            return [self._request(row, db) for row in db.execute(
                """SELECT * FROM agent_requests WHERE agent=?
                   AND state IN ('succeeded','failed','cancelled')
                   ORDER BY created,invocation_id""", (agent,))]

    def state_trigger_candidates(self, source_agent, state, *, target_role, target_epoch):
        """SQL-filtered terminal root candidates excluding already-recorded occurrences/exclusions."""
        with self.transaction(_read_only=True) as db:
            rows = db.execute(
                """SELECT r.agent, r.run_id, r.invocation_id
                   FROM agent_requests r
                   WHERE r.agent=? AND r.state=?
                     AND NOT EXISTS (
                         SELECT 1 FROM agent_trigger_occurrences o
                         WHERE o.role=? AND o.epoch=?
                           AND json_valid(o.source_id)
                           AND json_extract(o.source_id, '$.invocation_id') = r.invocation_id
                           AND json_extract(o.source_id, '$.state') = r.state
                     )
                     AND NOT EXISTS (
                         SELECT 1 FROM agent_trigger_exclusions e
                         WHERE e.role=? AND e.epoch=?
                           AND json_valid(e.source_id)
                           AND json_extract(e.source_id, '$.invocation_id') = r.invocation_id
                           AND json_extract(e.source_id, '$.state') = r.state
                     )
                   ORDER BY r.created, r.invocation_id""",
                (source_agent, state, target_role, target_epoch, target_role, target_epoch),
            ).fetchall()
            return [
                {"agent": row["agent"], "run_id": row["run_id"], "invocation_id": row["invocation_id"]}
                for row in rows
            ]

    def get(self, invocation_id):
        with self.transaction(_read_only=True) as db:
            table = self._table(db, invocation_id)
            return self._request(db.execute(f"SELECT * FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone(), db)

    def is_cancel_requested(self, invocation_id):
        """Observe cancel_requested or permission denial without decoding payloads."""
        with self.transaction(_read_only=True) as db:
            row = db.execute(
                "SELECT agent, cancel_requested FROM agent_requests WHERE invocation_id=? "
                "UNION ALL SELECT agent, cancel_requested FROM agent_nodes WHERE invocation_id=? LIMIT 1",
                (invocation_id, invocation_id),
            ).fetchone()
            if row is None:
                raise KeyError("unknown invocation")
            if row["cancel_requested"]:
                return True
            from .permissions import permissions_status
            return permissions_status(db, row["agent"])["denied"]

    def startup_cancelled(self, invocation_id):
        """Observe durable revocation without acquiring the Agent writer lock.

        This read grants no execution authority. Native authorization separately
        verifies the complete invocation, original SDK lease and effect.
        """
        with self._pool.reader(busy_timeout_ms=50) as db:
            already_in_tx = db.in_transaction
            if not already_in_tx:
                db.execute('BEGIN')
            try:
                for table in ('agent_requests', 'agent_nodes'):
                    row = db.execute(f'SELECT agent,cancel_requested FROM {table} WHERE invocation_id=?',
                                     (invocation_id,)).fetchone()
                    if row is not None:
                        from .permissions import permissions_status
                        return bool(row[1]) or permissions_status(db, row[0])['denied']
                raise KeyError('unknown invocation')
            finally:
                if not already_in_tx and db.in_transaction:
                    db.rollback()

    def by_request(self, request_id):
        with self.transaction(_read_only=True) as db:
            row = db.execute("SELECT * FROM agent_requests WHERE request_id=?", (request_id,)).fetchone()
            if row is None:
                row = db.execute("SELECT * FROM agent_nodes WHERE request_id=?", (request_id,)).fetchone()
            if row is None:
                return None
            snapshot = self._request(row, db)
            self._validate_dependency_plan(db, snapshot)
            return snapshot

    def pending(self):
        with self.transaction(_read_only=True) as db:
            rows = []
            for table in ("agent_requests", "agent_nodes"):
                rows.extend(self._request(row, db) for row in db.execute(
                    f"SELECT * FROM {table} WHERE state NOT IN ('succeeded','failed','cancelled','recovery_required')"))
            return sorted(rows, key=lambda row: (row["created"], row["invocation_id"]))

    def frozen_execution_commands(self):
        """Agent-owned command bindings, including closed plans and controllers."""
        with self.transaction(_read_only=True) as db:
            values = []
            for table in ("agent_requests", "agent_nodes"):
                values.extend({"command": json.loads(row["command"]), "deadline": row["deadline"]}
                    for row in db.execute(f"SELECT command,deadline FROM {table} WHERE command IS NOT NULL"))
            values.extend({"command": json.loads(row["command"]), "deadline": row["deadline"]}
                for row in db.execute("SELECT c.command,r.deadline FROM agent_controllers c "
                                      "JOIN agent_requests r ON r.invocation_id=c.root_invocation_id"))
            return values

    @staticmethod
    def _plan(row):
        if row is None:
            return None
        return {"run_id": row["run_id"], "root_invocation_id": row["root_invocation_id"],
                "document": json.loads(row["document"]), "closed": bool(row["closed"])}

    def plan(self, run_id):
        with self.transaction(_read_only=True) as db:
            return self._plan(db.execute("SELECT * FROM agent_plans WHERE run_id=?", (run_id,)).fetchone())

    def open_plans(self):
        with self.transaction(_read_only=True) as db:
            return [self._plan(row) for row in db.execute("SELECT * FROM agent_plans WHERE closed=0 ORDER BY rowid")]

    def close_plan(self, run_id):
        with self.transaction() as db:
            if self._dependency_plan_modes:
                from .dependency_delivery import end_marked_plan
                plan = db.execute("SELECT root_invocation_id FROM agent_plans WHERE run_id=?", (run_id,)).fetchone()
                if plan is None:
                    raise KeyError(run_id)
                end_marked_plan(db, run_id, plan[0])
            elif not db.execute("UPDATE agent_plans SET closed=1 WHERE run_id=?", (run_id,)).rowcount:
                raise KeyError(run_id)

    @staticmethod
    def _controller(row):
        if row is None:
            return None
        return {"run_id": row["run_id"], "root_invocation_id": row["root_invocation_id"],
                "command": json.loads(row["command"]), "state": row["state"]}

    def controller(self, run_id):
        with self.transaction(_read_only=True) as db:
            return self._controller(db.execute("SELECT * FROM agent_controllers WHERE run_id=?", (run_id,)).fetchone())

    def stage_controller(self, run_id, command):
        data = encode(command)
        with self.transaction() as db:
            existing = db.execute("SELECT * FROM agent_controllers WHERE run_id=?", (run_id,)).fetchone()
            if existing is not None:
                if existing["command"] != data:
                    raise AgentConflictError("controller intent already has different content")
                return self._controller(existing)
            plan = db.execute("""SELECT p.root_invocation_id FROM agent_plans p
                JOIN agent_requests r ON r.invocation_id=p.root_invocation_id AND r.run_id=p.run_id
                WHERE p.run_id=? AND p.closed=0""", (run_id,)).fetchone()
            if plan is None:
                raise KeyError("unknown or closed plan root")
            db.execute("INSERT INTO agent_controllers(run_id,root_invocation_id,command) VALUES(?,?,?)",
                       (run_id, plan["root_invocation_id"], data))
            return self._controller(db.execute("SELECT * FROM agent_controllers WHERE run_id=?", (run_id,)).fetchone())

    def mark_controller_submitted(self, run_id):
        with self.transaction(_read_only=True) as db:
            row = db.execute("SELECT state FROM agent_controllers WHERE run_id=?", (run_id,)).fetchone()
            if row is not None and row["state"] == "submitted":
                return
        with self.transaction() as db:
            row = db.execute("SELECT state FROM agent_controllers WHERE run_id=?", (run_id,)).fetchone()
            if row is None:
                raise KeyError(run_id)
            if row["state"] == "submitted":
                return
            if row["state"] != "staged":
                raise AgentConflictError("controller is already terminal")
            db.execute("UPDATE agent_controllers SET state='submitted' WHERE run_id=?", (run_id,))

    def finish_controller(self, run_id, state):
        if state not in {"succeeded", "failed", "cancelled", "recovery_required"}:
            raise ValueError("invalid controller terminal state")
        with self.transaction() as db:
            row = db.execute("SELECT state FROM agent_controllers WHERE run_id=?", (run_id,)).fetchone()
            if row is None:
                raise KeyError(run_id)
            if row["state"] == state:
                return
            if row["state"] not in {"staged", "submitted"}:
                raise AgentConflictError("controller terminal fact conflicts")
            db.execute("UPDATE agent_controllers SET state=? WHERE run_id=?", (state, run_id))

    def run_rows(self, run_id):
        with self.transaction(_read_only=True) as db:
            rows = []
            for table in ("agent_requests", "agent_nodes"):
                rows.extend(self._request(row, db) for row in db.execute(f"SELECT * FROM {table} WHERE run_id=?", (run_id,)))
            return sorted(rows, key=lambda row: (row["created"], row["invocation_id"]))

    def _run_wait_rows(self, run_id):
        with self.transaction(_read_only=True) as db:
            rows = db.execute(
                "SELECT invocation_id, state, deadline, created FROM agent_requests WHERE run_id=? "
                "UNION ALL "
                "SELECT invocation_id, state, deadline, created FROM agent_nodes WHERE run_id=? "
                "ORDER BY created, invocation_id",
                (run_id, run_id),
            ).fetchall()
            return [{"invocation_id": r[0], "state": r[1], "deadline": r[2]} for r in rows]

    def _run_row_states(self, run_id, root_invocation_id):
        with self.transaction(_read_only=True) as db:
            root_row = db.execute(
                "SELECT state, cancel_requested FROM agent_requests WHERE invocation_id=?",
                (root_invocation_id,),
            ).fetchone()
            if root_row is None:
                root_row = db.execute(
                    "SELECT state, cancel_requested FROM agent_nodes WHERE invocation_id=?",
                    (root_invocation_id,),
                ).fetchone()
            rows = db.execute(
                "SELECT r.invocation_id, r.state, r.cancel_requested, COALESCE(m.plan_key, 'root') "
                "FROM agent_requests r LEFT JOIN agent_node_meta m ON m.invocation_id=r.invocation_id "
                "WHERE r.run_id=? "
                "UNION ALL "
                "SELECT n.invocation_id, n.state, n.cancel_requested, COALESCE(m.plan_key, 'root') "
                "FROM agent_nodes n LEFT JOIN agent_node_meta m ON m.invocation_id=n.invocation_id "
                "WHERE n.run_id=?",
                (run_id, run_id),
            ).fetchall()
            root_state = None if root_row is None else (root_row[0], bool(root_row[1]))
            return root_state, [(r[0], r[1], bool(r[2]), r[3]) for r in rows]

    def invocation_page(self, *, agent, run_id, after, limit):
        """Read one page without reconciling or materializing frozen inputs."""
        filters, params = [], []
        for column, value in (("agent", agent), ("run_id", run_id)):
            if value is not None:
                filters.append(f"{column}=?")
                params.append(value)
        with self.transaction(_read_only=True) as db:
            if after is not None:
                table = self._table(db, after)
                mark = db.execute(f"SELECT created,agent,run_id FROM {table} WHERE invocation_id=?",
                                  (after,)).fetchone()
                if ((agent is not None and mark["agent"] != agent)
                        or (run_id is not None and mark["run_id"] != run_id)):
                    raise ValueError("cursor does not match invocation filters")
                filters.append("(created,invocation_id)>(?,?)")
                params.extend((mark["created"], after))
            where = " WHERE " + " AND ".join(filters) if filters else ""
            columns = "invocation_id,run_id,agent,created,deadline,state,command,cancel_requested"
            rows = db.execute(
                f"SELECT {columns} FROM agent_requests{where} UNION ALL "
                f"SELECT {columns} FROM agent_nodes{where} ORDER BY created,invocation_id LIMIT ?",
                (*params, *params, limit + 1)).fetchall()
            page = []
            for row in rows[:limit]:
                value = dict(row)
                command = value.pop("command")
                value["execution_id"] = None if command is None else json.loads(command)["execution_id"]
                value["cancel_requested"] = bool(value["cancel_requested"])
                identity = row["invocation_id"]
                task = self.task_instances.metadata(db, identity) if self.task_instances else None
                service = self.services.metadata(db, identity) if self.services else None
                value["quarantined"] = bool((task or {}).get("quarantined")
                    or (service or {}).get("quarantined") or (service or {}).get("instance_quarantined"))
                value["cleanup_state"] = "unknown" if value["quarantined"] else None
                if self.task_instances is not None and not value["quarantined"]:
                    cleanup = db.execute("SELECT state,proof FROM agent_resource_ownership WHERE invocation_id=?",
                                         (identity,)).fetchall()
                    if cleanup and all(item["state"] == "released" and item["proof"] for item in cleanup):
                        value["cleanup_state"] = "confirmed"
                page.append(value)
            return page, page[-1]["invocation_id"] if len(rows) > limit else None

    @staticmethod
    def _group(db, row):
        if row is None:
            raise KeyError("unknown group")
        value = dict(row)
        value["open_origin"] = json.loads(value["open_origin"])
        if value["close_origin"] is not None:
            value["close_origin"] = json.loads(value["close_origin"])
        value["members"] = [item[0] for item in db.execute(
            "SELECT invocation_id FROM agent_group_members WHERE group_id=? ORDER BY sequence", (value["group_id"],))]
        lineage = db.execute("SELECT source_group_id,review_invocation_id,logical_reviewer_id FROM agent_group_lineage WHERE group_id=?", (value["group_id"],)).fetchone()
        value["lineage"] = None if lineage is None else dict(lineage)
        return value

    def _group_owner(self, db, owner_row):
        if not isinstance(owner_row, dict):
            raise ValueError("owner must be an invocation snapshot")
        identity = _group_id(owner_row.get("invocation_id"), "owner invocation_id")
        table = self._table(db, identity)
        owner = self._request(db.execute(f"SELECT * FROM {table} WHERE invocation_id=?", (identity,)).fetchone(), db)
        for field in ("invocation_id", "root_invocation_id", "run_id", "problem_id", "round"):
            if field not in owner_row or type(owner_row[field]) is not type(owner[field]) or owner_row[field] != owner[field]:
                raise AgentConflictError("owner invocation scope differs from persisted identity")
        root = db.execute("SELECT * FROM agent_requests WHERE invocation_id=? AND run_id=?",
                          (owner["root_invocation_id"], owner["run_id"])).fetchone()
        plan = db.execute("SELECT closed FROM agent_plans WHERE run_id=? AND root_invocation_id=?",
                          (owner["run_id"], owner["root_invocation_id"])).fetchone()
        if root is None or plan is None or plan["closed"]:
            raise PermissionError("owner has no open plan")
        if (owner["cancel_requested"] or owner["state"] in {"succeeded", "failed", "cancelled", "recovery_required"}
                or root["cancel_requested"] or root["state"] in {"cancelled", "recovery_required"}
                or time.time() >= min(owner["deadline"], root["deadline"])):
            raise PermissionError("owner or root is no longer active")
        return owner

    def group_open(self, owner_row, request_id, origin):
        """Persist an open intent; this is not SDK execution authority."""
        request_id = _group_id(request_id, "request_id")
        encoded_origin = _group_origin(origin)
        with self.transaction() as db:
            owner = self._group_owner(db, owner_row)
            row = db.execute("SELECT * FROM agent_groups WHERE owner_invocation_id=? AND open_request_id=?",
                             (owner["invocation_id"], request_id)).fetchone()
            if row is not None:
                if (row["open_origin"] != encoded_origin or self._group(db, row)["lineage"] is not None
                        or any(row[field] != owner[field] for field in ("root_invocation_id", "run_id", "problem_id", "round"))):
                    raise AgentConflictError("group request already identifies different content")
                return self._group(db, row)
            group = uuid4().hex
            db.execute("INSERT INTO agent_groups VALUES(?,?,?,?,?,?,?,?, 'open',NULL,NULL)",
                (group, owner["invocation_id"], owner["root_invocation_id"], owner["run_id"], owner["problem_id"], owner["round"], request_id, encoded_origin))
            return self._group(db, db.execute("SELECT * FROM agent_groups WHERE group_id=?", (group,)).fetchone())

    def group_rework(self, owner_row, source_group_id, review_invocation_id, request_id, origin, *, namespace='ordinary'):
        """Record one exact next-round group intent; SDK receipts remain authoritative."""
        for value, label in ((source_group_id, "source_group_id"), (review_invocation_id, "review_invocation_id"), (request_id, "request_id")):
            _group_id(value, label)
        request_key = _group_request_key(request_id, namespace)
        encoded_origin = _group_origin(origin)
        with self.transaction() as db:
            owner = self._group_owner(db, owner_row)
            source = self._group(db, db.execute("SELECT * FROM agent_groups WHERE group_id=?", (source_group_id,)).fetchone())
            if (source["owner_invocation_id"] != owner["invocation_id"] or
                    any(source[field] != owner[field] for field in ("root_invocation_id", "run_id", "problem_id"))):
                raise PermissionError("source group owner or scope differs")
            if source["state"] != "closed":
                raise AgentConflictError("source group is not closed")
            if not source["members"]:
                raise AgentConflictError("a review requires a nonempty group")
            table = self._table(db, review_invocation_id)
            review = self._request(db.execute(f"SELECT * FROM {table} WHERE invocation_id=?", (review_invocation_id,)).fetchone(), db)
            if (review["state"] != "succeeded" or review["parent_invocation_id"] != owner["invocation_id"]
                    or any(review[field] != source[field] for field in ("root_invocation_id", "run_id", "problem_id", "round"))):
                raise AgentConflictError("review invocation is not a successful source-round child of owner")
            review_input = review["input"]
            group_input = review_input.get("group") if isinstance(review_input, dict) else None
            bindings = review["bindings"]
            member_bindings, feedback_bindings = [], []
            if isinstance(bindings, list):
                for item in bindings:
                    if isinstance(item, dict) and item.get("group_id") == source_group_id:
                        member_bindings.append(item)
                    else:
                        feedback_bindings.append(item)
            if (not isinstance(group_input, dict) or group_input.get("group_id") != source_group_id
                    or not isinstance(bindings, list) or any(type(item.get("invocation_id")) is not str for item in member_bindings)
                    or {item.get("invocation_id") for item in member_bindings} != set(source["members"])):
                raise AgentConflictError("review does not bind the exact source group members")
            if feedback_bindings:
                if source["lineage"] is None:
                    raise AgentConflictError("feedback has no prior review lineage")
                prior_id = source["lineage"]["review_invocation_id"]
                prior_table = self._table(db, prior_id)
                prior = self._request(db.execute(f"SELECT * FROM {prior_table} WHERE invocation_id=?", (prior_id,)).fetchone(), db)
                if (prior["state"] != "succeeded" or prior["parent_invocation_id"] != owner["invocation_id"]
                        or any(prior[field] != source[field] for field in ("root_invocation_id", "run_id", "problem_id"))
                        or prior["round"] != source["round"] - 1):
                    raise AgentConflictError("feedback review scope differs")
                common = {key: prior[key] for key in ("invocation_id", "agent", "run_id", "problem_id", "round")}
                for item in feedback_bindings:
                    if (not isinstance(item, dict) or any(type(item.get(key)) is not type(value) or item.get(key) != value
                                                          for key, value in common.items())):
                        raise AgentConflictError("feedback binding has an unauthorized source")
                    member = item.get("member")
                    if member == "output":
                        valid = set(item) == set(common) | {"member", "path"} and item.get("path") == ["review_feedback", "output"]
                    elif isinstance(member, str) and member.startswith("artifacts.") and len(member) > len("artifacts."):
                        name = member[len("artifacts."):]
                        version = db.execute("SELECT MAX(version) FROM agent_artifact_versions WHERE invocation_id=? AND name=?", (prior_id, name)).fetchone()[0]
                        valid = (set(item) == set(common) | {"member", "path", "version"} and type(item.get("version")) is int
                                 and version is not None and item["version"] == version
                                 and item.get("path") == ["review_feedback", "artifacts", name])
                    else:
                        valid = False
                    if not valid:
                        raise AgentConflictError("feedback binding path or version differs")
            logical = (source["lineage"]["logical_reviewer_id"] if source["lineage"] else review_invocation_id)
            lineage = {"source_group_id": source_group_id, "review_invocation_id": review_invocation_id,
                       "logical_reviewer_id": logical}
            existing = db.execute("SELECT * FROM agent_groups WHERE owner_invocation_id=? AND open_request_id=?", (owner["invocation_id"], request_key)).fetchone()
            if existing is not None:
                group = self._group(db, existing)
                if existing["open_origin"] != encoded_origin or group["lineage"] != lineage or group["round"] != source["round"] + 1:
                    raise AgentConflictError("group request already identifies different content")
                return group
            if db.execute("SELECT 1 FROM agent_group_lineage WHERE source_group_id=?", (source_group_id,)).fetchone():
                raise AgentConflictError("source group already has a successor")
            identity = uuid4().hex
            db.execute("INSERT INTO agent_groups VALUES(?,?,?,?,?,?,?,?, 'open',NULL,NULL)",
                (identity, owner["invocation_id"], owner["root_invocation_id"], owner["run_id"], owner["problem_id"], source["round"] + 1, request_key, encoded_origin))
            db.execute("INSERT INTO agent_group_lineage VALUES(?,?,?,?)", (identity, source_group_id, review_invocation_id, logical))
            return self._group(db, db.execute("SELECT * FROM agent_groups WHERE group_id=?", (identity,)).fetchone())

    def group_get(self, group_id):
        _group_id(group_id, "group_id")
        with self.transaction(_read_only=True) as db:
            return self._group(db, db.execute("SELECT * FROM agent_groups WHERE group_id=?", (group_id,)).fetchone())

    def groups_for_run(self, run_id):
        _group_id(run_id, "run_id")
        with self.transaction(_read_only=True) as db:
            return [self._group(db, row) for row in db.execute(
                "SELECT * FROM agent_groups WHERE run_id=? ORDER BY rowid", (run_id,))]

    def group_close(self, owner_row, group_id, request_id, origin):
        """Freeze membership as an intent; the caller must verify SDK authority."""
        _group_id(group_id, "group_id")
        _group_id(request_id, "request_id")
        encoded_origin = _group_origin(origin)
        with self.transaction() as db:
            owner = self._group_owner(db, owner_row)
            row = db.execute("SELECT * FROM agent_groups WHERE group_id=?", (group_id,)).fetchone()
            if row is None:
                raise KeyError("unknown group")
            lineage = self._group(db, row)["lineage"]
            if (row["owner_invocation_id"] != owner["invocation_id"] or
                    any(row[field] != owner[field] for field in ("root_invocation_id", "run_id", "problem_id")) or
                    (lineage is None and row["round"] != owner["round"])):
                raise PermissionError("group owner or scope differs")
            if row["state"] == "closed":
                if row["close_request_id"] != request_id or row["close_origin"] != encoded_origin:
                    raise AgentConflictError("group already closed with different content")
                return self._group(db, row)
            old = db.execute("SELECT group_id FROM agent_groups WHERE owner_invocation_id=? AND close_request_id=?", (owner["invocation_id"], request_id)).fetchone()
            if old is not None:
                raise AgentConflictError("close request already identifies another group")
            db.execute("UPDATE agent_groups SET state='closed',close_request_id=?,close_origin=? WHERE group_id=?", (request_id, encoded_origin, group_id))
            return self._group(db, db.execute("SELECT * FROM agent_groups WHERE group_id=?", (group_id,)).fetchone())

    def node(self, plan_root_row, *, key, agent, config, input, prompt, bindings,
             parent_invocation_id=None, depth=0, round=0, terminal=None,
             origin=None, deadline=None, group_id=None, _db=None):
        if group_id is not None:
            _group_id(group_id, "group_id")
            _group_origin({"config": config, "input": input, "bindings": bindings, "origin": origin})
        if type(key) is not str or not key.strip():
            raise ValueError("plan key must be a nonempty string")
        if type(depth) is not int or depth < 0 or type(round) is not int or round < 0:
            raise ValueError("depth and round must be nonnegative integers")
        if deadline is not None and (type(deadline) not in (int, float) or not 0 < deadline < float("inf")):
            raise ValueError("deadline must be finite and positive")
        if origin is not None and (type(origin) is not dict or terminal is not None):
            raise ValueError("an admission origin must be a mapping on a nonterminal node")
        if terminal is not None and (type(terminal) is not dict or set(terminal) != {"state", "result"}
                or terminal["state"] not in {"failed", "cancelled"}):
            raise ValueError("terminal must contain failed or cancelled state and result")
        if _db is None:
            with self.transaction() as db:
                return self.node(plan_root_row, key=key, agent=agent, config=config, input=input,
                    prompt=prompt, bindings=bindings, parent_invocation_id=parent_invocation_id,
                    depth=depth, round=round, terminal=terminal, origin=origin,
                    deadline=deadline, group_id=group_id, _db=db)
        db = _db
        if not db.in_transaction:
            raise ValueError("node requires an active control transaction")
        root = db.execute("SELECT * FROM agent_requests WHERE invocation_id=? AND run_id=?",
            (plan_root_row["invocation_id"], plan_root_row["run_id"])).fetchone()
        if root is None:
            raise KeyError("unknown plan root")
        plan = db.execute("SELECT * FROM agent_plans WHERE run_id=? AND root_invocation_id=?",
            (root["run_id"], root["invocation_id"])).fetchone()
        if plan is None:
            raise KeyError("unknown plan")
        if parent_invocation_id is not None:
            parent_table = self._table(db, parent_invocation_id)
            parent = db.execute(f"SELECT run_id,cancel_requested,deadline FROM {parent_table} WHERE invocation_id=?", (parent_invocation_id,)).fetchone()
            if parent["run_id"] != root["run_id"]:
                raise AgentConflictError("parent belongs to a different run")
        node_content = {"agent": agent, "config_version": root["config_version"], "config": config,
            "input": input, "prompt": prompt, "bindings": bindings,
            "parent_invocation_id": parent_invocation_id, "depth": depth, "round": round, "key": key}
        if group_id is not None:
            node_content["group_id"] = group_id
        if origin is not None:
            node_content["origin"] = origin
        if deadline is not None:
            node_content["deadline"] = deadline
        if terminal is not None:
            node_content["terminal"] = terminal
        content = encode(node_content)
        meta = db.execute("SELECT invocation_id FROM agent_node_meta WHERE root_invocation_id=? AND round=? AND plan_key=?",
            (root["invocation_id"], round, key)).fetchone()
        if meta is not None:
            existing = db.execute("SELECT * FROM agent_nodes WHERE invocation_id=?", (meta[0],)).fetchone()
            if existing is None or existing["content"] != content:
                raise AgentConflictError("plan key already identifies different node content")
            if terminal is not None:
                self._record_terminal(db, meta[0], replay=True)
            return self._request(existing, db)
        if terminal is None:
            from .permissions import assert_permissions
            assert_permissions(db, agent)
        if group_id is not None:
            group = db.execute("SELECT * FROM agent_groups WHERE group_id=?", (group_id,)).fetchone()
            if group is None:
                raise KeyError("unknown group")
            if parent_invocation_id is None:
                raise PermissionError("group member requires its owner as parent")
            parent_snapshot = self._request(db.execute(f"SELECT * FROM {parent_table} WHERE invocation_id=?", (parent_invocation_id,)).fetchone(), db)
            if (group["owner_invocation_id"] != parent_invocation_id or group["root_invocation_id"] != root["invocation_id"]
                    or group["run_id"] != root["run_id"] or group["problem_id"] != parent_snapshot["problem_id"]
                    or group["round"] != round or
                    (self._group(db, group)["lineage"] is None and parent_snapshot["round"] != round)):
                raise PermissionError("group owner or scope differs")
            self._group_owner(db, parent_snapshot)
            if origin is not None:
                _group_origin(origin)
            if group["state"] != "open":
                raise AgentConflictError("group is closed")
        if plan["closed"]:
            raise AgentConflictError("plan is closed")
        if terminal is None and (root["cancel_requested"] or root["state"] == "cancelled"
                                 or time.time() >= root["deadline"]):
            raise PermissionError("root invocation is cancelled or expired")
        if terminal is None and parent_invocation_id is not None and (parent["cancel_requested"] or time.time() >= parent["deadline"]):
            raise PermissionError("logical parent invocation is cancelled or expired")
        identity, request_id = uuid4().hex, "agent-node:" + uuid4().hex
        now = time.time()
        db.execute("""INSERT INTO agent_nodes(request_id,invocation_id,run_id,content,agent,config_version,
            config,input,prompt,created,deadline,state,result) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (request_id, identity, root["run_id"], content, agent, root["config_version"], encode(config),
             encode(input), prompt, now, min(root["deadline"], now + config["budget"]["seconds"],
                                           float("inf") if deadline is None else deadline),
             ("admission_pending" if origin is not None else "accepted") if terminal is None else terminal["state"],
             None if terminal is None else encode(terminal["result"])))
        db.execute("INSERT INTO agent_node_meta VALUES(?,?,?,?,?,?,?)", (identity, root["invocation_id"],
            parent_invocation_id, root["run_id"], round, depth, key))
        db.execute("INSERT INTO agent_node_bindings VALUES(?,?)", (identity, encode(bindings)))
        if group_id is not None:
            sequence = db.execute("SELECT COALESCE(MAX(sequence),0)+1 FROM agent_group_members WHERE group_id=?", (group_id,)).fetchone()[0]
            db.execute("INSERT INTO agent_group_members VALUES(?,?,?)", (group_id, sequence, identity))
        if terminal is None and self.task_instances is not None and self.task_instances.enabled(config):
            row = self._request(db.execute("SELECT * FROM agent_nodes WHERE invocation_id=?", (identity,)).fetchone(), db)
            frozen = json.loads(plan["document"])
            self.task_instances.attach(db, row, frozen_epoch=frozen["task_epochs"][agent])
        if terminal is not None:
            self._record_terminal(db, identity)
        return self._request(db.execute("SELECT * FROM agent_nodes WHERE invocation_id=?", (identity,)).fetchone(), db)

    def admit_node(self, invocation_id):
        """Project a verified SDK admission receipt; this is not authority itself.

        The caller must verify the original effect receipt on every dispatch,
        including after restart. A control row alone never authorizes execution.
        """
        with self.transaction() as db:
            row = db.execute("SELECT state,agent,cancel_requested FROM agent_nodes WHERE invocation_id=?", (invocation_id,)).fetchone()
            if row is None:
                raise KeyError(invocation_id)
            from .permissions import permissions_status
            if row["cancel_requested"] or permissions_status(db, row["agent"])["denied"]:
                return
            if row["state"] == "admission_pending":
                db.execute("UPDATE agent_nodes SET state='accepted' WHERE invocation_id=?", (invocation_id,))

    def stage(self, invocation_id, command, revision):
        data = encode(command)
        with self.transaction() as db:
            table = self._table(db, invocation_id)
            row = db.execute(f"SELECT command,state,agent,cancel_requested FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone()
            if row["command"] is not None and row["command"] != data:
                raise AgentConflictError("execution intent already has different content")
            if row["command"] is None:
                from .permissions import assert_permissions
                assert_permissions(db, row["agent"])
                if row["cancel_requested"]:
                    raise PermissionError("invocation authority ended before staging")
                if row["state"] != "accepted":
                    raise AgentConflictError("invocation cannot stage after leaving accepted state")
                db.execute(f"UPDATE {table} SET command=?,expected_revision=?,state='staged' WHERE invocation_id=?",
                           (data, revision, invocation_id))

    def mark_submitted(self, invocation_id):
        if getattr(getattr(self, "_batch_local", None), "db", None) is None:
            with self.transaction(_read_only=True) as db:
                try:
                    table = self._table(db, invocation_id)
                except KeyError:
                    return
                row = db.execute(f"SELECT state FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone()
                if row is None or row["state"] != "staged":
                    return
        with self.transaction() as db:
            try:
                table = self._table(db, invocation_id)
            except KeyError:
                return
            db.execute(f"UPDATE {table} SET state='submitted' WHERE invocation_id=? AND state='staged'", (invocation_id,))

    def revise_stage(self, invocation_id, revision):
        if getattr(getattr(self, "_batch_local", None), "db", None) is None:
            with self.transaction(_read_only=True) as db:
                table = self._table(db, invocation_id)
                row = db.execute(
                    f"SELECT state,expected_revision FROM {table} WHERE invocation_id=?",
                    (invocation_id,),
                ).fetchone()
                if row is None or row["state"] != "staged":
                    raise AgentConflictError("execution intent is not staged")
                if row["expected_revision"] == revision:
                    return
        with self.transaction() as db:
            table = self._table(db, invocation_id)
            if not db.execute(f"UPDATE {table} SET expected_revision=? WHERE invocation_id=? AND state='staged'", (revision, invocation_id)).rowcount:
                raise AgentConflictError("execution intent is not staged")

    def bind_session(self, invocation_id, session_id):
        if type(session_id) is not str or not session_id:
            raise ValueError("invalid runtime session ID")
        with self.transaction() as db:
            table = self._table(db, invocation_id)
            row = db.execute(f"SELECT session_id FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone()
            if row[0] is not None and row[0] != session_id:
                raise AgentConflictError("runtime session identity changed")
            if self.services is not None and self.services.metadata(db, invocation_id) is not None:
                self.services.bind_native(invocation_id, session_id, db=db)
            if self.task_instances is not None and self.task_instances.metadata(db, invocation_id) is not None:
                self.task_instances.bind_native(invocation_id, session_id, db=db)
            db.execute(f"UPDATE {table} SET session_id=? WHERE invocation_id=?", (session_id, invocation_id))

    def finish(self, invocation_id, state, result, *, _observed_result=None):
        if state not in {"succeeded", "failed", "cancelled", "recovery_required"}:
            raise ValueError("invalid invocation terminal state")
        data = encode(result)
        with self.transaction() as db:
            table = self._table(db, invocation_id)
            row = db.execute(f"SELECT state,result FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone()
            if row["result"] is not None:
                if (row["state"], row["result"]) != (state, data):
                    raise AgentConflictError("invocation terminal fact conflicts")
                self._record_terminal(db, invocation_id, observed_result=_observed_result, replay=True)
                return
            db.execute(f"UPDATE {table} SET state=?,result=? WHERE invocation_id=?", (state, data, invocation_id))
            self._record_terminal(db, invocation_id, observed_result=_observed_result)

    def cancel(self, invocation_id, *, db=None):
        if db is None:
            with self.transaction() as transaction:
                return self.cancel(invocation_id, db=transaction)
        self._table(db, invocation_id)
        # The Kernel parent is the controller. Persist cancellation of the
        # logical subtree, including completed senders with active children.
        identities = db.execute("""WITH RECURSIVE subtree(invocation_id) AS (
            SELECT ? UNION SELECT m.invocation_id FROM agent_node_meta m
            JOIN subtree s ON m.parent_invocation_id=s.invocation_id)
            SELECT invocation_id FROM subtree""", (invocation_id,)).fetchall()
        for item in identities:
            table = self._table(db, item[0])
            db.execute(f"UPDATE {table} SET cancel_requested=1 WHERE invocation_id=?", (item[0],))

    def artifact(self, invocation_id, name, value, *, step=0):
        if type(name) is not str or not name or len(name) > 128:
            raise ValueError("invalid artifact name")
        if type(step) is not int or step < 0:
            raise ValueError("artifact step must be a nonnegative integer")
        data = encode(value)
        with self.transaction() as db:
            try:
                table = self._table(db, invocation_id)
            except KeyError:
                raise PermissionError("invocation no longer accepts output commits") from None
            invocation = db.execute(f"SELECT state,cancel_requested,deadline,config FROM {table} WHERE invocation_id=?", (invocation_id,)).fetchone()
            if (invocation is None or invocation["cancel_requested"] or time.time() >= invocation["deadline"]
                    or invocation["state"] not in {"staged", "submitted"}):
                raise PermissionError("invocation no longer accepts output commits")
            goal = json.loads(invocation["config"]).get("completion", {}).get("mode") == "goal"
            current = db.execute("SELECT value,created FROM agent_artifacts WHERE invocation_id=? AND name=?", (invocation_id, name)).fetchone()
            history = db.execute("SELECT version,step,value FROM agent_artifact_versions WHERE invocation_id=? AND name=? ORDER BY version DESC LIMIT 1", (invocation_id, name)).fetchone()
            if current is not None and history is None:
                # Legacy rows are made versioned only by an exact step-zero
                # replay, preserving the original value and timestamp.
                if step != 0 or current["value"] != data:
                    raise AgentConflictError("legacy artifact requires identical step-zero replay before revision")
                db.execute("INSERT INTO agent_artifact_versions VALUES(?,?,?,?,?,?)",
                           (invocation_id, name, 1, 0, data, current["created"]))
                return
            if history is not None:
                existing = db.execute("SELECT value FROM agent_artifact_versions WHERE invocation_id=? AND name=? AND step=?", (invocation_id, name, step)).fetchone()
                if existing is not None:
                    if existing[0] != data:
                        raise AgentConflictError("artifact step already has different content")
                    return
                if not goal or step <= history["step"]:
                    raise AgentConflictError("artifact revision requires a later goal step")
                version = history["version"] + 1
            else:
                if not goal and step != 0:
                    raise AgentConflictError("response artifacts require step zero")
                version = 1
            now = time.time()
            db.execute("INSERT INTO agent_artifact_versions VALUES(?,?,?,?,?,?)",
                       (invocation_id, name, version, step, data, now))
            if current is None:
                db.execute("INSERT INTO agent_artifacts VALUES(?,?,?,?)", (invocation_id, name, data, now))
            else:
                db.execute("UPDATE agent_artifacts SET value=?,created=? WHERE invocation_id=? AND name=?", (data, now, invocation_id, name))

    def artifact_history(self, invocation_id, name):
        with self.transaction(_read_only=True) as db:
            rows = db.execute("SELECT version,step,value FROM agent_artifact_versions WHERE invocation_id=? AND name=? ORDER BY version", (invocation_id, name)).fetchall()
            if rows:
                return [{"version": row["version"], "step": row["step"], "value": json.loads(row["value"])} for row in rows]
            legacy = db.execute("SELECT value FROM agent_artifacts WHERE invocation_id=? AND name=?", (invocation_id, name)).fetchone()
            return [] if legacy is None else [{"version": 1, "step": 0, "value": json.loads(legacy["value"])}]

    def artifacts(self, invocation_id):
        with self.transaction(_read_only=True) as db:
            return {row["name"]: json.loads(row["value"]) for row in db.execute(
                "SELECT name,value FROM agent_artifacts WHERE invocation_id=?", (invocation_id,))}

    def diagnostic(self, invocation_id, detail):
        with self.transaction() as db:
            db.execute("INSERT INTO agent_diagnostics VALUES(?,?,?)", (invocation_id, encode(detail), time.time()))

    def diagnostics(self, invocation_id):
        with self.transaction(_read_only=True) as db:
            return [json.loads(row[0]) for row in db.execute(
                "SELECT detail FROM agent_diagnostics WHERE invocation_id=? ORDER BY created", (invocation_id,))]
