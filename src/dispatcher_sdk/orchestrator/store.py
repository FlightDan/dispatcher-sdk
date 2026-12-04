"""SQLite transaction boundary for application-neutral orchestration state."""

from __future__ import annotations

from functools import lru_cache
import json
import math
import time
from contextvars import ContextVar
import sqlite3
from contextlib import closing, contextmanager

from ..durability import configure_sqlite_connection
from .._sqlite_admission import begin_immediate
from .._sqlite_errors import is_sqlite_contention
from ..storage_connection import connect as storage_connect
from ..content import (
    CONTENT_PREFIX,
    CONTENT_SCHEMA,
    _decode_plain_json,
    _verify_stored_content_refs,
    decode_value,
    encode_value,
)
from .contracts import (
    CommandConflict,
    CommandReceiptExpired,
    EventCursorExpired,
    HistoryExpired,
    OrchestrationError,
    RunDisposed,
    TERMINAL,
    canonical,
)


_CALLER_DEADLINES = ContextVar("orchestrator_caller_deadlines", default=())


class _CallerOrchestratorDeadlineExpired(TimeoutError):
    """The caller's deadline expired before a storage operation."""


ORCHESTRATOR_SCHEMA_VERSION = 7
SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS = (6, 7)
def _schema_marker(version: int) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS sdk_schema_meta (
 component TEXT PRIMARY KEY CHECK(component='orchestrator'),
 version INTEGER NOT NULL CHECK(typeof(version)='integer' AND version={version}));
"""


# These table definitions are shared by the supported v2 and v3 layouts.
_COMMON_SCHEMA = """
CREATE TABLE IF NOT EXISTS sdk_runs (
 run_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_run_revisions (
 run_id TEXT NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY(run_id,revision));
CREATE TABLE IF NOT EXISTS sdk_run_items (
 run_id TEXT NOT NULL, section TEXT NOT NULL, item_key TEXT NOT NULL,
 value TEXT NOT NULL, PRIMARY KEY(run_id,section,item_key));
CREATE TABLE IF NOT EXISTS sdk_run_history (
 run_id TEXT NOT NULL, section TEXT NOT NULL, item_key TEXT NOT NULL,
 revision INTEGER NOT NULL, value TEXT NOT NULL,
 PRIMARY KEY(run_id,section,item_key,revision));
CREATE TABLE IF NOT EXISTS sdk_run_links (
 previous_run_id TEXT PRIMARY KEY, next_run_id TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS sdk_commands (
 run_id TEXT NOT NULL, command_id TEXT NOT NULL, digest TEXT NOT NULL,
 response TEXT NOT NULL, PRIMARY KEY(run_id,command_id));
CREATE TABLE IF NOT EXISTS sdk_events (
 sequence INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
 revision INTEGER NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS sdk_events_run ON sdk_events(run_id,sequence);
CREATE TABLE IF NOT EXISTS sdk_executions (
 execution_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL,
 attempt INTEGER NOT NULL, generation INTEGER NOT NULL DEFAULT 0,
 command TEXT NOT NULL, idempotency_key TEXT NOT NULL UNIQUE,
 active INTEGER NOT NULL DEFAULT 0 CHECK(active IN (0,1)),
 UNIQUE(run_id,task_id,attempt));
CREATE INDEX IF NOT EXISTS sdk_executions_active ON sdk_executions(active,execution_id);
CREATE TABLE IF NOT EXISTS sdk_outbox (
 sequence INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
 command_id TEXT NOT NULL, ordinal INTEGER NOT NULL, payload TEXT NOT NULL,
 delivered INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
 last_error TEXT, last_attempt_at REAL, UNIQUE(run_id,command_id,ordinal));
CREATE INDEX IF NOT EXISTS sdk_outbox_delivery ON sdk_outbox(delivered,attempts,sequence);
CREATE TABLE IF NOT EXISTS sdk_subscriptions (
 run_id TEXT NOT NULL, name TEXT NOT NULL, cursor INTEGER NOT NULL,
 PRIMARY KEY(run_id,name));
CREATE TABLE IF NOT EXISTS sdk_recoveries (
 recovery_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, command_id TEXT NOT NULL,
 request_digest TEXT NOT NULL, source_generation INTEGER NOT NULL,
 target_generation INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN (
   'preparing','prepared','committed','activated','aborted','failed')),
 actor TEXT NOT NULL, authorization_source TEXT NOT NULL, reason TEXT NOT NULL,
 target_deployment TEXT NOT NULL, decision TEXT NOT NULL,
 application_state TEXT, owner_id TEXT NOT NULL, owner_fence INTEGER NOT NULL,
 lease_until REAL NOT NULL, waiters INTEGER NOT NULL DEFAULT 0,
 manifest TEXT NOT NULL, error TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL,
 committed_at REAL, activated_at REAL,
 UNIQUE(run_id,command_id),
 CHECK(source_generation >= 0 AND target_generation = source_generation + 1),
 CHECK(length(trim(recovery_id)) > 0 AND length(trim(run_id)) > 0),
 CHECK(length(trim(command_id)) > 0 AND length(trim(request_digest)) > 0),
 CHECK(length(trim(actor)) > 0 AND length(trim(authorization_source)) > 0),
 CHECK(length(trim(reason)) > 0 AND length(trim(target_deployment)) > 0),
 CHECK(owner_fence >= 1 AND waiters >= 0));
CREATE INDEX IF NOT EXISTS sdk_recoveries_run_status ON sdk_recoveries(run_id,status);
CREATE TABLE IF NOT EXISTS sdk_recovery_waiters (
 recovery_id TEXT NOT NULL, waiter_id TEXT NOT NULL, lease_until REAL NOT NULL,
 PRIMARY KEY(recovery_id,waiter_id));
CREATE INDEX IF NOT EXISTS sdk_recovery_waiters_expiry ON sdk_recovery_waiters(recovery_id,lease_until);
"""

# Keep the previous exact DDL available to the explicit copy-upgrade tool.
LEGACY_SCHEMA = _schema_marker(2) + _COMMON_SCHEMA
_V3_BODY = _COMMON_SCHEMA + CONTENT_SCHEMA + """
CREATE TABLE IF NOT EXISTS sdk_storage_identity (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), store_id TEXT NOT NULL,
 incarnation TEXT NOT NULL, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_retention_times (
 category TEXT NOT NULL, record_key TEXT NOT NULL, created_at REAL NOT NULL,
 PRIMARY KEY(category,record_key));
CREATE TABLE IF NOT EXISTS sdk_storage_clock (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), mutation INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_event_watermarks (
 run_id TEXT PRIMARY KEY, high_water INTEGER NOT NULL CHECK(high_water>=0),
 expired_through INTEGER NOT NULL CHECK(expired_through>=0 AND expired_through<=high_water));
CREATE TABLE IF NOT EXISTS sdk_expired_revisions (
 run_id TEXT NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY(run_id,revision));
CREATE TABLE IF NOT EXISTS sdk_disposed_runs (
 run_id TEXT PRIMARY KEY, tombstone TEXT NOT NULL, authentication TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_maintenance_receipts (
 operation_id TEXT PRIMARY KEY, plan_digest TEXT NOT NULL, result TEXT NOT NULL);
"""
SCHEMA_V3 = _schema_marker(3) + _V3_BODY
SCHEMA_V4_ADDITIONS = """
CREATE TABLE IF NOT EXISTS sdk_managed_runs (
 run_id TEXT PRIMARY KEY, request_id TEXT NOT NULL UNIQUE, spec_digest TEXT NOT NULL,
 control_state TEXT NOT NULL CHECK(control_state IN ('active','pausing','paused')),
 control_epoch INTEGER NOT NULL CHECK(control_epoch>=0),
 generation INTEGER NOT NULL CHECK(generation>=0),
 max_claims INTEGER NOT NULL CHECK(max_claims>=0),
 deadline_at REAL NOT NULL CHECK(deadline_at>0),
 created_at REAL NOT NULL, updated_at REAL NOT NULL);
CREATE INDEX IF NOT EXISTS sdk_managed_runs_state ON sdk_managed_runs(control_state,run_id);
CREATE TABLE IF NOT EXISTS sdk_managed_commands (
 run_id TEXT NOT NULL, request_id TEXT NOT NULL, digest TEXT NOT NULL,
 response TEXT NOT NULL, PRIMARY KEY(run_id,request_id));
CREATE TABLE IF NOT EXISTS sdk_managed_control_transitions (
 run_id TEXT NOT NULL, control_epoch INTEGER NOT NULL CHECK(control_epoch>=0),
 control_state TEXT NOT NULL CHECK(control_state IN ('active','pausing','paused')),
 generation INTEGER NOT NULL CHECK(generation>=0),
 drain_execution_ids TEXT NOT NULL,
 pause_mode TEXT CHECK(pause_mode IN ('drain','interrupt') OR pause_mode IS NULL),
 created_at REAL NOT NULL,
 PRIMARY KEY(run_id,control_epoch));
CREATE TABLE IF NOT EXISTS sdk_managed_revisions (
 revision_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, request_id TEXT NOT NULL,
 request_digest TEXT NOT NULL, source_generation INTEGER NOT NULL,
 target_generation INTEGER NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('preparing','prepared','committed','activated','aborted','failed')),
 plan TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
 UNIQUE(run_id,request_id));
CREATE INDEX IF NOT EXISTS sdk_managed_revisions_run ON sdk_managed_revisions(run_id,status);
CREATE TABLE IF NOT EXISTS sdk_managed_waits (
 run_id TEXT NOT NULL, parent_execution_id TEXT NOT NULL,
 child_execution_id TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('open','closed')),
 created_at REAL NOT NULL, updated_at REAL NOT NULL,
 PRIMARY KEY(run_id,parent_execution_id,child_execution_id));
CREATE INDEX IF NOT EXISTS sdk_managed_waits_child ON sdk_managed_waits(run_id,child_execution_id,state);
CREATE TABLE IF NOT EXISTS sdk_managed_budget_entries (
 run_id TEXT NOT NULL, entry_id TEXT NOT NULL, kind TEXT NOT NULL,
 amount INTEGER NOT NULL CHECK(amount>=0), evidence TEXT NOT NULL,
 created_at REAL NOT NULL, PRIMARY KEY(run_id,entry_id));
CREATE TABLE IF NOT EXISTS sdk_managed_settlements (
 run_id TEXT NOT NULL, execution_id TEXT NOT NULL, generation INTEGER NOT NULL,
 phase TEXT NOT NULL CHECK(phase IN ('candidate','cleanup_required','sealed','delivered')),
 candidate TEXT, error TEXT, cleanup_evidence TEXT, created_at REAL NOT NULL,
 updated_at REAL NOT NULL, PRIMARY KEY(run_id,execution_id,generation));
CREATE TABLE IF NOT EXISTS sdk_managed_cleanup_obligations (
 run_id TEXT NOT NULL, control_epoch INTEGER NOT NULL CHECK(control_epoch>=0),
 execution_id TEXT NOT NULL, generation INTEGER NOT NULL CHECK(generation>=0),
 state TEXT NOT NULL CHECK(state IN ('pending','confirmed')),
 evidence TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL,
 PRIMARY KEY(run_id,control_epoch,execution_id));
CREATE INDEX IF NOT EXISTS sdk_managed_cleanup_pending
 ON sdk_managed_cleanup_obligations(run_id,state,control_epoch,execution_id);
"""
SCHEMA_V4_INSTALL = _schema_marker(4) + SCHEMA_V4_ADDITIONS
SCHEMA_V4 = _schema_marker(4) + _V3_BODY + SCHEMA_V4_ADDITIONS
# Stream pointers are also the durable direct-JSON mode marker for a Run.
# Retention must keep at least one pointer while its Run and current state exist;
# historical read availability still depends on retaining the relevant pointer
# and the host-retained projection store. Run disposal may remove all pointers.
SCHEMA_V5_ADDITIONS = """
CREATE TABLE IF NOT EXISTS sdk_dispatch_permits (
 sequence INTEGER PRIMARY KEY, run_id TEXT NOT NULL, execution_id TEXT NOT NULL,
 generation INTEGER NOT NULL, control_epoch INTEGER NOT NULL, kernel_store_id TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('in_flight','unknown','accepted')),
 created_at REAL NOT NULL, updated_at REAL NOT NULL);
CREATE INDEX IF NOT EXISTS sdk_dispatch_permits_run_state
 ON sdk_dispatch_permits(run_id,state,sequence);
CREATE TABLE IF NOT EXISTS sdk_control_operations (
 operation_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, kind TEXT NOT NULL,
 source_revision INTEGER NOT NULL, source_epoch INTEGER NOT NULL,
 generation INTEGER NOT NULL, max_claims INTEGER NOT NULL, deadline_at REAL NOT NULL,
 orchestrator_store_id TEXT NOT NULL,
 orchestrator_incarnation TEXT NOT NULL, kernel_store_id TEXT NOT NULL,
 authorized_principal TEXT NOT NULL, delegation_id TEXT,
 phase TEXT NOT NULL CHECK(phase IN ('preparing','prepared')),
 kernel_receipt TEXT, kernel_pause_receipt TEXT, orchestrator_pause_receipt TEXT, prepared_evidence TEXT,
 error TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL);
CREATE INDEX IF NOT EXISTS sdk_control_operations_run
 ON sdk_control_operations(run_id,phase);
CREATE TABLE IF NOT EXISTS sdk_control_capture_pages (
 operation_id TEXT NOT NULL, round_id INTEGER NOT NULL, page INTEGER NOT NULL, receipt TEXT NOT NULL,
 PRIMARY KEY(operation_id,round_id,page));
CREATE TABLE IF NOT EXISTS sdk_control_capture_rounds (
 operation_id TEXT NOT NULL, round_id INTEGER NOT NULL, max_items INTEGER NOT NULL,
 PRIMARY KEY(operation_id,round_id));
CREATE TABLE IF NOT EXISTS sdk_control_delegations (
 delegation_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, action TEXT NOT NULL,
 principal TEXT NOT NULL, granted_by TEXT NOT NULL, expires_at REAL NOT NULL,
 revoked_at REAL, revoked_by TEXT, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_control_authority_clock (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), observed_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_revision_decisions (
 operation_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, request_id TEXT NOT NULL,
 source_revision INTEGER NOT NULL, source_epoch INTEGER NOT NULL,
 source_generation INTEGER NOT NULL, target_generation INTEGER NOT NULL,
 deployment TEXT NOT NULL, migration_version TEXT NOT NULL, application_projection_version TEXT NOT NULL,
 source_application_state TEXT NOT NULL, target_application_state TEXT NOT NULL,
 decision TEXT NOT NULL, authorized_principal TEXT NOT NULL, delegation_id TEXT,
 kernel_install_receipt TEXT, orchestrator_install_receipt TEXT,
 created_at REAL NOT NULL, UNIQUE(run_id,request_id));
CREATE TABLE IF NOT EXISTS sdk_legacy_adoptions (
 operation_id TEXT PRIMARY KEY, run_id TEXT NOT NULL UNIQUE, source_revision INTEGER NOT NULL,
 immutable_evidence TEXT NOT NULL, phase TEXT NOT NULL CHECK(phase IN ('staging','paused')),
 created_at REAL NOT NULL, updated_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_legacy_adoption_pages (
 operation_id TEXT NOT NULL, page_seq INTEGER NOT NULL, manifest TEXT NOT NULL,
 kernel_receipt TEXT, PRIMARY KEY(operation_id,page_seq));
CREATE TABLE IF NOT EXISTS sdk_revision_content_pages (
 operation_id TEXT NOT NULL, content_kind TEXT NOT NULL, page_seq INTEGER NOT NULL,
 page TEXT NOT NULL, kernel_receipt TEXT,
 PRIMARY KEY(operation_id,content_kind,page_seq));
CREATE TABLE IF NOT EXISTS sdk_control_lease_fences (
 run_id TEXT PRIMARY KEY, fence INTEGER NOT NULL, lease_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_revision_activations (
 operation_id TEXT PRIMARY KEY, decision_id TEXT NOT NULL UNIQUE,
 envelope TEXT NOT NULL, kernel_receipt TEXT, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_revision_resumes (
 operation_id TEXT PRIMARY KEY, decision_id TEXT NOT NULL UNIQUE,
 envelope TEXT NOT NULL, kernel_receipt TEXT, orchestrator_receipt TEXT, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_cancellation_fences (
 operation_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, generation INTEGER NOT NULL,
 kernel_store_id TEXT NOT NULL, orchestrator_store_id TEXT NOT NULL, orchestrator_incarnation TEXT NOT NULL,
 kernel_epoch INTEGER NOT NULL, kernel_receipt TEXT, orchestrator_receipt TEXT, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_cancellation_actions (
 operation_id TEXT PRIMARY KEY, fence_operation_id TEXT NOT NULL, request TEXT NOT NULL,
 receipt TEXT NOT NULL, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_streamed_projection_pointers (
 run_id TEXT NOT NULL, revision INTEGER NOT NULL, pointer TEXT NOT NULL,
 PRIMARY KEY(run_id,revision));
CREATE TABLE IF NOT EXISTS sdk_revision_budget_policies (
 operation_id TEXT PRIMARY KEY, policy TEXT NOT NULL, kernel_receipt TEXT NOT NULL);
"""
SCHEMA_V5 = _schema_marker(5) + _V3_BODY + SCHEMA_V4_ADDITIONS + SCHEMA_V5_ADDITIONS
SCHEMA_V6_ADDITIONS = """
CREATE TABLE IF NOT EXISTS sdk_control_lease_takeovers (
 takeover_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, new_fence INTEGER NOT NULL,
 claim TEXT NOT NULL, kernel_receipt TEXT, resolution TEXT, created_at REAL NOT NULL);
CREATE INDEX IF NOT EXISTS sdk_control_lease_takeovers_operation ON sdk_control_lease_takeovers(operation_id,new_fence);
CREATE TABLE IF NOT EXISTS sdk_external_projection_requirements (
 operation_id TEXT PRIMARY KEY, manifest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sdk_external_projection_receipts (
 operation_id TEXT NOT NULL, participant_id TEXT NOT NULL, scope_id TEXT NOT NULL,
 receipt TEXT NOT NULL, PRIMARY KEY(operation_id,participant_id,scope_id));
"""
SCHEMA_V6 = _schema_marker(6) + _V3_BODY + SCHEMA_V4_ADDITIONS + SCHEMA_V5_ADDITIONS + SCHEMA_V6_ADDITIONS
SCHEMA = _schema_marker(7) + _V3_BODY + SCHEMA_V4_ADDITIONS + SCHEMA_V5_ADDITIONS + SCHEMA_V6_ADDITIONS


def install_v7(connection):
    """Install v7 on a validated private v6 store in the caller's transaction."""
    if tuple(connection.execute("SELECT component,version FROM sdk_schema_meta").fetchone() or ()) != ("orchestrator", 6):
        raise OrchestrationError("v7 upgrade requires orchestration schema v6")
    connection.execute("DROP TABLE sdk_schema_meta")
    execute_schema(connection, _schema_marker(7))
    connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',7)")
    initialize_storage_tracking(connection)


def install_v6(connection):
    """Install v6 on a validated private v5 copy in the caller's transaction."""
    if tuple(connection.execute("SELECT component,version FROM sdk_schema_meta").fetchone() or ()) != ("orchestrator", 5):
        raise OrchestrationError("v6 upgrade requires orchestration schema v5")
    connection.execute("DROP TABLE sdk_schema_meta")
    execute_schema(connection, _schema_marker(6) + SCHEMA_V6_ADDITIONS)
    connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',6)")
    initialize_storage_tracking(connection)



def install_v5(connection):
    """Install v5 on a validated private v4 copy within the caller's transaction."""
    if tuple(connection.execute("SELECT component,version FROM sdk_schema_meta").fetchone() or ()) != ("orchestrator", 4):
        raise OrchestrationError("v5 upgrade requires orchestration schema v4")
    connection.execute("DROP TABLE sdk_schema_meta")
    execute_schema(connection, _schema_marker(5) + SCHEMA_V5_ADDITIONS)
    connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',5)")
    initialize_storage_tracking(connection)


def execute_schema(connection, script):
    """Execute our fixed DDL without executescript's implicit transaction commit."""
    statement = ""
    for fragment in script.split(";"):
        statement += fragment + ";"
        if sqlite3.complete_statement(statement):
            if statement.strip("; \n\t"):
                connection.execute(statement)
            statement = ""
    if statement.strip("; \n\t"):
        raise ValueError("incomplete SDK schema statement")


def initialize_storage_tracking(connection):
    """Install change tracking after all component-owned sdk tables exist."""
    tables = [row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name GLOB 'sdk_*' "
        "AND name != 'sdk_storage_clock'")]
    for table in tables:
        for action in ("INSERT", "UPDATE", "DELETE"):
            # Table names originate in the fixed SDK DDL, never an application.
            if not table.replace("_", "").isalnum():
                raise OrchestrationError("invalid SDK table name")
            connection.execute(
                f'CREATE TRIGGER IF NOT EXISTS "{table}_track_{action.lower()}" '
                f'AFTER {action} ON "{table}" BEGIN '
                'UPDATE sdk_storage_clock SET mutation=mutation+1 WHERE singleton=1; END')


@lru_cache(maxsize=4)
def _expected_orchestrator_schema_objects(version: int = ORCHESTRATOR_SCHEMA_VERSION):
    from .notifications import NotificationsMixin
    from .results import ResultsMixin

    if version not in SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS:
        raise ValueError(f"unsupported orchestration schema version: {version}")
    schema_sql = SCHEMA_V6 if version == 6 else SCHEMA
    reference = sqlite3.connect(":memory:")
    try:
        execute_schema(reference, schema_sql)
        ResultsMixin._init_results(type("_Ref", (), {"max_result_deliveries": 5})(), reference)
        NotificationsMixin._init_notifications(reference)
        initialize_storage_tracking(reference)
        return StoreMixin._schema_objects(reference)
    finally:
        reference.close()


class StoreMixin:
    def _failpoint(self, name):
        return None

    @contextmanager
    def _caller_control_deadline(self, deadline):
        if type(deadline) not in (int, float) or not math.isfinite(deadline):
            raise ValueError("caller control deadline must be finite")
        token = _CALLER_DEADLINES.set((*_CALLER_DEADLINES.get(), (self, deadline)))
        try:
            yield
        finally:
            _CALLER_DEADLINES.reset(token)

    def _caller_deadline(self):
        deadlines = [deadline for store, deadline in _CALLER_DEADLINES.get() if store is self]
        return min(deadlines) if deadlines else None

    @staticmethod
    def _check_caller_deadline(deadline):
        if deadline is not None and time.monotonic() >= deadline:
            raise _CallerOrchestratorDeadlineExpired("Orchestrator caller deadline elapsed")

    def _connect(self, *, configure=True):
        deadline = self._caller_deadline()
        self._check_caller_deadline(deadline)
        connection = storage_connect(self.db_path, timeout=30 if deadline is None else 0)
        try:
            connection.row_factory = sqlite3.Row
            if configure:
                options = {} if deadline is None else {"timeout_seconds": max(.000001, deadline-time.monotonic())}
                try:
                    self._check_caller_deadline(deadline)
                    configure_sqlite_connection(connection, self.db_path, durability=self.durability, **options)
                except sqlite3.OperationalError as error:
                    if is_sqlite_contention(error):
                        self._check_caller_deadline(deadline)
                    raise
            if deadline is not None:
                self._check_caller_deadline(deadline)
                connection.execute("PRAGMA busy_timeout=0")
        except BaseException:
            connection.close()
            raise
        return connection

    def _initialize_store(self):
        pool = getattr(self, "_pool", None)
        use_pool = pool is not None and self._caller_deadline() is None
        conn_ctx = pool.writer(configure=False) if use_pool else closing(self._connect(configure=False))
        with conn_ctx as connection:
            try:
                def _create_tables() -> None:
                    connection.execute("BEGIN IMMEDIATE")
                    if not self._validate_existing_store(connection):
                        execute_schema(connection, SCHEMA)
                        self._init_results(connection)
                        self._init_notifications(connection)
                        initialize_storage_tracking(connection)
                        connection.execute("INSERT INTO sdk_storage_clock VALUES(1,0)")
                        connection.execute("INSERT INTO sdk_schema_meta VALUES('orchestrator',?)",
                                           (ORCHESTRATOR_SCHEMA_VERSION,))
                        import time
                        import uuid
                        connection.execute("INSERT INTO sdk_storage_identity VALUES(1,?,?,?)",
                                           (uuid.uuid4().hex, uuid.uuid4().hex, time.time()))
                        self._store_schema_version = ORCHESTRATOR_SCHEMA_VERSION
                    connection.commit()

                # Do not change the persistent WAL setting on an unsupported store.
                connection.execute("BEGIN")
                any_tables = connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is not None
                already_valid = self._validate_existing_store(connection)
                connection.rollback()
                if not any_tables:
                    connection.execute("PRAGMA synchronous = 0")
                    row = connection.execute("PRAGMA auto_vacuum").fetchone()
                    if row is not None and int(row[0]) == 0:
                        connection.execute("PRAGMA auto_vacuum = INCREMENTAL")
                    try:
                        _create_tables()
                    except BaseException:
                        if connection.in_transaction:
                            connection.rollback()
                        connection.execute(f"PRAGMA synchronous = {2 if self.durability == 'full' else 1}")
                        raise
                    configure_sqlite_connection(connection, self.db_path, durability=self.durability)
                    return
                configure_sqlite_connection(connection, self.db_path, durability=self.durability)
                if already_valid:
                    return
                if self.durability == "full":
                    connection.execute("PRAGMA synchronous = 1")
                _create_tables()
                if self.durability == "full":
                    connection.execute("PRAGMA synchronous = 2")
                    row = connection.execute("PRAGMA synchronous").fetchone()
                    if row is None or int(row[0]) != 2:
                        raise RuntimeError(f"SQLite refused synchronous=2: {None if row is None else row[0]!r}")
            except BaseException:
                if connection.in_transaction:
                    connection.rollback()
                raise

    def _validate_existing_store(self, connection):
        tables = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name GLOB 'sdk_*'")}
        if not tables:
            return False
        if "sdk_schema_meta" not in tables:
            raise OrchestrationError(
                "unsupported unversioned orchestration store; preserve the old database "
                "and deployment, or use an explicit copy upgrade")
        marker = connection.execute("SELECT component,version FROM sdk_schema_meta").fetchall()
        if (len(marker) != 1 or marker[0][0] != "orchestrator"
                or marker[0][1] not in SUPPORTED_ORCHESTRATOR_SCHEMA_VERSIONS):
            raise OrchestrationError("unsupported orchestration schema version; use an explicit copy upgrade")
        version = int(marker[0][1])
        from .notifications import NotificationsMixin
        from .results import ResultsMixin, _integer

        cls = type(self)
        inst_dict = getattr(self, "__dict__", {})
        if (
            "_init_results" not in inst_dict
            and "_init_notifications" not in inst_dict
            and getattr(cls, "_init_results", None) is ResultsMixin._init_results
            and getattr(cls, "_init_notifications", None) is NotificationsMixin._init_notifications
        ):
            _integer(getattr(self, "max_result_deliveries", 5), "max_result_deliveries")
            expected = _expected_orchestrator_schema_objects(version)
        else:
            schema_sql = SCHEMA_V6 if version == 6 else SCHEMA
            reference = sqlite3.connect(":memory:")
            try:
                execute_schema(reference, schema_sql)
                self._init_results(reference)
                self._init_notifications(reference)
                initialize_storage_tracking(reference)
                expected = self._schema_objects(reference)
            finally:
                reference.close()
        if self._schema_objects(connection) != expected:
            raise OrchestrationError("orchestration schema differs from its declared version")
        identity = connection.execute(
            "SELECT store_id,incarnation FROM sdk_storage_identity WHERE singleton=1").fetchone()
        clock = connection.execute("SELECT mutation FROM sdk_storage_clock WHERE singleton=1").fetchone()
        if (identity is None or any(type(value) is not str or not value for value in identity)
                or clock is None or type(clock[0]) is not int or clock[0] < 0):
            raise OrchestrationError("orchestration storage identity or mutation clock is missing or damaged")
        self._store_schema_version = version
        return True

    def _allow_content_chunks(self) -> bool:
        return getattr(self, "_store_schema_version", ORCHESTRATOR_SCHEMA_VERSION) >= 7

    @staticmethod
    def _schema_objects(connection):
        # Both sides are SQLite's own stored DDL generated from the same fixed
        # schema. Preserve quoted literals: case/space changes inside a CHECK
        # expression can change which persisted values it accepts.
        return {(row[0], row[1]): row[2]
                for row in connection.execute(
                    "SELECT type,name,sql FROM sqlite_master WHERE (name GLOB 'sdk_*' OR tbl_name GLOB 'sdk_*') AND sql IS NOT NULL")}

    @contextmanager
    def _readonly(self):
        pool = getattr(self, "_pool", None)
        deadline = self._caller_deadline()
        self._check_caller_deadline(deadline)
        if pool is None:
            connection = self._connect()
            try:
                connection.execute("BEGIN")
                yield connection
            finally:
                if connection.in_transaction:
                    connection.rollback()
                connection.close()
            return
        with pool.reader(
            busy_timeout_ms=0 if deadline is not None else None,
            participant_timeout=0.0,
        ) as connection:
            already_in_tx = connection.in_transaction
            if not already_in_tx:
                if deadline is not None:
                    while True:
                        self._check_caller_deadline(deadline)
                        try:
                            connection.execute("BEGIN")
                            connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
                            break
                        except sqlite3.OperationalError as error:
                            if connection.in_transaction:
                                connection.rollback()
                            if not is_sqlite_contention(error):
                                raise
                            self._check_caller_deadline(deadline)
                            time.sleep(min(.005, max(0, deadline - time.monotonic())))
                else:
                    connection.execute("BEGIN")
            try:
                yield connection
            finally:
                if not already_in_tx and connection.in_transaction:
                    connection.rollback()

    @contextmanager
    def _transaction(self, *, boundary: bool = False):
        deadline = self._caller_deadline()
        pool = getattr(self, "_pool", None)

        def run_tx(connection):
            def admission(operation, *, committing=False):
                while True:
                    self._check_caller_deadline(deadline)
                    try:
                        return operation()
                    except sqlite3.OperationalError as error:
                        code = getattr(error, "sqlite_errorcode", None)
                        busy = ((code & 255) == 5 if isinstance(code, int)
                                else code is None and str(error).lower() == "database is locked")
                        if (deadline is None or not is_sqlite_contention(error)
                                or committing and (not busy or not connection.in_transaction)):
                            raise
                        self._check_caller_deadline(deadline)
                        time.sleep(min(.005, max(0, deadline - time.monotonic())))
            try:
                if deadline is None:
                    begin_immediate(connection)
                else:
                    admission(lambda: connection.execute("BEGIN IMMEDIATE"))
                yield connection
                self._failpoint("before_commit")
                admission(connection.commit, committing=True)
                self._orch_tx_seq = getattr(self, "_orch_tx_seq", 0) + 1
            except BaseException:
                if connection.in_transaction:
                    connection.rollback()
                raise

        if pool is None:
            connection = self._connect()
            try:
                yield from run_tx(connection)
            finally:
                connection.close()
            return

        self._check_caller_deadline(deadline)
        p_timeout = 30.0 if deadline is None else max(0.0, deadline - time.monotonic())
        with pool.writer(
            busy_timeout_ms=0 if deadline is not None else 30000,
            participant_timeout=p_timeout,
            lock_deadline=deadline,
            lock_expired_factory=lambda: _CallerOrchestratorDeadlineExpired("Orchestrator caller deadline elapsed"),
        ) as connection:
            yield from run_tx(connection)
            if boundary and self.durability == "tiered" and not connection.in_transaction:
                pool.sync_boundary()

    @staticmethod
    def _assert_not_disposed(connection, run_id):
        if connection.execute("SELECT 1 FROM sdk_disposed_runs WHERE run_id=?", (run_id,)).fetchone():
            raise RunDisposed(f"Run {run_id} has been permanently disposed")

    @staticmethod
    def _require_run(connection, run_id):
        StoreMixin._assert_not_disposed(connection, run_id)
        row = connection.execute("SELECT revision FROM sdk_runs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise OrchestrationError("unknown run")
        return row[0]

    @staticmethod
    def _inflate(connection, run_id, revision, rows):
        state = {"run_id": run_id, "revision": revision, "generation": 0,
                 "tasks": {}, "waits": {}, "signals": {}}
        attempts = []
        for row in rows:
            if row[0] == "root" and row[1] == "application_state" and isinstance(row[2], str) and row[2].startswith("sdk-projection-stream-v1:"):
                raise OrchestrationError("streamed application state requires iter_installed_application_projection")
            section, key, value = row[0], row[1], decode_value(connection, row[2])
            if section == "root":
                state[key] = value
            elif section == "task":
                state["tasks"][key] = {**value, "attempts": []}
            elif section == "attempt":
                task_id, index = json.loads(key)
                attempts.append((task_id, index, value))
            elif section in {"waits", "signals"}:
                state[section][key] = value
            else:
                raise OrchestrationError("unknown stored Run item")
        for task_id, index, value in sorted(attempts, key=lambda item: (item[0], item[1])):
            task = state["tasks"].get(task_id)
            if task is None or index != len(task["attempts"]):
                raise OrchestrationError("stored attempt history is incomplete")
            # Historical attempts belong to the original generation unless
            # they explicitly carry the field.  Never infer a new generation
            # from the current Run view during a reopen.
            value.setdefault("generation", 0)
            task["attempts"].append(value)
        return state

    @classmethod
    def _load(cls, connection, run_id):
        revision = cls._require_run(connection, run_id)
        rows = connection.execute(
            "SELECT section,item_key,value FROM sdk_run_items WHERE run_id=?", (run_id,)).fetchall()
        return cls._inflate(connection, run_id, revision, rows)

    @classmethod
    def _load_header(cls, connection, run_id):
        revision = cls._require_run(connection, run_id)
        rows = connection.execute(
            "SELECT item_key,value FROM sdk_run_items WHERE run_id=? AND section='root' "
            "AND item_key NOT IN ('application_state','input','definition')",
            (run_id,),
        ).fetchall()
        state = {"run_id": run_id, "revision": revision, "generation": 0,
                 "tasks": {}, "waits": {}, "signals": {}}
        for row in rows:
            state[row[0]] = decode_value(connection, row[1])
        return state

    @classmethod
    def _load_for_apply(
        cls,
        connection,
        run_id,
        revision,
        *,
        operations,
        replace_application_state: bool,
    ):
        """Load only items needed for reducer validation inside BEGIN IMMEDIATE.

        Unchanged ``input``, ``definition``, ``application_state``, untouched
        waits/signals/tasks, and historical attempts are deferred and materialized
        after commit to minimize write-lock duration and redundant decoding.
        """
        rows = connection.execute(
            "SELECT section,item_key,value FROM sdk_run_items WHERE run_id=?",
            (run_id,),
        ).fetchall()
        op_kinds = {op["kind"] for op in operations}
        load_waits = bool(op_kinds & {"wait", "release_wait", "finish"})
        load_signals = "signal" in op_kinds
        load_tasks = bool(
            op_kinds
            & {
                "add_task",
                "set_dependencies",
                "dispatch",
                "new_attempt",
                "cancel",
                "finish",
                "watch_task",
            }
        )
        state = {
            "run_id": run_id,
            "revision": revision,
            "generation": 0,
            "tasks": {},
            "waits": {},
            "signals": {},
        }
        deferred = {
            "root": {},
            "waits": {},
            "signals": {},
            "task": {},
            "attempt": [],
        }
        raw_tasks: dict[str, str] = {}
        raw_attempts_by_task: dict[str, list[tuple[int, str]]] = {}

        for row in rows:
            section, key, raw = row[0], row[1], row[2]
            if (
                section == "root"
                and key == "application_state"
                and isinstance(raw, str)
                and raw.startswith("sdk-projection-stream-v1:")
            ):
                raise OrchestrationError(
                    "streamed application state requires iter_installed_application_projection"
                )
            if section == "root":
                if key == "application_state" and replace_application_state:
                    if isinstance(raw, str) and raw.startswith(CONTENT_PREFIX):
                        _verify_stored_content_refs(connection, raw)
                elif key in {"application_state", "input", "definition"}:
                    if isinstance(raw, str) and raw.startswith(CONTENT_PREFIX):
                        _verify_stored_content_refs(connection, raw)
                    deferred["root"][key] = raw
                else:
                    state[key] = decode_value(connection, raw)
            elif section == "task":
                raw_tasks[key] = raw
            elif section == "attempt":
                task_id, index = json.loads(key)
                raw_attempts_by_task.setdefault(task_id, []).append((index, raw))
            elif section == "waits":
                if load_waits:
                    state["waits"][key] = decode_value(connection, raw)
                else:
                    deferred["waits"][key] = raw
            elif section == "signals":
                if load_signals:
                    state["signals"][key] = decode_value(connection, raw)
                else:
                    deferred["signals"][key] = raw
            else:
                raise OrchestrationError("unknown stored Run item")

        # Validate attempt continuity before any mutation.
        sorted_attempts: dict[str, list[tuple[int, str]]] = {}
        for task_id, items in raw_attempts_by_task.items():
            if task_id not in raw_tasks:
                raise OrchestrationError("stored attempt history is incomplete")
            items.sort(key=lambda item: item[0])
            for expected_idx, (actual_idx, _) in enumerate(items):
                if actual_idx != expected_idx:
                    raise OrchestrationError("stored attempt history is incomplete")
            sorted_attempts[task_id] = items

        if not load_tasks:
            for tid, raw in raw_tasks.items():
                deferred["task"][tid] = (raw, len(sorted_attempts.get(tid, ())))
            for tid, items in sorted_attempts.items():
                for idx, raw in items:
                    deferred["attempt"].append((tid, idx, raw))
            return state, deferred

        for tid, raw in raw_tasks.items():
            task_meta = decode_value(connection, raw)
            count = len(sorted_attempts.get(tid, ()))
            state["tasks"][tid] = {**task_meta, "attempts": [None] * count}

        if "finish" in op_kinds:
            needed_latest: set[str] = set(state["tasks"])
        else:
            needed_latest = set()
            for op in operations:
                kind = op["kind"]
                if kind in {"set_dependencies", "new_attempt", "dispatch", "cancel", "watch_task"}:
                    tid = op["task_id"]
                    needed_latest.add(tid)
                    if kind == "dispatch" and tid in state["tasks"]:
                        needed_latest.update(state["tasks"][tid]["dependencies"])
                if kind in {"add_task", "set_dependencies"} and isinstance(op.get("dependencies"), list):
                    for dep in op["dependencies"]:
                        if type(dep) is str:
                            needed_latest.add(dep)

        for tid, items in sorted_attempts.items():
            last_idx = len(items) - 1
            for idx, raw in items:
                if idx == last_idx and tid in needed_latest:
                    val = decode_value(connection, raw)
                    val.setdefault("generation", 0)
                    state["tasks"][tid]["attempts"][idx] = val
                else:
                    deferred["attempt"].append((tid, idx, raw))
        return state, deferred

    def _materialize_deferred(self, state, deferred) -> None:
        """Populate deferred unchanged items into ``state`` after write commit."""
        has_codec = any(
            isinstance(raw, str) and raw.startswith(CONTENT_PREFIX)
            for raw in deferred["root"].values()
        )
        if not has_codec:
            for bucket in (deferred["waits"].values(), deferred["signals"].values()):
                if any(isinstance(raw, str) and raw.startswith(CONTENT_PREFIX) for raw in bucket):
                    has_codec = True
                    break
        if not has_codec:
            if any(isinstance(raw, str) and raw.startswith(CONTENT_PREFIX) for raw, _ in deferred["task"].values()):
                has_codec = True
        if not has_codec:
            if any(isinstance(raw, str) and raw.startswith(CONTENT_PREFIX) for _, _, raw in deferred["attempt"]):
                has_codec = True

        def decode_item(conn, raw):
            if conn is None or not (isinstance(raw, str) and raw.startswith(CONTENT_PREFIX)):
                return _decode_plain_json(raw)
            return decode_value(conn, raw)

        def fill(conn):
            for key, raw in deferred["root"].items():
                if key not in state:
                    state[key] = decode_item(conn, raw)
            for key, raw in deferred["waits"].items():
                state["waits"][key] = decode_item(conn, raw)
            for key, raw in deferred["signals"].items():
                state["signals"][key] = decode_item(conn, raw)
            for tid, (raw, count) in deferred["task"].items():
                task_meta = decode_item(conn, raw)
                state["tasks"][tid] = {**task_meta, "attempts": [None] * count}
            for tid, idx, raw in deferred["attempt"]:
                val = decode_item(conn, raw)
                val.setdefault("generation", 0)
                state["tasks"][tid]["attempts"][idx] = val

        if has_codec:
            with self._readonly() as connection:
                fill(connection)
        else:
            fill(None)

    @classmethod
    def _load_at(cls, connection, run_id, revision):
        cls._assert_not_disposed(connection, run_id)
        if connection.execute("SELECT 1 FROM sdk_run_revisions WHERE run_id=? AND revision=?",
                              (run_id, revision)).fetchone() is None:
            if connection.execute("SELECT 1 FROM sdk_expired_revisions WHERE run_id=? AND revision=?",
                                  (run_id, revision)).fetchone():
                raise HistoryExpired(f"Run revision {revision} for {run_id} expired")
            raise OrchestrationError("unknown historical Run revision")
        rows = connection.execute(
            "SELECT h.section,h.item_key,h.value FROM sdk_run_history h JOIN "
            "(SELECT section,item_key,MAX(revision) AS revision FROM sdk_run_history "
            "WHERE run_id=? AND revision<=? GROUP BY section,item_key) last "
            "ON h.section=last.section AND h.item_key=last.item_key AND h.revision=last.revision "
            "WHERE h.run_id=?", (run_id, revision, run_id)).fetchall()
        return cls._inflate(connection, run_id, revision, rows)

    @staticmethod
    def _event_high_water(connection, run_id, cursor=None):
        row = connection.execute(
            "SELECT high_water,expired_through FROM sdk_event_watermarks WHERE run_id=?", (run_id,)
        ).fetchone()
        if row is None:
            raise OrchestrationError("Run event watermark is missing")
        if cursor is not None and cursor < row[1]:
            raise EventCursorExpired(run_id, cursor, row[1])
        return row[0]

    @classmethod
    def _receipt(cls, connection, response):
        ref = json.loads(response)
        return cls._load_at(connection, ref["run_id"], ref["revision"])

    @staticmethod
    def _write_receipt(connection, run_id, command_id, fingerprint, state):
        connection.execute("INSERT INTO sdk_commands VALUES(?,?,?,?)",
                           (run_id, command_id, fingerprint,
                            canonical({"run_id": state["run_id"], "revision": state["revision"]})))

    @classmethod
    def _replay(cls, connection, run_id, command_id, fingerprint):
        cls._assert_not_disposed(connection, run_id)
        row = connection.execute(
            "SELECT digest,response FROM sdk_commands WHERE run_id=? AND command_id=?",
            (run_id, command_id)).fetchone()
        if row is None:
            if connection.execute(
                "SELECT 1 FROM sdk_retention_times WHERE category='expired_command' AND record_key=?",
                (canonical([run_id, command_id]),),
            ).fetchone() is not None:
                raise CommandReceiptExpired(run_id, command_id)
            return None
        if row["digest"] != fingerprint:
            raise CommandConflict("command identity already has different content")
        return cls._receipt(connection, row["response"])

    def _event(self, connection, state, kind, payload):
        if isinstance(payload, dict):
            payload = dict(payload)
            payload.setdefault("generation", int(state.get("generation", 0)))
        cursor = connection.execute(
            "INSERT INTO sdk_events(run_id,revision,kind,payload) VALUES(?,?,?,?)",
            (
                state["run_id"],
                state["revision"],
                kind,
                encode_value(connection, payload, allow_chunks=self._allow_content_chunks()),
            ),
        )
        connection.execute(
            "INSERT INTO sdk_retention_times VALUES('event',?,(julianday('now')-2440587.5)*86400.0)",
            (str(cursor.lastrowid),))
        connection.execute(
            "INSERT INTO sdk_event_watermarks VALUES(?,?,0) ON CONFLICT(run_id) "
            "DO UPDATE SET high_water=excluded.high_water", (state["run_id"], cursor.lastrowid))

    @staticmethod
    def _item_values(state, changes=None, *, _skip_unchanged_roots=False):
        if changes is None:
            for key, value in state.items():
                if key not in {"run_id", "revision", "tasks", "waits", "signals"}:
                    yield "root", key, value
            changes = {(section, key) for section in ("waits", "signals") for key in state[section]}
            for task_id, task in state["tasks"].items():
                changes.add(("task", task_id))
                changes.update(("attempt", canonical([task_id, index]))
                               for index in range(len(task["attempts"])))
        else:
            for key, value in state.items():
                if key in {"run_id", "revision", "tasks", "waits", "signals"}:
                    continue
                if _skip_unchanged_roots and key in {"input", "definition", "application_state"} and ("root", key) not in changes:
                    continue
                yield "root", key, value
        for section, key in sorted(changes):
            if section == "root":
                continue
            if section == "task":
                yield section, key, {k: v for k, v in state["tasks"][key].items() if k != "attempts"}
            elif section == "attempt":
                task_id, index = json.loads(key)
                yield section, key, state["tasks"][task_id]["attempts"][index]
            else:
                yield section, key, state[section][key]

    def _save(self, connection, state, *, changes=None, _skip_unchanged_roots=False):
        connection.execute("UPDATE sdk_runs SET revision=?,state=? WHERE run_id=?",
                           (state["revision"], state["state"], state["run_id"]))
        connection.execute("INSERT INTO sdk_run_revisions VALUES(?,?)",
                           (state["run_id"], state["revision"]))
        connection.execute(
            "INSERT INTO sdk_retention_times VALUES('revision',?,(julianday('now')-2440587.5)*86400.0)",
            (canonical([state["run_id"], state["revision"]]),))
        allow_chunks = self._allow_content_chunks()
        for section, key, value in self._item_values(state, changes, _skip_unchanged_roots=_skip_unchanged_roots):
            if section == "root" and key == "application_state":
                streamed = connection.execute(
                    "SELECT i.value FROM sdk_run_items i WHERE i.run_id=? AND i.section='root' "
                    "AND i.item_key='application_state' AND EXISTS (SELECT 1 FROM sdk_streamed_projection_pointers p "
                    "WHERE p.run_id=i.run_id) AND substr(i.value,1,?) != ?",
                    (state["run_id"], len("sdk-content-v1:"), "sdk-content-v1:"),
                ).fetchone()
                if streamed is not None:
                    # Preserve the installed exact bytes and historical pointer. Ordinary
                    # reducers may carry this value forward. A changed value gets a new
                    # direct JSON history row, so the prior pointer remains historical.
                    try:
                        new_value = canonical(value)
                        unchanged = canonical(json.loads(streamed[0])) == new_value
                    except (TypeError, ValueError, RecursionError) as error:
                        raise OrchestrationError("installed streamed application state is invalid") from error
                    if unchanged:
                        continue
                    if len(new_value.encode("utf-8")) > 64 * 1024 * 1024:
                        raise OrchestrationError("application state exceeds the streamed projection limit")
                    from .projection_json import _Validator, ProjectionJSONError
                    try:
                        validator = _Validator(64)
                        validator.feed(new_value)
                        validator.finish()
                    except ProjectionJSONError as error:
                        raise OrchestrationError("application state exceeds supported JSON limits") from error
                    connection.execute(
                        "UPDATE sdk_run_items SET value=? WHERE run_id=? AND section='root' AND item_key='application_state'",
                        (new_value, state["run_id"]),
                    )
                    connection.execute("INSERT INTO sdk_run_history VALUES(?,?,?,?,?)",
                        (state["run_id"], "root", "application_state", state["revision"], new_value))
                    continue
            encoded = (encode_value(connection, value, allow_chunks=allow_chunks)
                       if section == "root" and key in {"application_state", "input", "definition"}
                       else canonical(value))
            before = connection.execute(
                "SELECT value FROM sdk_run_items WHERE run_id=? AND section=? AND item_key=?",
                (state["run_id"], section, key)).fetchone()
            if before is not None and before[0] == encoded:
                continue
            connection.execute("INSERT INTO sdk_run_items VALUES(?,?,?,?) ON CONFLICT(run_id,section,item_key) "
                               "DO UPDATE SET value=excluded.value", (state["run_id"], section, key, encoded))
            connection.execute("INSERT INTO sdk_run_history VALUES(?,?,?,?,?)",
                               (state["run_id"], section, key, state["revision"], encoded))
            if section == "attempt":
                connection.execute("UPDATE sdk_executions SET active=? WHERE execution_id=?",
                                   (int(value["dispatched"] and value["state"] not in TERMINAL),
                                    value["command"]["execution_id"]))

    @staticmethod
    def _register_executions(connection, state, registrations):
        for task_id, index, value in registrations:
            command = canonical(value["command"])
            execution_id = value["command"]["execution_id"]
            generation = int(value.get("generation", state.get("generation", 0)))
            expected = (state["run_id"], task_id, index, generation, command)
            existing = connection.execute(
                "SELECT run_id,task_id,attempt,generation,command FROM sdk_executions WHERE execution_id=?",
                (execution_id,)).fetchone()
            if existing is not None:
                if tuple(existing) != expected:
                    raise CommandConflict("execution identity is already bound to another attempt")
                continue
            if connection.execute("SELECT 1 FROM sdk_executions WHERE idempotency_key=?",
                                  (value["command"]["idempotency_key"],)).fetchone():
                raise CommandConflict("Kernel idempotency key is already bound to another execution")
            connection.execute(
                "INSERT INTO sdk_executions(execution_id,run_id,task_id,attempt,generation,command,idempotency_key) "
                "VALUES(?,?,?,?,?,?,?)",
                (execution_id, *expected, value["command"]["idempotency_key"]))
