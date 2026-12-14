"""Single-source-of-truth database layer (SQLite state.sqlite3 / PostgreSQL) and DBOS lifecycle."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import sys
import threading
import time
from typing import Any

from dbos import DBOS, DBOSConfig, Queue
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg_dialect
from sqlalchemy.dialects import sqlite as sqlite_dialect

from .._version import __version__
from ..config import DatabaseTarget, resolve_database_target
from ._tables import (
    metadata,
    sdk_budgets,
    sdk_intents,
    sdk_invocations,
    sdk_knowledge,
    sdk_kv_meta,
    sdk_mailbox,
    sdk_permission_decisions,
    sdk_permissions,
    sdk_sessions,
    state_trigger_outbox,
    validate_column_value,
    wf_converge_loops,
    wf_decisions,
    wf_effects,
    wf_runs,
    wf_snapshots,
    wf_tickets,
    wf_trace,
    wf_waits,
)
from .errors import RecoveryRequiredError
from .machines import IntentMachine, IntentState, MonotonicFence

_DBOS_LOCK = threading.RLock()
_ACTIVE_DBOS_URL: str | None = None
_ACTIVE_DBOS_REFCOUNT: int = 0
_ACTIVE_DBOS_APP_NAME: str | None = None


def active_dbos_url() -> str | None:
    with _DBOS_LOCK:
        return _ACTIVE_DBOS_URL


def create_sdk_engine(target: DatabaseTarget) -> sa.Engine:
    """Create a SQLAlchemy engine tuned for either SQLite single-file or PostgreSQL."""
    if target.backend == "sqlite":
        engine = sa.create_engine(
            target.url,
            connect_args={"timeout": 30.0, "check_same_thread": False},
            pool_pre_ping=False,
        )

        @sa.event.listens_for(engine, "connect")
        def _configure_sqlite(dbapi_conn: Any, _record: Any) -> None:
            dbapi_conn.isolation_level = "IMMEDIATE"
            dbapi_conn.execute("PRAGMA busy_timeout=30000")
            dbapi_conn.execute("PRAGMA journal_mode=WAL")
            dbapi_conn.execute("PRAGMA synchronous=NORMAL")
            dbapi_conn.execute("PRAGMA foreign_keys=ON")
            dbapi_conn.execute("PRAGMA trusted_schema=OFF")

        return engine

    sa_url = target.url
    if sa_url.startswith("postgresql://"):
        try:
            import psycopg2  # noqa: F401
        except ModuleNotFoundError:
            try:
                import psycopg  # noqa: F401

                sa_url = "postgresql+psycopg://" + sa_url[len("postgresql://") :]
            except ModuleNotFoundError:
                pass
    return sa.create_engine(sa_url, pool_pre_ping=True)


def upsert_row(
    conn: sa.Connection,
    table: sa.Table,
    *,
    values: dict[str, Any],
    conflict_cols: Sequence[str],
    update_cols: Sequence[str] | None = None,
) -> None:
    """Execute a portable SQLite/PostgreSQL upsert."""
    dialect_name = conn.dialect.name
    stmt: Any
    if dialect_name == "postgresql":
        stmt = pg_dialect.insert(table).values(**values)
    else:
        stmt = sqlite_dialect.insert(table).values(**values)
    cols = list(update_cols) if update_cols is not None else [k for k in values if k not in conflict_cols]
    if cols:
        set_map = {k: getattr(stmt.excluded, k) for k in cols}
        stmt = stmt.on_conflict_do_update(index_elements=list(conflict_cols), set_=set_map)
    else:
        stmt = stmt.on_conflict_do_nothing(index_elements=list(conflict_cols))
    conn.execute(stmt)


@dataclass(frozen=True, slots=True)
class IntentRecord:
    intent_key: str
    invocation_id: str
    step_key: str
    attempt: int
    fence: int
    state: IntentState
    payload: Any
    result: Any
    error: Any
    created_at: float
    updated_at: float


class DatabaseManager:
    """Owns the single database engine, SDK control tables, and DBOS runtime lease."""

    def __init__(
        self,
        state_dir: str | Path,
        *,
        database_url: str | None = None,
        enable_dbos: bool = True,
        app_name: str = "dispatcher-sdk",
        run_migrations: bool = True,
    ) -> None:
        self.target: DatabaseTarget = resolve_database_target(state_dir, database_url=database_url)
        self.engine: sa.Engine = create_sdk_engine(self.target)
        self._lock = threading.RLock()
        self._closed = False
        self._owns_dbos_lease = False
        self._app_name = app_name
        self._queues: dict[str, Queue] = {}

        if run_migrations:
            self._migrate_sdk_schema()

        if enable_dbos:
            self.launch_dbos(run_migrations=run_migrations)

    def _migrate_sdk_schema(self) -> None:
        with self.begin() as conn:
            if conn.dialect.name == "postgresql":
                conn.execute(sa.select(sa.func.pg_advisory_xact_lock(191734208)))
            old = sa.inspect(conn)
            upgrading_effects = old.has_table("wf_runs") and not old.has_table("wf_effect_claims")
            metadata.create_all(conn)
            inspector = sa.inspect(conn)
            if "application_key" not in {c["name"] for c in inspector.get_columns("sdk_invocations")}:
                conn.exec_driver_sql("ALTER TABLE sdk_invocations ADD COLUMN application_key TEXT NOT NULL DEFAULT ''")
            if "claim_token" not in {c["name"] for c in inspector.get_columns("sdk_mailbox")}:
                conn.exec_driver_sql("ALTER TABLE sdk_mailbox ADD COLUMN claim_token TEXT")
            columns = {column["name"] for column in sa.inspect(conn).get_columns("wf_runs")}
            additions = (
                ("driver_owner", "TEXT"),
                ("driver_epoch", "BIGINT NOT NULL DEFAULT 0"),
                ("reopen_epoch", "BIGINT NOT NULL DEFAULT 0"),
            )
            for name, definition in additions:
                if name not in columns:
                    conn.exec_driver_sql(f"ALTER TABLE wf_runs ADD COLUMN {name} {definition}")
            if "reopen_epoch" not in columns:
                legacy_epochs = conn.execute(sa.select(wf_effects.c.run_id, wf_effects.c.value_json).where(
                    wf_effects.c.effect_key == "__reopen_epoch__"
                ))
                updates = []
                for run_id, raw_epoch in legacy_epochs:
                    try:
                        epoch = json.loads(raw_epoch)
                    except (ValueError, RecursionError):
                        continue
                    # The column default handles all invalid, absent, or out-of-range values.
                    if type(epoch) is int and 0 < epoch < 2**63:
                        updates.append({"legacy_run_id": run_id, "legacy_epoch": epoch})
                if updates:
                    conn.execute(sa.update(wf_runs).where(wf_runs.c.run_id == sa.bindparam("legacy_run_id"))
                                 .values(reopen_epoch=sa.bindparam("legacy_epoch")), updates)

            if upgrading_effects:
                self._mark_unjournaled_operations(conn)

    @staticmethod
    def _mark_unjournaled_operations(conn: sa.Connection) -> None:
        from ..recovery import direct_invocation_id

        now = time.time()
        active_runs = conn.execute(sa.select(wf_runs.c.run_id, wf_runs.c.reopen_epoch).where(
            wf_runs.c.status.in_(("running", "waiting", "parked_action_required"))))
        for rid, epoch in active_runs:
            upsert_row(conn, sdk_kv_meta, values={"namespace": "legacy_effect_run", "k": rid,
                       "v": str(epoch), "updated_at": now}, conflict_cols=("namespace", "k"), update_cols=())
        tickets = conn.execute(sa.select(wf_tickets.c.run_id, wf_tickets.c.ticket_id,
            wf_runs.c.reopen_epoch, wf_tickets.c.current_rev).join(wf_runs, wf_tickets.c.run_id == wf_runs.c.run_id)
            .where(wf_tickets.c.state == "running"))
        for rid, tid, epoch, rev in tickets:
            key = direct_invocation_id(rid, tid, int(epoch), int(rev))
            upsert_row(conn, sdk_kv_meta, values={"namespace": "legacy_direct_ticket", "k": key,
                       "v": "unknown", "updated_at": now}, conflict_cols=("namespace", "k"), update_cols=())

    def launch_dbos(self, *, run_migrations: bool = True) -> None:
        global _ACTIVE_DBOS_URL, _ACTIVE_DBOS_REFCOUNT, _ACTIVE_DBOS_APP_NAME
        with self._lock:
            if self._owns_dbos_lease:
                return
            with _DBOS_LOCK:
                if _ACTIVE_DBOS_URL is not None and _ACTIVE_DBOS_URL != self.target.url:
                    raise RuntimeError(
                        f"DBOS is already active for {_ACTIVE_DBOS_URL!r} in this process; "
                        f"close it before opening {self.target.url!r}"
                    )
                if _ACTIVE_DBOS_REFCOUNT == 0:
                    cfg: DBOSConfig = {
                        "name": self._app_name,
                        "system_database_url": self.target.url,
                        "system_database_engine": self.engine,
                        "application_version": __version__,
                        "run_migrations": run_migrations,
                        "log_level": "WARNING",
                        "console_log_level": "WARNING",
                        "notification_listener_polling_interval_sec": 0.1,
                        "scheduler_polling_interval_sec": 0.5,
                    }
                    for _handler in logging.getLogger("dbos").handlers:
                        if isinstance(_handler, logging.StreamHandler) and getattr(_handler.stream, "closed", False):
                            _handler.stream = sys.stderr
                    DBOS(config=cfg)
                    DBOS.launch()
                    _ACTIVE_DBOS_URL = self.target.url
                    _ACTIVE_DBOS_APP_NAME = self._app_name
                _ACTIVE_DBOS_REFCOUNT += 1
                self._owns_dbos_lease = True

    def ensure_queue(
        self,
        name: str,
        *,
        worker_concurrency: int | None = None,
        global_concurrency: int | None = None,
        partition_concurrency: int | None = None,
        polling_interval_sec: float = 0.02,
    ) -> Queue:
        with self._lock:
            if name in self._queues:
                return self._queues[name]
            q = DBOS.register_queue(
                name,
                worker_concurrency=worker_concurrency,
                global_concurrency=global_concurrency,
                partition_concurrency=partition_concurrency,
                polling_interval_sec=polling_interval_sec,
            )
            self._queues[name] = q
            return q

    @contextmanager
    def begin(self) -> Iterator[sa.Connection]:
        with self.engine.begin() as conn:
            if self.target.backend == "sqlite":
                dbapi_conn = getattr(conn.connection, "dbapi_connection", None)
                if dbapi_conn is not None and not getattr(dbapi_conn, "in_transaction", False):
                    conn.exec_driver_sql("BEGIN IMMEDIATE")
            yield conn

    @contextmanager
    def connect(self) -> Iterator[sa.Connection]:
        with self.engine.connect() as conn:
            yield conn

    @contextmanager
    def _tx(self, conn: sa.Connection | None) -> Iterator[sa.Connection]:
        if conn is not None:
            yield conn
        else:
            with self.begin() as owned:
                yield owned

    @staticmethod
    def _select_intent_for_update(conn: sa.Connection, intent_key: str) -> Any:
        stmt = sa.select(sdk_intents).where(sdk_intents.c.intent_key == intent_key)
        if conn.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        return conn.execute(stmt).mappings().first()

    # --- Monotonic Fence + IntentMachine persistence ---

    def begin_intent(
        self,
        *,
        intent_key: str,
        fence: MonotonicFence,
        step_key: str,
        payload: Any = None,
    ) -> IntentRecord:
        """Record intent before an external side effect, blocking indeterminate crash replays."""
        now = time.time()
        recovery_exc: RecoveryRequiredError | None = None
        result_rec: IntentRecord | None = None
        with self.begin() as conn:
            row = self._select_intent_for_update(conn, intent_key)
            if row is None:
                next_s = IntentMachine.transition("not_launched", "begin_perform")
                try:
                    with conn.begin_nested():
                        conn.execute(
                            sa.insert(sdk_intents).values(
                                intent_key=intent_key,
                                invocation_id=fence.invocation_id,
                                step_key=step_key,
                                attempt=fence.attempt,
                                fence=fence.fence,
                                state=next_s,
                                payload_json=payload,
                                result_json=None,
                                error_json=None,
                                created_at=now,
                                updated_at=now,
                            )
                        )
                except sa.exc.IntegrityError:
                    row = self._select_intent_for_update(conn, intent_key)
                else:
                    inserted = (
                        conn.execute(sa.select(sdk_intents).where(sdk_intents.c.intent_key == intent_key))
                        .mappings()
                        .one()
                    )
                    result_rec = self._decode_intent(inserted)
            if row is not None:
                cur_state: IntentState = row["state"]  # type: ignore[assignment]
                row_inv = str(row["invocation_id"])
                cur_fence = MonotonicFence(row_inv, int(row["attempt"]), int(row["fence"]))
                if cur_state == "completed":
                    if row_inv != fence.invocation_id:
                        raise RecoveryRequiredError(
                            f"invocation mismatch for completed intent {intent_key!r}",
                            intent_key=intent_key,
                        )
                    return self._decode_intent(row)
                if cur_state in ("performing", "indeterminate", "recovery_required"):
                    next_state = (
                        IntentMachine.transition(cur_state, "crash_or_recheck", has_receipt=False)
                        if cur_state == "performing"
                        else IntentMachine.transition(cur_state, "require_recovery")
                        if cur_state == "indeterminate"
                        else "recovery_required"
                    )
                    if next_state == "indeterminate":
                        next_state = IntentMachine.transition(next_state, "require_recovery")
                    conn.execute(
                        sa.update(sdk_intents)
                        .where(sdk_intents.c.intent_key == intent_key, sdk_intents.c.state == cur_state)
                        .values(state=next_state, updated_at=now)
                    )
                    recovery_exc = RecoveryRequiredError(
                        f"external side effect {intent_key!r} is indeterminate and requires explicit recovery",
                        intent_key=intent_key,
                        details={"state": next_state, "attempt": row["attempt"], "fence": row["fence"]},
                    )
                elif cur_state in ("not_launched", "retry_authorized"):
                    if row_inv != fence.invocation_id or (not fence.is_newer_than(cur_fence) and fence != cur_fence):
                        raise RecoveryRequiredError(f"stale fence for intent {intent_key!r}", intent_key=intent_key)
                    next_s = IntentMachine.transition(cur_state, "begin_perform")
                    res = conn.execute(
                        sa.update(sdk_intents)
                        .where(
                            sdk_intents.c.intent_key == intent_key,
                            sdk_intents.c.state == cur_state,
                            sdk_intents.c.invocation_id == row_inv,
                            sdk_intents.c.attempt == int(row["attempt"]),
                            sdk_intents.c.fence == int(row["fence"]),
                        )
                        .values(
                            attempt=fence.attempt,
                            fence=fence.fence,
                            state=next_s,
                            payload_json=row["payload_json"] if cur_state == "retry_authorized" else payload,
                            updated_at=now,
                        )
                    )
                    if int(res.rowcount or 0) != 1:
                        raise RecoveryRequiredError(f"concurrent launch conflict on intent {intent_key!r}", intent_key=intent_key)
                    updated = conn.execute(sa.select(sdk_intents).where(sdk_intents.c.intent_key == intent_key)).mappings().one()
                    result_rec = self._decode_intent(updated)
                else:
                    raise RecoveryRequiredError(
                        f"intent {intent_key!r} is in state {cur_state!r} and cannot re-launch",
                        intent_key=intent_key,
                    )
        if recovery_exc is not None:
            raise recovery_exc
        assert result_rec is not None
        return result_rec

    def abort_intent_prelaunch(
        self,
        intent_key: str,
        *,
        fence: MonotonicFence,
        prelaunch_proven: bool,
        conn: sa.Connection | None = None,
    ) -> IntentState:
        now = time.time()
        with self._tx(conn) as tx:
            row = self._select_intent_for_update(tx, intent_key)
            if row is None:
                return "not_launched"
            cur_state: IntentState = row["state"]  # type: ignore[assignment]
            if (str(row["invocation_id"]), int(row["attempt"]), int(row["fence"])) != (
                fence.invocation_id,
                fence.attempt,
                fence.fence,
            ):
                return cur_state
            if cur_state in IntentMachine.TERMINAL_STATES:
                return cur_state
            next_s = IntentMachine.transition(cur_state, "abort_prelaunch", prelaunch_proven=prelaunch_proven)
            if next_s == "indeterminate":
                next_s = IntentMachine.transition(next_s, "require_recovery")
            res = tx.execute(
                sa.update(sdk_intents)
                .where(
                    sdk_intents.c.intent_key == intent_key,
                    sdk_intents.c.invocation_id == fence.invocation_id,
                    sdk_intents.c.attempt == fence.attempt,
                    sdk_intents.c.fence == fence.fence,
                    sdk_intents.c.state == cur_state,
                )
                .values(state=next_s, updated_at=now)
            )
            if int(res.rowcount or 0) != 1:
                latest = tx.execute(sa.select(sdk_intents.c.state).where(sdk_intents.c.intent_key == intent_key)).first()
                return str(latest[0]) if latest is not None else "not_launched"  # type: ignore[return-value]
            return next_s

    def recover_intent(self, conn: sa.Connection, observed: Mapping[str, Any]) -> IntentRecord | None:
        """Quarantine the observed Intent after its execution ownership has been checked."""
        current = observed["state"]
        if current in ("performing", "indeterminate"):
            now = time.time()
            result = conn.execute(
                sa.update(sdk_intents)
                .where(
                    sdk_intents.c.intent_key == observed["intent_key"],
                    sdk_intents.c.invocation_id == observed["invocation_id"],
                    sdk_intents.c.attempt == observed["attempt"],
                    sdk_intents.c.fence == observed["fence"],
                    sdk_intents.c.state == current,
                )
                .values(state="recovery_required", updated_at=now)
            )
            if result.rowcount == 1:
                return self._decode_intent({
                    **observed, "state": "recovery_required", "updated_at": now,
                })
        # A completion or manual resolution may have won after the observation.
        row = self._select_intent_for_update(conn, str(observed["intent_key"]))
        return None if row is None else self._decode_intent(row)

    def commit_intent(self, intent_key: str, *, fence: MonotonicFence, result: Any = None) -> IntentRecord:
        now = time.time()
        with self.begin() as conn:
            row = self._select_intent_for_update(conn, intent_key)
            if row is None:
                raise KeyError(intent_key)
            if (str(row["invocation_id"]), int(row["attempt"]), int(row["fence"])) != (
                fence.invocation_id,
                fence.attempt,
                fence.fence,
            ):
                raise RecoveryRequiredError(f"fencing mismatch committing intent {intent_key!r}", intent_key=intent_key)
            cur_state: IntentState = row["state"]  # type: ignore[assignment]
            next_s = IntentMachine.transition(cur_state, "commit_receipt", has_receipt=True)
            res = conn.execute(
                sa.update(sdk_intents)
                .where(
                    sdk_intents.c.intent_key == intent_key,
                    sdk_intents.c.invocation_id == fence.invocation_id,
                    sdk_intents.c.attempt == fence.attempt,
                    sdk_intents.c.fence == fence.fence,
                    sdk_intents.c.state == cur_state,
                )
                .values(state=next_s, result_json=result, error_json=None, updated_at=now)
            )
            if int(res.rowcount or 0) != 1:
                raise RecoveryRequiredError(f"CAS conflict committing intent {intent_key!r}", intent_key=intent_key)
            updated = conn.execute(sa.select(sdk_intents).where(sdk_intents.c.intent_key == intent_key)).mappings().one()
            return self._decode_intent(updated)

    def get_intent(self, intent_key: str) -> IntentRecord | None:
        with self.connect() as conn:
            row = conn.execute(sa.select(sdk_intents).where(sdk_intents.c.intent_key == intent_key)).mappings().first()
            return None if row is None else self._decode_intent(row)

    def resolve_intent(
        self,
        intent_key: str,
        *,
        resolution: str,
        result: Any = None,
        error: str | None = None,
        conn: sa.Connection | None = None,
    ) -> IntentRecord:
        if resolution not in ("succeeded", "failed"):
            raise ValueError("resolution must be 'succeeded' or 'failed'")
        now = time.time()
        err_obj = {"message": error} if error else None
        event = "resolve_succeeded" if resolution == "succeeded" else "resolve_failed"
        with self._tx(conn) as tx:
            row = self._select_intent_for_update(tx, intent_key)
            if row is None:
                raise KeyError(intent_key)
            orig_state: IntentState = row["state"]  # type: ignore[assignment]
            cur_state: IntentState = orig_state
            if cur_state == "performing":
                cur_state = IntentMachine.transition(cur_state, "crash_or_recheck", has_receipt=False)
            next_s = IntentMachine.transition(cur_state, event)  # type: ignore[arg-type]
            res = tx.execute(
                sa.update(sdk_intents)
                .where(sdk_intents.c.intent_key == intent_key, sdk_intents.c.state == orig_state)
                .values(
                    state=next_s,
                    result_json=result if result is not None else row["result_json"],
                    error_json=err_obj if err_obj is not None else row["error_json"],
                    updated_at=now,
                )
            )
            if int(res.rowcount or 0) != 1:
                raise ValueError(f"concurrent state change resolving intent {intent_key!r}")
            updated = tx.execute(sa.select(sdk_intents).where(sdk_intents.c.intent_key == intent_key)).mappings().one()
            return self._decode_intent(updated)

    @staticmethod
    def _decode_intent(row: Any) -> IntentRecord:
        return IntentRecord(
            intent_key=str(row["intent_key"]),
            invocation_id=str(row["invocation_id"]),
            step_key=str(row["step_key"]),
            attempt=int(row["attempt"]),
            fence=int(row["fence"]),
            state=row["state"],
            payload=row["payload_json"],
            result=row["result_json"],
            error=row["error_json"],
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )

    def close(self) -> None:
        global _ACTIVE_DBOS_URL, _ACTIVE_DBOS_REFCOUNT, _ACTIVE_DBOS_APP_NAME
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if self._owns_dbos_lease:
                with _DBOS_LOCK:
                    _ACTIVE_DBOS_REFCOUNT = max(0, _ACTIVE_DBOS_REFCOUNT - 1)
                    if _ACTIVE_DBOS_REFCOUNT == 0:
                        try:
                            DBOS.destroy(destroy_registry=False)
                        finally:
                            _ACTIVE_DBOS_URL = None
                            _ACTIVE_DBOS_APP_NAME = None
            self.engine.dispose()


__all__ = [
    "DatabaseManager",
    "IntentRecord",
    "active_dbos_url",
    "create_sdk_engine",
    "metadata",
    "sdk_budgets",
    "sdk_intents",
    "sdk_invocations",
    "sdk_knowledge",
    "sdk_kv_meta",
    "sdk_mailbox",
    "sdk_permission_decisions",
    "sdk_permissions",
    "sdk_sessions",
    "upsert_row",
    "validate_column_value",
    "wf_converge_loops",
    "wf_decisions",
    "wf_effects",
    "wf_runs",
    "wf_snapshots",
    "wf_tickets",
    "wf_trace",
    "wf_waits",
]
