"""Idempotent Kernel delivery and factual result synchronization."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from contextvars import ContextVar

from ..execution_kernel import (CASConflictError, EffectRecoveryRequiredError,
                                ExecutionCommandV2, ExecutionNotFoundError,
                                ExecutionSnapshot, SQLiteKernel, StaleFenceError)
from .contracts import OrchestrationError, TERMINAL, canonical, integer


_BASE_KERNEL_GET = SQLiteKernel.get
_SYNC_OBSERVATIONS = ContextVar('orchestrator_sync_observations', default=None)
_SYNC_REUSE = ContextVar('orchestrator_sync_reuse', default=None)


class TransportMixin:
    def _acquire_dispatch_permit(self, row, intent):
        """Serialize dispatch permission with the Orchestrator control barrier."""
        identity_reader = getattr(self.kernel, "kernel_store_identity", None)
        if not callable(identity_reader):
            raise OrchestrationError("managed dispatch Kernel identity is unknown")
        kernel_store_id = identity_reader()
        if type(kernel_store_id) is not str or not kernel_store_id:
            raise OrchestrationError("managed dispatch Kernel identity is unknown")
        with self._transaction() as connection:
            control = connection.execute(
                "SELECT m.control_state,m.control_epoch,m.generation,t.drain_execution_ids "
                "FROM sdk_managed_runs m JOIN sdk_managed_control_transitions t "
                "ON t.run_id=m.run_id AND t.control_epoch=m.control_epoch WHERE m.run_id=?",
                (row["run_id"],),
            ).fetchone()
            if control is None:
                raise OrchestrationError("managed dispatch control is missing")
            generation = int(intent.get("generation", 0))
            if control["generation"] != generation:
                return False
            allowed = (control["control_state"] == "active" or
                       (control["control_state"] == "pausing" and
                        intent["execution_id"] in json.loads(control["drain_execution_ids"])))
            if not allowed:
                return False
            previous = connection.execute(
                "SELECT * FROM sdk_dispatch_permits WHERE sequence=?", (row["sequence"],)
            ).fetchone()
            if previous is not None:
                if (previous["run_id"], previous["execution_id"], previous["generation"]) != (
                        row["run_id"], intent["execution_id"], generation):
                    raise OrchestrationError("dispatch permit identity mismatch")
                if previous["kernel_store_id"] != kernel_store_id:
                    raise OrchestrationError("dispatch permit Kernel identity changed")
                return "accepted" if previous["state"] == "accepted" else None
            now = float(self.clock())
            connection.execute(
                "INSERT INTO sdk_dispatch_permits VALUES(?,?,?,?,?,?,'in_flight',?,?)",
                (row["sequence"], row["run_id"], intent["execution_id"], generation,
                 control["control_epoch"], kernel_store_id, now, now),
            )
            return "new"

    def _finish_dispatch_permit(self, sequence, state):
        kernel_store_id = None
        if state == "accepted":
            identity_reader = getattr(self.kernel, "kernel_store_identity", None)
            if not callable(identity_reader):
                raise OrchestrationError("managed dispatch Kernel identity is unknown")
            kernel_store_id = identity_reader()
        with self._transaction() as connection:
            if state == "accepted":
                row = connection.execute("SELECT kernel_store_id FROM sdk_dispatch_permits WHERE sequence=?", (sequence,)).fetchone()
                if row is None or row[0] != kernel_store_id:
                    raise OrchestrationError("dispatch permit Kernel identity changed")
            connection.execute(
                "UPDATE sdk_dispatch_permits SET state=?,updated_at=? "
                "WHERE sequence=? AND state!='accepted'",
                (state, float(self.clock()), sequence),
            )

    def reconcile_dispatch_permits(self, run_id, *, limit=100):
        """Record exact Kernel receipts; missing or inaccessible receipts remain unknown."""
        integer(limit, "limit")
        if limit < 1:
            raise OrchestrationError("limit must be positive")
        with self._readonly() as connection:
            rows = connection.execute(
                "SELECT p.sequence,p.generation,p.kernel_store_id,o.payload FROM sdk_dispatch_permits p "
                "JOIN sdk_outbox o ON o.sequence=p.sequence "
                "WHERE p.run_id=? AND p.state!='accepted' ORDER BY p.sequence LIMIT ?",
                (run_id, limit),
            ).fetchall()
        accepted = 0
        for row in rows:
            intent = json.loads(row["payload"])
            try:
                if self.kernel.kernel_store_identity() != row["kernel_store_id"]:
                    raise OrchestrationError("dispatch permit Kernel identity changed")
                command = self._delivery_command(intent)
                provenance_reader = getattr(self.kernel, "managed_admission_provenance", None)
                if callable(provenance_reader):
                    provenance = provenance_reader(command, run_id=run_id, generation=row["generation"], max_bytes=262144)
                    if type(provenance) is not dict or provenance.get("provenance") != "accepted":
                        raise OrchestrationError("dispatch acceptance is unknown")
                    snapshot = provenance.get("snapshot")
                else:
                    snapshot = self.kernel.managed_execution_receipt(
                        command, run_id=run_id, generation=row["generation"])
                    if snapshot.state == "cancelled":
                        raise OrchestrationError("cancelled execution does not prove dispatch acceptance")
                self._check_delivery_snapshot(snapshot, command)
                if self.kernel.kernel_store_identity() != row["kernel_store_id"]:
                    raise OrchestrationError("dispatch permit Kernel identity changed")
            except Exception:
                self._finish_dispatch_permit(row["sequence"], "unknown")
            else:
                self._finish_dispatch_permit(row["sequence"], "accepted")
                accepted += 1
        return accepted

    @staticmethod
    def _managed_delivery_intent(intent):
        """Expose delivery identity without the command payload or cancel reason."""
        command = intent.get("command")
        return {
            "kind": intent.get("kind"),
            "execution_id": intent.get("execution_id"),
            "generation": intent.get("generation", 0),
            "command_digest": (
                hashlib.sha256(canonical(command).encode()).hexdigest()
                if isinstance(command, dict) else None
            ),
        }

    def delivery_messages(self, execution_ids=None, *, limit=100, pending_only=False):
        """Inspect command delivery failures without reading private storage."""
        integer(limit, "limit")
        if limit < 1 or type(pending_only) is not bool:
            raise OrchestrationError("invalid delivery query")
        selected = None
        if execution_ids is not None:
            selected = set(execution_ids)
            if any(type(value) is not str or not value.strip() for value in selected):
                raise OrchestrationError("invalid execution identifier")
            if not selected:
                return ()
            if len(selected) > 900:
                raise OrchestrationError("delivery query exceeds 900 execution identifiers")
        predicates = []
        parameters = []
        if selected is not None:
            predicates.append(
                "json_extract(o.payload,'$.execution_id') IN ("
                + ",".join("?" for _ in selected) + ")"
            )
            parameters.extend(sorted(selected))
        if pending_only:
            predicates.append("o.delivered=0")
        where = " WHERE " + " AND ".join(predicates) if predicates else ""
        with self._readonly() as connection:
            rows = connection.execute(
                "SELECT o.*,m.run_id IS NOT NULL AS managed FROM sdk_outbox o "
                "LEFT JOIN sdk_managed_runs m ON m.run_id=o.run_id"
                + where + " ORDER BY o.sequence LIMIT ?",
                (*parameters, limit),
            ).fetchall()
        records = []
        for row in rows:
            intent = json.loads(row["payload"])
            if selected is not None and intent["execution_id"] not in selected:
                continue
            if pending_only and row["delivered"]:
                continue
            records.append({"message_id": row["sequence"], "run_id": row["run_id"],
                            "command_id": row["command_id"], "execution_id": intent["execution_id"],
                            "generation": int(intent.get("generation", 0)),
                            "kind": intent["kind"],
                            "intent": (self._managed_delivery_intent(intent)
                                       if row["managed"] else intent),
                            "state": "delivered" if row["delivered"] else
                                "failed" if row["last_error"] is not None else "pending",
                            "attempts": row["attempts"], "last_attempt_at": row["last_attempt_at"],
                            "last_error": json.loads(row["last_error"]) if row["last_error"] else None})
            if len(records) >= limit:
                break
        return tuple(records)

    def _delivery_failed(self, row, error):
        with self._transaction() as connection:
            managed = connection.execute(
                "SELECT 1 FROM sdk_managed_runs WHERE run_id=?", (row["run_id"],)
            ).fetchone() is not None
            detail = {"type": type(error).__name__,
                      "message": ("managed delivery failed"
                                  if managed else str(error))}
            # A concurrent successful flusher wins over an older failure.
            changed = connection.execute(
                "UPDATE sdk_outbox SET attempts=attempts+1,last_error=?,last_attempt_at=? "
                "WHERE sequence=? AND delivered=0", (canonical(detail), self.clock(), row["sequence"]),
            ).rowcount
            if changed:
                from .store import StoreMixin
                if (
                    getattr(type(self)._load, "__func__", None) is StoreMixin._load.__func__
                    and "_load" not in vars(self)
                ):
                    state = self._load_header(connection, row["run_id"])
                else:
                    state = self._load(connection, row["run_id"])
                state["revision"] += 1
                self._save(connection, state, changes=set(), _skip_unchanged_roots=True)
                self._event(connection, state, "delivery.failed", {
                    "message_id": row["sequence"],
                    "intent": (self._managed_delivery_intent(json.loads(row["payload"]))
                               if managed else json.loads(row["payload"])),
                    "error": detail})

    def _delivery_command(self, intent, *, max_bytes=None):
        command = ExecutionCommandV2.from_dict(intent["command"])
        if command.execution_id != intent["execution_id"]:
            raise OrchestrationError("delivery command identity mismatch")
        with self._readonly() as connection:
            if max_bytes is None:
                row = connection.execute("SELECT command FROM sdk_executions WHERE execution_id=?",
                                         (command.execution_id,)).fetchone()
            else:
                row = connection.execute("SELECT CASE WHEN length(CAST(command AS BLOB))<=? THEN command END AS command FROM sdk_executions WHERE execution_id=?",
                                         (max_bytes, command.execution_id)).fetchone()
        if row is None or row["command"] != canonical(command.to_dict()):
            raise OrchestrationError("delivery differs from accepted command")
        return command

    @staticmethod
    def _check_delivery_snapshot(snapshot, command):
        if (type(snapshot) is not ExecutionSnapshot or snapshot.execution_id != command.execution_id
                or canonical(snapshot.command.to_dict()) != canonical(command.to_dict())):
            raise OrchestrationError("Kernel execution command does not match the accepted command")
        return snapshot

    def flush(self, *, limit=100):
        """Isolate failed messages; replay accepted deliveries without rerunning executions.

        Least-attempted messages go first, so a bounded batch of broken commands
        cannot permanently block later executions or their cancellation intents.
        Selection inspects pending cancellations and defers their matching
        dispatches; limit bounds the number of actual delivery attempts.
        """
        integer(limit, "limit")
        if limit < 1:
            raise OrchestrationError("limit must be positive")
        from .store import StoreMixin

        def load_pending(connection):
            pending_rows = connection.execute(
                "SELECT sequence,run_id,payload FROM sdk_outbox WHERE delivered=0 "
                "ORDER BY attempts,sequence").fetchall()
            if not pending_rows:
                return pending_rows, set(), {}
            blocked = {row[0] for row in connection.execute(
                "SELECT run_id FROM sdk_recoveries WHERE status IN ('preparing','prepared','committed')"
            )}
            controls = {
                row["run_id"]: (
                    row["control_state"] if row["drain_execution_ids"] is not None else "unknown",
                    frozenset(json.loads(row["drain_execution_ids"]))
                    if row["drain_execution_ids"] is not None else frozenset(),
                )
                for row in connection.execute(
                    "SELECT m.run_id,m.control_state,t.drain_execution_ids "
                    "FROM sdk_managed_runs m LEFT JOIN sdk_managed_control_transitions t "
                    "ON t.run_id=m.run_id AND t.control_epoch=m.control_epoch "
                    "WHERE m.run_id IN (SELECT run_id FROM sdk_outbox WHERE delivered=0)"
                )
            }
            return pending_rows, blocked, controls

        if (getattr(self, "_pool", None) is not None
                and "_connect" not in getattr(self, "__dict__", {})
                and getattr(type(self), "_connect", None) is StoreMixin._connect):
            with self._readonly() as connection:
                pending, blocked_runs, managed_controls = load_pending(connection)
        else:
            connection = self._connect()
            try:
                pending, blocked_runs, managed_controls = load_pending(connection)
            finally:
                connection.close()
        if not pending:
            return 0
        messages = [(row, json.loads(row["payload"])) for row in pending
                    if row["run_id"] not in blocked_runs]
        cancellations = {intent["execution_id"] for _, intent in messages
                         if intent["kind"] == "cancel"}
        # A durable cancel supersedes an as-yet-undelivered dispatch for the
        # same execution. Preserve fair ordering for every other execution;
        # a broken cancel must not block unrelated dispatches.
        selected = [(row, intent) for row, intent in messages
                    if intent["kind"] != "dispatch"
                    or intent["execution_id"] not in cancellations]
        # Only the frozen drain set can receive new Kernel registrations while
        # a managed Run is pausing. Kernel claim repeats this check atomically.
        selected = [(row, intent) for row, intent in selected
                    if intent["kind"] != "dispatch"
                    or row["run_id"] not in managed_controls
                    or managed_controls[row["run_id"]][0] == "active"
                    or (managed_controls[row["run_id"]][0] == "pausing"
                        and intent["execution_id"] in managed_controls[row["run_id"]][1])][:limit]
        managed_runs = set(managed_controls)
        count = 0
        for row, intent in selected:
            execution_id = intent["execution_id"]
            kernel = self.kernel
            managed_dispatch = intent["kind"] == "dispatch" and row["run_id"] in managed_runs
            try:
                permit = None
                if managed_dispatch:
                    permit = self._acquire_dispatch_permit(row, intent)
                    if not permit:
                        continue
                    if self.kernel is not kernel:
                        raise OrchestrationError("managed dispatch Kernel participant changed")
                command = self._delivery_command(intent)
                if intent["kind"] == "dispatch":
                    if row["run_id"] in managed_runs:
                        if permit == "accepted":
                            snapshot = kernel.managed_execution_receipt(
                                command, run_id=row["run_id"],
                                generation=int(intent.get("generation", 0)),
                            )
                        else:
                            try:
                                kernel.get(execution_id)
                            except ExecutionNotFoundError:
                                snapshot = (self.runtime or kernel).submit_managed(
                                    command, run_id=row["run_id"],
                                    generation=int(intent.get("generation", 0)),
                                )
                            else:
                                snapshot = kernel.managed_execution_receipt(
                                    command, run_id=row["run_id"],
                                    generation=int(intent.get("generation", 0)),
                                )
                    else:
                        try:
                            snapshot = self.kernel.get(execution_id)
                        except ExecutionNotFoundError:
                            snapshot = (self.runtime or self.kernel).submit(command)
                    # An already accepted command, especially a cancelled one,
                    # must not be submitted through runtime validation again.
                    self._check_delivery_snapshot(snapshot, command)
                    if managed_dispatch:
                        if self.kernel is not kernel:
                            raise OrchestrationError("managed dispatch Kernel participant changed")
                        self._finish_dispatch_permit(row["sequence"], "accepted")
                elif intent["kind"] == "cancel":
                    self._cancel_execution(
                        execution_id, intent["reason"], command,
                        managed_run_id=row["run_id"] if row["run_id"] in managed_runs else None,
                        generation=int(intent.get("generation", 0)),
                    )
                else:
                    raise OrchestrationError("unknown persisted delivery intent")
            except Exception as error:
                if managed_dispatch:
                    self._finish_dispatch_permit(row["sequence"], "unknown")
                self._delivery_failed(row, error)
                continue
            # This is deliberately outside the operational-error handler: a
            # crash after Kernel acceptance must leave the receipt uncommitted.
            self._failpoint("after_kernel_delivery")
            can_coalesce_outbox_ack = (
                not getattr(self, "failpoints", None)
                and "_failpoint" not in getattr(self, "__dict__", {})
                and getattr(type(self), "_failpoint", None) is StoreMixin._failpoint
                and "sync_execution" not in getattr(self, "__dict__", {})
                and type(self).sync_execution is TransportMixin.sync_execution
            )
            if can_coalesce_outbox_ack:
                try:
                    snapshot, completed = TransportMixin._sync_execution_projection(
                        self, execution_id, _ack_outbox_sequence=row["sequence"]
                    )
                except Exception as error:
                    self._delivery_failed(row, error)
                    continue
                collector = _SYNC_OBSERVATIONS.get()
                if collector is not None and collector[0] is self:
                    collector[1].append(snapshot)
                count += completed
            else:
                try:
                    self.sync_execution(execution_id)
                except Exception as error:
                    self._delivery_failed(row, error)
                    continue
                with self._transaction() as connection:
                    completed = connection.execute(
                        "UPDATE sdk_outbox SET delivered=1,attempts=attempts+1,last_error=NULL,last_attempt_at=? "
                        "WHERE sequence=? AND delivered=0", (self.clock(), row["sequence"])).rowcount
                count += completed
        return count

    def _cancel_execution(self, execution_id, reason, command, *, managed_run_id=None, generation=0):
        for _ in range(8):
            try:
                snapshot = self.kernel.get(execution_id)
            except ExecutionNotFoundError:
                # The first visible record must already be cancelled; a
                # submit/cancel pair would let another worker run the command.
                # If a racing dispatch won first, this returns its existing
                # snapshot and the runtime cancellation below handles cleanup.
                if managed_run_id is None:
                    snapshot = self.kernel.cancel_before_accept(command, reason=reason)
                else:
                    snapshot = self.kernel.cancel_managed_before_accept(
                        command, run_id=managed_run_id, generation=generation, reason=reason,
                    )
            self._check_delivery_snapshot(snapshot, command)
            # Re-enter runtime cancellation for cancelled executions to finish process cleanup.
            if snapshot.state in TERMINAL and snapshot.state != "cancelled":
                return snapshot
            try:
                return (self.runtime or self.kernel).cancel(
                    execution_id, expected_revision=snapshot.revision, reason=reason)
            except (CASConflictError, StaleFenceError):
                continue
            except EffectRecoveryRequiredError:
                return self.kernel.get(execution_id)
        raise RevisionError("Kernel cancellation raced repeatedly; retry delivery")

    def sync_execution(self, execution_id: str) -> ExecutionSnapshot:
        """Persist only facts read from the bound Kernel, never caller-supplied results."""
        snapshot = TransportMixin._sync_execution_projection(self, execution_id)
        collector = _SYNC_OBSERVATIONS.get()
        if collector is not None and collector[0] is self:
            collector[1].append(snapshot)
        return snapshot

    def _sync_execution_projection(self, execution_id, *, _ack_outbox_sequence=None):
        snapshot = self.kernel.get(execution_id)
        if type(snapshot) is not ExecutionSnapshot or snapshot.execution_id != execution_id:
            raise OrchestrationError("Kernel returned a different execution")

        sync_cache = getattr(self, "_sync_verified_cache", None)
        if sync_cache is None:
            sync_cache = {}
            self._sync_verified_cache = sync_cache

        def projection(connection):
            row = connection.execute(
                "SELECT run_id,task_id,attempt,command FROM sdk_executions WHERE execution_id=?",
                (execution_id,)).fetchone()
            if row is None:
                raise OrchestrationError("execution was not registered through this SDK")
            item_key = canonical([row["task_id"], row["attempt"]])
            stored = connection.execute(
                "SELECT value FROM sdk_run_items WHERE run_id=? AND section='attempt' AND item_key=?",
                (row["run_id"], item_key)).fetchone()
            if stored is None:
                raise OrchestrationError("registered attempt projection is missing")
            cached = sync_cache.get(execution_id)
            if cached is not None and cached[0] == row["command"] and cached[1] == stored[0] and cached[2] == snapshot:
                return row, item_key, None, True
            if canonical(snapshot.command.to_dict()) != row["command"]:
                raise OrchestrationError("Kernel execution command does not match the accepted command")
            current = json.loads(stored[0])
            if not current["dispatched"]:
                raise OrchestrationError("execution was not explicitly dispatched")
            if snapshot.revision < current["kernel_revision"]:
                # A concurrent synchronizer has already persisted a newer authoritative fact.
                return row, item_key, current, True
            if snapshot.revision == current["kernel_revision"]:
                if canonical(current["kernel_snapshot"]) != canonical(snapshot.to_dict()):
                    raise OrchestrationError("Kernel changed an immutable execution revision")
                if len(sync_cache) >= 512:
                    sync_cache.clear()
                sync_cache[execution_id] = (row["command"], stored[0], snapshot)
                return row, item_key, current, True
            if current["kernel_revision"] and current["state"] in TERMINAL:
                raise OrchestrationError("terminal execution history cannot be rewritten")
            return row, item_key, current, False

        # Polling an unchanged fact must not compete with actual writes.
        # Keep identity and immutable-revision checks in one read snapshot;
        # recheck everything after writer admission when ingestion is needed.
        if _ack_outbox_sequence is None:
            deadline = self._caller_deadline()
            with self._readonly() as connection:
                _, _, _, unchanged = projection(connection)
                if unchanged:
                    self._failpoint("before_commit")
                    self._check_caller_deadline(deadline)
                    return snapshot
        with self._transaction() as connection:
            row, item_key, current, unchanged = projection(connection)
            if not unchanged:
                sync_cache.pop(execution_id, None)
                current.update(state=snapshot.state, kernel_revision=snapshot.revision,
                               result=snapshot.result.to_dict() if snapshot.result else None,
                               kernel_snapshot=snapshot.to_dict())
                from .store import StoreMixin
                if (
                    getattr(type(self)._load, "__func__", None) is StoreMixin._load.__func__
                    and "_load" not in vars(self)
                ):
                    state = self._load_header(connection, row["run_id"])
                    attempts_list = [None] * (row["attempt"] + 1)
                    attempts_list[row["attempt"]] = current
                    state["tasks"][row["task_id"]] = {"attempts": attempts_list}
                else:
                    state = self._load(connection, row["run_id"])
                    state["tasks"][row["task_id"]]["attempts"][row["attempt"]] = current
                state["revision"] += 1
                self._save(connection, state, changes={("attempt", item_key)}, _skip_unchanged_roots=True)
                self._event(connection, state, "execution.observed", {
                    "task_id": row["task_id"], "attempt": row["attempt"],
                    "execution_id": execution_id, "snapshot": snapshot.to_dict(),
                    "generation": int(current.get("generation", 0))})
            if _ack_outbox_sequence is not None:
                completed = connection.execute(
                    "UPDATE sdk_outbox SET delivered=1,attempts=attempts+1,last_error=NULL,last_attempt_at=? "
                    "WHERE sequence=? AND delivered=0",
                    (self.clock(), _ack_outbox_sequence),
                ).rowcount
                return snapshot, completed
        return snapshot

    def get_execution(self, execution_id: str) -> ExecutionSnapshot:
        return self.sync_execution(execution_id)

    def inspect_execution(self, execution_id: str) -> ExecutionSnapshot:
        """Read registered Kernel authority without ingestion or a state write.

        Administrative inspection remains available when result ingestion needs
        repair. It does not bypass the accepted execution command's identity.
        """
        with self._readonly() as connection:
            row = connection.execute("SELECT command FROM sdk_executions WHERE execution_id=?",
                                     (execution_id,)).fetchone()
        if row is None:
            raise ExecutionNotFoundError("execution was not registered through this SDK")
        snapshot = self.kernel.get(execution_id)
        if (type(snapshot) is not ExecutionSnapshot or snapshot.execution_id != execution_id
                or canonical(snapshot.command.to_dict()) != row["command"]):
            raise OrchestrationError("Kernel execution command does not match the accepted command")
        return snapshot

    def sync(self):
        """Poll known dispatched executions without making any application decision."""
        from .store import StoreMixin

        collect_sync = _SYNC_OBSERVATIONS.get()
        collecting = collect_sync is not None and collect_sync[0] is self
        can_reuse_sync = (
            not getattr(self, "failpoints", None)
            and "_failpoint" not in vars(self)
            and getattr(type(self), "_failpoint", None) is StoreMixin._failpoint
            and type(self).sync_execution is TransportMixin.sync_execution
            and "sync_execution" not in vars(self)
            and "_load" not in vars(self)
            and "_readonly" not in vars(self)
            and type(self.kernel) is SQLiteKernel
            and "get" not in vars(self.kernel)
            and SQLiteKernel.get is _BASE_KERNEL_GET
            and getattr(self.kernel, "_connection", None) is not None
            and not getattr(self.kernel, "_connection_closed", False)
            and getattr(self, "_pool", None) is not None
        )
        kernel_stamp = None
        if can_reuse_sync:
            kernel_lock = getattr(self.kernel, "_lock", None)
            try:
                if kernel_lock is not None and kernel_lock.acquire(blocking=False):
                    try:
                        conn = getattr(self.kernel, "_connection", None)
                        if (conn is not None
                                and not getattr(self.kernel, "_connection_closed", False)
                                and not conn.in_transaction):
                            with self.kernel._internal_maintenance_access(conn):
                                dv = conn.execute("PRAGMA data_version").fetchone()[0]
                            kernel_stamp = (getattr(self.kernel, "_tx_seq", 0), dv)
                    finally:
                        kernel_lock.release()
            except Exception:
                kernel_stamp = None
        pool = self._pool
        epoch_fn = getattr(pool, "connection_epoch", None)
        with self._readonly() as connection:
            rows = connection.execute("SELECT execution_id FROM sdk_executions WHERE active=1").fetchall()
            if (kernel_stamp is not None and callable(epoch_fn)
                    and connection is not getattr(pool, "_writer_conn", None)):
                orch_epoch = epoch_fn(connection)
                orch_dv = connection.execute("PRAGMA data_version").fetchone()[0] if orch_epoch is not None else None
            else:
                orch_epoch = None
                orch_dv = None
        if not rows:
            self._last_clean_sync = None
            return 0
        exec_ids = tuple(row["execution_id"] for row in rows)
        if kernel_stamp is not None and orch_epoch is not None:
            sync_key = (kernel_stamp, getattr(self, "_orch_tx_seq", 0), orch_epoch, orch_dv, exec_ids)
            cached = getattr(self, "_last_clean_sync", None)
            if cached is not None and cached[0] == sync_key:
                if collecting:
                    collect_sync[1].extend(cached[1])
                return len(exec_ids)
        count = 0
        collected_snaps = []
        for eid in exec_ids:
            try:
                snap = self.sync_execution(eid)
                collected_snaps.append(snap)
                count += 1
            except ExecutionNotFoundError:
                continue
        if kernel_stamp is not None and count == len(exec_ids):
            try:
                kernel_lock = getattr(self.kernel, "_lock", None)
                k_after = None
                if kernel_lock is not None and kernel_lock.acquire(blocking=False):
                    try:
                        conn = getattr(self.kernel, "_connection", None)
                        if (conn is not None
                                and not getattr(self.kernel, "_connection_closed", False)
                                and not conn.in_transaction):
                            with self.kernel._internal_maintenance_access(conn):
                                dv_after = conn.execute("PRAGMA data_version").fetchone()[0]
                            k_after = (getattr(self.kernel, "_tx_seq", 0), dv_after)
                    finally:
                        kernel_lock.release()
                if k_after == kernel_stamp:
                    with self._readonly() as connection:
                        if callable(epoch_fn) and connection is not getattr(pool, "_writer_conn", None):
                            orch_epoch_after = epoch_fn(connection)
                            orch_dv_after = (
                                connection.execute("PRAGMA data_version").fetchone()[0]
                                if orch_epoch_after is not None else None
                            )
                        else:
                            orch_epoch_after = None
                            orch_dv_after = None
                    if orch_epoch_after is not None:
                        self._last_clean_sync = (
                            (k_after, getattr(self, "_orch_tx_seq", 0), orch_epoch_after, orch_dv_after, exec_ids),
                            tuple(collected_snaps),
                        )
                    else:
                        self._last_clean_sync = None
                else:
                    self._last_clean_sync = None
            except Exception:
                self._last_clean_sync = None
        else:
            self._last_clean_sync = None
        return count

    @contextmanager
    def _collect_synchronized(self):
        observations = []
        token = _SYNC_OBSERVATIONS.set((self, observations))
        try:
            yield observations
        finally:
            _SYNC_OBSERVATIONS.reset(token)

    @contextmanager
    def _reuse_synchronized(self, snapshots):
        token = _SYNC_REUSE.set((self, {item.execution_id: item for item in snapshots}))
        try:
            yield
        finally:
            _SYNC_REUSE.reset(token)

    def _consume_synchronized_projection(self, execution_id, command, run_id, task_id):
        reuse = _SYNC_REUSE.get()
        if reuse is None or reuse[0] is not self:
            return None
        snapshot = reuse[1].pop(execution_id, None)
        if snapshot is None or canonical(snapshot.command.to_dict()) != canonical(command):
            return None
        state = self.get_run(run_id)
        attempts = state['tasks'].get(task_id, {}).get('attempts', [])
        if (not attempts or not attempts[-1].get('dispatched')
                or canonical(attempts[-1].get('kernel_snapshot')) != canonical(snapshot.to_dict())):
            return None
        return state

    def resolve_effect(self, effect_id, *, decision, response, expected_revision, recovery_id):
        """Forward an explicit uncertainty-resolution decision to the Kernel."""
        before = self.kernel.get_effect(effect_id)
        # Establish SDK ownership and exact command identity before changing an
        # external fact. An error after resolution must not mask an unauthorized write.
        self.sync_execution(before.execution_id)
        result = self.kernel.resolve_effect(
            effect_id, decision=decision, response=response,
            expected_revision=expected_revision, recovery_id=recovery_id)
        self.sync_execution(result.execution_id)
        return result

    def kernel_events(self, after_sequence, *, limit=100):
        return self.kernel.events_since(after_sequence, limit)


class RevisionError(OrchestrationError):
    """A transient Kernel CAS race left a delivery pending."""
