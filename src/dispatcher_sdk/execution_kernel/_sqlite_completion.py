"""Execution completion, retry, cancellation, and terminal invariants."""

from __future__ import annotations

import sqlite3
import sys
import json
import math
import os
import time
import threading
from typing import Any, Optional
import uuid
from dataclasses import replace
from contextlib import contextmanager, nullcontext

from ._managed_claims import claim_counter_mirror_access, unlimited_adoption
from ._sqlite_base import encode_json
from .budget import BudgetClockUnknownError, BudgetEnvelope, ClockCheckpoint, sample_clock
from .contracts import (
    ExecutionCommandV2,
    ExecutionError,
    ExecutionLease,
    ExecutionResultV2,
    ExecutionSnapshot,
)
from .errors import (
    CASConflictError,
    EffectRecoveryRequiredError,
    InvalidStateTransitionError,
    LegacySettlementAuthorityUnknown,
    ResultConflictError,
    StaleFenceError,
    StorageIsolationError,
)
from .settlement import _COMMITTED_SETTLEMENT_PHASE
from .transitions import TERMINAL_STATES, reduce_state


@contextmanager
def _retract_completion_admission_access(connection, authorizer):
    def authorize(action, first, second, database, source):
        if (action == sqlite3.SQLITE_DELETE and first == "kernel_completion_admissions"
                and database == "main" and source is None):
            return sqlite3.SQLITE_OK
        return authorizer(action, first, second, database, source)

    connection.set_authorizer(authorize)
    try:
        yield
    finally:
        connection.set_authorizer(authorizer)


class _RuntimeCompletionOwner:
    """Runtime's exact owner, independently fenced when its callable ends."""
    __slots__ = ('revoked', 'future')

    def __init__(self):
        self.revoked = False
        self.future = None

    def is_revoked(self):
        return self.revoked or (self.future is not None and self.future.done())


def _runtime_owner_revoked(owner):
    return type(owner) is _RuntimeCompletionOwner and owner.is_revoked()


class _FailureCaptureSlot:
    """One bounded, non-authorizing fact reserved by a Runtime admission."""

    __slots__ = ('lease', 'source_id', 'store_id', 'process_id', '_payload')

    def __init__(self, lease: ExecutionLease, source_id: str, store_id: str) -> None:
        if type(lease) is not ExecutionLease or type(source_id) is not str or type(store_id) is not str:
            raise TypeError('invalid failure handoff binding')
        self.lease, self.source_id, self.store_id = lease, source_id, store_id
        self.process_id, self._payload = os.getpid(), None

    def _publish(self, payload: str, lease: ExecutionLease, store_id: str) -> None:
        if (os.getpid() != self.process_id or lease != self.lease or store_id != self.store_id
                or self._payload is not None or type(payload) is not str
                or len(payload.encode('utf-8')) > 256 * 1024):
            raise StorageIsolationError('failure handoff binding or capacity differs')
        # Immutable text is published before the completion capability.
        self._payload = payload

    def read(self, lease: ExecutionLease, source_id: str, store_id: str) -> dict | None:
        if (os.getpid() != self.process_id or lease != self.lease
                or source_id != self.source_id or store_id != self.store_id):
            raise StorageIsolationError('failure handoff inspection binding differs')
        return None if self._payload is None else json.loads(self._payload)


class ExecutionCompletionMixin:
    def _clear_completion_progress_handler(self, connection):
        # The setter can fail after changing SQLite state. Keep the physical
        # owner and fence the Kernel when removal cannot be confirmed.
        if self._transaction_cleanup_unknown is not None:
            return
        original = sys.exc_info()[1]
        previous_owner = self._connection
        try:
            try:
                connection.set_progress_handler(None, 0)
            except BaseException as cleanup:
                self._unknown_transaction_connection = connection
                self._raise_transaction_cleanup(original, cleanup)
        finally:
            if self._connection is not previous_owner:
                # Retain every observed owner, even if a caller restores the
                # attribute. A completed read cannot be returned as bound to
                # a Kernel whose connection changed during its cleanup.
                self._unknown_progress_connections = (connection, previous_owner, self._connection)
                error = StorageIsolationError('Kernel progress cleanup connection changed; result unknown')
                if self._transaction_cleanup_unknown is None:
                    self._unknown_transaction_connection = connection
                    self._retain_transaction_cleanup(error)
                if original is None and sys.exc_info()[1] is None:
                    raise error

    @staticmethod
    def _assert_completion_budget_lineage(original, decision, execution_id, return_sample, decision_clock):
        """Require each captured constraint to survive subsequent decisions."""
        before = {item.origin_id: item for item in original.constraints}
        after = {item.origin_id: item for item in decision.constraints}
        origin = 'execution:' + execution_id
        if (origin not in before or before[origin].source != 'execution'
                or return_sample.effective_time(decision_clock) is None):
            raise ValueError('return and decision budget lineage differs')
        try:
            projected = original.recheckpoint(sample=return_sample).recheckpoint(sample=decision_clock)
            observed = decision.view(sample=decision_clock).observed_at
        except BudgetClockUnknownError as error:
            raise ValueError('return and decision clock lineage differs') from error
        if observed is None or observed < projected.checkpoint.wall_at:
            raise ValueError('decision clock is below the captured return floor')
        for key, prior in before.items():
            current = after.get(key)
            if (current is None or current.source != prior.source
                    or current.deadline_at > prior.deadline_at
                    or current.reserve_seconds < prior.reserve_seconds):
                raise ValueError('return and decision budget lineage differs')

    @staticmethod
    def _assert_boundary_return_budget(original, decision, return_sample):
        """Check the captured return against every currently retained cutoff.

        A later decision may consume bookkeeping time, but it cannot erase a
        cutoff or apply a newly tightened cutoff only after the fact.  Project
        the current constraints from the original checkpoint at the captured
        sample; the decision clock itself remains separately validated.
        """
        try:
            retained = BudgetEnvelope(decision.constraints, original.checkpoint,
                                      original.started_at).recheckpoint(sample=return_sample)
        except BudgetClockUnknownError as error:
            raise ValueError('return clock continuity is unknown') from error
        view = retained.view(sample=retained.checkpoint)
        if (view.clock_status != 'trusted' or view.observed_at is None or
                view.remaining_work_seconds is None or view.remaining_work_seconds <= 0):
            raise ValueError('return does not satisfy the decision budget')

    @staticmethod
    def _admission_lease_matches(saved_json: str, lease: ExecutionLease, *, before: bool) -> bool:
        try:
            saved = ExecutionLease.from_dict(json.loads(saved_json))
            if encode_json(saved.to_dict()) != saved_json:
                return False
            identity = lambda item: (item.execution_id, item.lease_id, item.owner, item.attempt, item.fence)
            return identity(saved) == identity(lease) and (saved.revision <= lease.revision if before else saved.revision >= lease.revision)
        except (TypeError, ValueError, KeyError, RecursionError):
            return False

    def _assert_completion_admission(self, connection, lease: ExecutionLease) -> None:
        """Gate marked claims on a separately committed exact registration.

        Unmarked claims retain legacy behavior and carry no ordering proof.
        Caller must hold the entry transaction and have checked the live lease.
        """
        marker = connection.execute(
            "SELECT CASE WHEN typeof(protocol_version)='integer' THEN protocol_version END,"
            "CASE WHEN typeof(lease_json)='text' AND "
            "length(CAST(lease_json AS BLOB))<=16384 THEN lease_json END "
            "FROM kernel_completion_admissions WHERE execution_id=? AND attempt=? AND fence=?",
            (lease.execution_id, lease.attempt, lease.fence)).fetchone()
        event = connection.execute(
            "SELECT CASE WHEN typeof(data_json)='text' AND length(CAST(data_json AS BLOB))<=16384 "
            "THEN data_json END FROM kernel_events WHERE execution_id=? AND event_type='started' "
            "ORDER BY revision DESC LIMIT 1", (lease.execution_id,)).fetchone()
        try:
            data = json.loads(event[0]) if event is not None else None
            if (type(data) is not dict or type(data.get('attempt')) is not int
                    or type(data.get('fence')) is not int
                    or data['attempt'] != lease.attempt or data['fence'] != lease.fence):
                raise ValueError('started event does not identify current claim')
            protocol = data.get('completion_admission_version')
            if ('completion_admission_version' in data and
                    (type(protocol) is not int or protocol != 1)):
                raise ValueError('unsupported admission provenance')
        except (TypeError, ValueError, KeyError) as error:
            raise StorageIsolationError('completion admission claim provenance is unavailable') from error
        if marker is None:
            if protocol is not None:
                raise StorageIsolationError('completion admission marker is unavailable')
            return
        if protocol != 1:
            raise StorageIsolationError('completion admission claim provenance differs')
        if marker[0] != 1 or not self._admission_lease_matches(marker[1], lease, before=True):
            raise StorageIsolationError('completion admission lease differs')
        intent = connection.execute(
            "SELECT CASE WHEN typeof(lease_json)='text' AND length(CAST(lease_json AS BLOB))<=16384 "
            "THEN lease_json END, " + ", ".join(
                "CASE WHEN typeof({0})='text' AND length(CAST({0} AS BLOB))<=4096 THEN {0} END".format(name)
                for name in ('intent_id', 'kernel_store_id', 'runtime_source_id', 'journal_path', 'journal_incarnation_id')) +
            " FROM kernel_completion_intents "
            "WHERE execution_id=? AND attempt=? AND fence=?",
            (lease.execution_id, lease.attempt, lease.fence)).fetchone()
        if (intent is None or not self._admission_lease_matches(intent[0], lease, before=True)
                or not self._admission_lease_matches(intent[0], ExecutionLease.from_dict(json.loads(marker[1])), before=False)):
            raise StorageIsolationError('completion admission requires exact committed registration')
        try:
            for value in intent[1:]:
                self._completion_intent_identifier(value, 'registration field')
            if (intent[2] != self._completion_clock_store_id or not os.path.isabs(intent[4])
                    or os.path.normpath(intent[4]) != intent[4]):
                raise ValueError('invalid registration binding')
        except (TypeError, ValueError) as error:
            raise StorageIsolationError('completion admission registration is malformed') from error

    @staticmethod
    def _completion_intent_identifier(value: Any, name: str, *, max_bytes: int = 4096) -> str:
        if (type(value) is not str or not value.strip() or '\x00' in value
                or len(value) > max_bytes or len(value.encode('utf-8')) > max_bytes):
            raise ValueError(f'completion intent {name} is invalid or oversized')
        return value

    def _register_completion_intent(self, lease: ExecutionLease, *, intent_id: str,
                                    kernel_store_id: str, runtime_source_id: str,
                                    journal_path: str, journal_incarnation_id: str,
                                    timeout_seconds: float) -> None:
        """Register immutable delivery identity; this grants no execution authority.

        The caller owns an already-open journal and supplies its canonical
        path. This method checks lexical normalization without filesystem I/O;
        it does not authenticate the journal or its claimed incarnation.
        New rows must precede handler entry. An exact existing row is only
        an idempotent identity match; it does not establish when an older row
        was registered.
        """
        duration = self._positive_duration(timeout_seconds, 'timeout_seconds')
        deadline = time.monotonic() + duration
        if type(lease) is not ExecutionLease:
            raise TypeError('completion intent requires ExecutionLease')
        for name in ('execution_id', 'lease_id', 'owner'):
            self._completion_intent_identifier(getattr(lease, name), 'lease ' + name)
        intent_id = self._completion_intent_identifier(intent_id, 'identity')
        kernel_store_id = self._completion_intent_identifier(kernel_store_id, 'store identity')
        runtime_source_id = self._completion_intent_identifier(runtime_source_id, 'runtime identity')
        journal_path = self._completion_intent_identifier(journal_path, 'journal path')
        journal_incarnation_id = self._completion_intent_identifier(journal_incarnation_id, 'journal incarnation')
        if not os.path.isabs(journal_path) or os.path.normpath(journal_path) != journal_path:
            raise ValueError('completion intent journal path must be absolute and normalized')
        lease_json = encode_json(lease.to_dict())
        if len(lease_json.encode('utf-8')) > 16384:
            raise ValueError('completion intent lease is oversized')
        expected = (intent_id, lease.execution_id, lease.attempt, lease.fence, lease_json,
                    kernel_store_id, runtime_source_id, journal_path, journal_incarnation_id)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('completion intent registration deadline elapsed')
        with self._transaction(timeout_seconds=remaining, strict_deadline=deadline) as (connection, timestamp):
            if self._control_deadline is not None:
                deadline = min(deadline, self._control_deadline)
            self._assert_lease(connection, lease, timestamp=timestamp, states={'running'})
            store = connection.execute(
                "SELECT CASE WHEN typeof(store_id)='text' AND length(CAST(store_id AS BLOB))<=4096 "
                "THEN store_id END FROM kernel_store_identity WHERE singleton=1").fetchone()
            if store is None or store[0] != kernel_store_id:
                raise CASConflictError('completion intent Kernel identity differs')
            try:
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                existing = connection.execute(
                    'SELECT CASE WHEN length(CAST(intent_id AS BLOB))<=4096 THEN intent_id END,'
                    'CASE WHEN length(CAST(execution_id AS BLOB))<=4096 THEN execution_id END,'
                    "CASE WHEN typeof(attempt)='integer' AND attempt>=1 THEN attempt END,"
                    "CASE WHEN typeof(fence)='integer' AND fence>=1 THEN fence END,"
                    'CASE WHEN length(CAST(lease_json AS BLOB))<=16384 THEN lease_json END,'
                    'CASE WHEN length(CAST(kernel_store_id AS BLOB))<=4096 THEN kernel_store_id END,'
                    'CASE WHEN length(CAST(runtime_source_id AS BLOB))<=4096 THEN runtime_source_id END,'
                    'CASE WHEN length(CAST(journal_path AS BLOB))<=4096 THEN journal_path END,'
                    'CASE WHEN length(CAST(journal_incarnation_id AS BLOB))<=4096 THEN journal_incarnation_id END '
                    'FROM kernel_completion_intents WHERE intent_id=? OR '
                    '(execution_id=? AND attempt=? AND fence=?) LIMIT 2',
                    (intent_id, lease.execution_id, lease.attempt, lease.fence)).fetchall()
            except sqlite3.OperationalError as error:
                if time.monotonic() >= deadline:
                    raise TimeoutError('completion intent registration deadline elapsed') from error
                raise
            finally:
                self._clear_completion_progress_handler(connection)
            if time.monotonic() >= deadline:
                raise TimeoutError('completion intent registration deadline elapsed')
            if existing:
                if len(existing) != 1 or tuple(existing[0]) != expected:
                    raise CASConflictError('completion intent identity conflicts')
            else:
                def require_unentered() -> None:
                    marker = connection.execute(
                        "SELECT CASE WHEN typeof(protocol_version)='integer' THEN protocol_version END,"
                        "CASE WHEN typeof(lease_json)='text' AND length(CAST(lease_json AS BLOB))<=16384 "
                        "THEN lease_json END FROM kernel_completion_admissions "
                        'WHERE execution_id=? AND attempt=? AND fence=?',
                        (lease.execution_id, lease.attempt, lease.fence)).fetchone()
                    if marker is not None:
                        if marker[0] != 1 or not self._admission_lease_matches(marker[1], lease, before=True):
                            raise StorageIsolationError('completion admission lease differs')
                        # The marker was created by this claim. Its exact
                        # registration is required before either entry gate.
                        return
                    row = connection.execute(
                        "SELECT CASE WHEN typeof(entry_state)='text' "
                        "AND length(CAST(entry_state AS BLOB))<=16 THEN entry_state END, "
                        "typeof(entry_attempt),typeof(entry_fence) "
                        "FROM kernel_execution_limits WHERE execution_id=?",
                        (lease.execution_id,)).fetchone()
                    if row is not None and tuple(row) != ('unentered', 'null', 'null'):
                        raise StorageIsolationError('completion intent pre-entry cannot be established')

                require_unentered()
                connection.execute('INSERT INTO kernel_completion_intents '
                    '(intent_id,execution_id,attempt,fence,lease_json,kernel_store_id,runtime_source_id,'
                    'journal_path,journal_incarnation_id) VALUES(?,?,?,?,?,?,?,?,?)', expected)
                self._precommit_authority_checks.append(require_unentered)
            self._precommit_authority_checks.append(
                lambda: self._assert_lease(connection, lease, timestamp=self._advance_clock(connection),
                                           states={'running'}))

    def _list_completion_intents(self, *, after_rowid: int | None = None,
                                 limit: int = 16, timeout_seconds: float,
                                 _exact_intent_id: str | None = None) -> list[dict[str, Any]]:
        """Read one bounded page; rowid is a transient, non-identity cursor.

        Restart at None after maintenance or restart and wrap for each scan.
        Malformed rows carry only a rowid and error, so they cannot starve later
        entries. Exact lookup rejects such a row instead of returning a hint.
        """
        duration = self._positive_duration(timeout_seconds, 'timeout_seconds')
        deadline = time.monotonic() + duration
        if type(limit) is not int or not 1 <= limit <= 32:
            raise ValueError('completion intent page limit must be between 1 and 32')
        if after_rowid is not None and (type(after_rowid) is not int
                or not -(1 << 63) <= after_rowid < (1 << 63)):
            raise ValueError('completion intent cursor must be a SQLite rowid')
        if _exact_intent_id is not None:
            self._completion_intent_identifier(_exact_intent_id, 'identity')
            if after_rowid is not None:
                raise ValueError('exact intent lookup cannot have a cursor')
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('completion intent inspection deadline elapsed')
        with self._control_lock(remaining):
            if self._control_deadline is not None:
                deadline = min(deadline, self._control_deadline)
            connection = self._connection
            try:
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                predicate = ('WHERE intent_id=?' if _exact_intent_id is not None else
                             'WHERE rowid>?' if after_rowid is not None else '')
                parameters = ((_exact_intent_id, limit) if _exact_intent_id is not None else
                              (after_rowid, limit) if after_rowid is not None else (limit,))
                rows = connection.execute(
                    "SELECT rowid AS scan_rowid,CASE WHEN typeof(intent_id)='text' AND length(CAST(intent_id AS BLOB))<=4096 THEN intent_id END AS intent_id,"
                    "CASE WHEN typeof(execution_id)='text' AND length(CAST(execution_id AS BLOB))<=4096 THEN execution_id END AS execution_id,"
                    "CASE WHEN typeof(attempt)='integer' AND attempt>=1 THEN attempt END AS attempt,"
                    "CASE WHEN typeof(fence)='integer' AND fence>=1 THEN fence END AS fence,"
                    "CASE WHEN typeof(lease_json)='text' AND length(CAST(lease_json AS BLOB))<=16384 THEN lease_json END AS lease_json,"
                    "CASE WHEN typeof(kernel_store_id)='text' AND length(CAST(kernel_store_id AS BLOB))<=4096 THEN kernel_store_id END AS kernel_store_id,"
                    "CASE WHEN typeof(runtime_source_id)='text' AND length(CAST(runtime_source_id AS BLOB))<=4096 THEN runtime_source_id END AS runtime_source_id,"
                    "CASE WHEN typeof(journal_path)='text' AND length(CAST(journal_path AS BLOB))<=4096 THEN journal_path END AS journal_path,"
                    "CASE WHEN typeof(journal_incarnation_id)='text' AND length(CAST(journal_incarnation_id AS BLOB))<=4096 THEN journal_incarnation_id END AS journal_incarnation_id "
                    'FROM kernel_completion_intents ' + predicate + ' ORDER BY rowid LIMIT ?',
                    parameters).fetchall()
                result = []
                for row in rows:
                    if time.monotonic() >= deadline:
                        raise TimeoutError('completion intent inspection deadline elapsed')
                    item = dict(row)
                    malformed = False
                    try:
                        for key in ('intent_id', 'execution_id', 'kernel_store_id', 'runtime_source_id',
                                    'journal_path', 'journal_incarnation_id'):
                            self._completion_intent_identifier(item[key], key)
                        saved_lease = ExecutionLease.from_dict(json.loads(item['lease_json']))
                        malformed = ((saved_lease.execution_id, saved_lease.attempt, saved_lease.fence) !=
                                     (item['execution_id'], item['attempt'], item['fence']) or
                                     not os.path.isabs(item['journal_path']) or
                                     os.path.normpath(item['journal_path']) != item['journal_path'])
                    except (TypeError, ValueError, KeyError, RecursionError):
                        malformed = True
                    if malformed:
                        if _exact_intent_id is not None:
                            raise StorageIsolationError('completion intent row is malformed or oversized')
                        result.append({'scan_rowid': item['scan_rowid'], 'error': 'malformed_or_oversized'})
                        continue
                    result.append(item)
                if time.monotonic() >= deadline:
                    raise TimeoutError('completion intent inspection deadline elapsed')
                if self._connection is not connection:
                    raise StorageIsolationError('completion intent connection changed')
                return result
            except sqlite3.OperationalError as error:
                if time.monotonic() >= deadline:
                    raise TimeoutError('completion intent inspection deadline elapsed') from error
                raise
            finally:
                self._clear_completion_progress_handler(connection)

    def _get_completion_intent(self, intent_id: str, *, timeout_seconds: float) -> dict[str, Any] | None:
        """Inspect an immutable registration independently of current lease state."""
        rows = self._list_completion_intents(_exact_intent_id=intent_id, limit=1,
                                             timeout_seconds=timeout_seconds)
        return rows[0] if rows else None

    def _inspect_completion_delivery_authority_row(self, connection, intent_id: str, row, store, deadline: float) -> dict[str, Any]:
        columns = ('registration_json', 'return_json', 'decision_json',
                   'decision_budget_json', 'decision_clock_json')
        try:
            if row['protocol_version'] != 1:
                raise ValueError('unsupported authority version')
            execution_id = self._completion_intent_identifier(row['execution_id'], 'execution identity')
            if row['attempt'] is None or row['fence'] is None:
                raise ValueError('invalid authority generation')
            result = {'protocol_version': 1}
            for key in columns:
                value = json.loads(row[key])
                if type(value) is not dict or encode_json(value) != row[key]:
                    raise ValueError('noncanonical authority fact')
                result[key.removesuffix('_json')] = value
            registration = result['registration']
            registration_fields = ('intent_id', 'execution_id', 'attempt', 'fence', 'lease_json',
                'kernel_store_id', 'runtime_source_id', 'journal_path', 'journal_incarnation_id')
            if set(registration) != set(registration_fields):
                raise ValueError('invalid registration fields')
            if (registration['intent_id'], registration['execution_id'], registration['attempt'], registration['fence']) != (
                    intent_id, execution_id, row['attempt'], row['fence']):
                raise ValueError('registration identity differs')
            for name in ('intent_id', 'execution_id', 'kernel_store_id', 'runtime_source_id', 'journal_path', 'journal_incarnation_id'):
                self._completion_intent_identifier(registration[name], name)
            if (not os.path.isabs(registration['journal_path']) or
                    os.path.normpath(registration['journal_path']) != registration['journal_path']):
                raise ValueError('registration path differs')
            if store is None or store[0] != registration['kernel_store_id']:
                raise ValueError('committed Kernel identity differs')
            lease_json = registration['lease_json']
            if (type(lease_json) is not str or len(lease_json.encode('utf-8')) > 16384):
                raise ValueError('registration lease is oversized')
            registration_lease = ExecutionLease.from_dict(json.loads(lease_json))
            if encode_json(registration_lease.to_dict()) != lease_json:
                raise ValueError('registration lease is noncanonical')
            fact = result['return']
            fields = {'outcome', 'completed_at', 'sample', 'envelope', 'view', 'lease'}
            boundary_return = (set(fact) == fields | {'capture_version'}
                               and type(fact['capture_version']) is int
                               and fact['capture_version'] in (2, 3))
            failure_return = boundary_return and fact['capture_version'] == 3
            if set(fact) != fields and not boundary_return:
                raise ValueError('invalid return fact fields')
            lease = ExecutionLease.from_dict(fact['lease'])
            if (lease.execution_id, lease.attempt, lease.fence) != (execution_id, row['attempt'], row['fence']):
                raise ValueError('return lease differs')
            witness = connection.execute(
                "SELECT CASE WHEN typeof(execution_id)='text' AND length(CAST(execution_id AS BLOB))<=4096 THEN execution_id END,"
                "CASE WHEN typeof(attempt)='integer' THEN attempt END,"
                "CASE WHEN typeof(fence)='integer' THEN fence END,"
                "CASE WHEN typeof(protocol_version)='integer' THEN protocol_version END,"
                "CASE WHEN typeof(lease_json)='text' AND length(CAST(lease_json AS BLOB))<=16384 THEN lease_json END,"
                "CASE WHEN typeof(return_json)='text' AND length(CAST(return_json AS BLOB))<=262144 THEN return_json END "
                "FROM kernel_completion_return_witness WHERE intent_id=?", (intent_id,)).fetchone()
            if (witness is None or tuple(witness) != (execution_id, lease.attempt, lease.fence, 1,
                    encode_json(lease.to_dict()), row['return_json'])):
                raise ValueError('return witness is missing or differs')
            if not self._admission_lease_matches(lease_json, lease, before=True):
                raise ValueError('registration and return leases differ')
            marker = connection.execute(
                'SELECT 1 FROM kernel_completion_admissions WHERE execution_id=? AND attempt=? AND fence=?',
                (execution_id, row['attempt'], row['fence'])).fetchone()
            if marker is None:
                raise ValueError('versioned claim marker missing')
            self._assert_completion_admission(connection, lease)
            live_registration = connection.execute(
                'SELECT ' + ','.join(
                    "CASE WHEN typeof({0})='text' AND length(CAST({0} AS BLOB))<={1} THEN {0} END AS {0}".format(name, 16384 if name == 'lease_json' else 4096)
                    if name not in ('attempt', 'fence') else
                    "CASE WHEN typeof({0})='integer' AND {0}>=1 THEN {0} END AS {0}".format(name)
                    for name in registration_fields) +
                ' FROM kernel_completion_intents WHERE intent_id=?', (intent_id,)).fetchone()
            if live_registration is None or encode_json(dict(live_registration)) != row['registration_json']:
                raise ValueError('committed registration differs')
            sample = ClockCheckpoint.from_dict(fact['sample'])
            envelope = BudgetEnvelope.from_dict(fact['envelope'])
            retained = envelope.recheckpoint(sample=sample)
            view = retained.view(sample=retained.checkpoint)
            if (encode_json(view.to_dict()) != encode_json(fact['view']) or
                    view.clock_status != 'trusted' or view.remaining_work_seconds is None or
                    view.remaining_work_seconds <= 0 or view.observed_at is None):
                raise ValueError('return budget observation differs')
            completed_at = self._number(fact['completed_at'], 'completed_at', minimum=0)
            if completed_at != view.observed_at or completed_at < sample.wall_at:
                raise ValueError('return timestamp differs from observation')
            decision = ExecutionResultV2.from_dict(result['decision'])
            outcome = fact['outcome']
            effects_valid = (type(outcome) is dict and
                (failure_return or
                (set(outcome) == {'kind', 'value'} if boundary_return else
                 type(outcome.get('effect_ids')) is list and
                 all(type(item) is str for item in outcome['effect_ids']) and
                 set(outcome['effect_ids']).issubset(decision.effect_ids))))
            matches = (self._failure_return_matches(outcome, decision) if failure_return else
                outcome.get('kind') == 'ok' and decision.status == 'succeeded' and
                encode_json(outcome.get('value')) == encode_json(decision.value))
            if (not effects_valid or not matches or decision.execution_id != execution_id or
                    (decision.attempt, decision.fence) != (row['attempt'], row['fence']) or
                    decision.completed_at != max(decision.started_at, completed_at) or
                    decision.completed_at > lease.expires_at):
                raise ValueError('return and decision differ')
            decision_budget = BudgetEnvelope.from_dict(result['decision_budget'])
            decision_clock = ClockCheckpoint.from_dict(result['decision_clock'])
            self._assert_completion_budget_lineage(envelope, decision_budget, execution_id, sample, decision_clock)
            if boundary_return:
                self._assert_boundary_return_budget(envelope, decision_budget, sample)
            decision_view = decision_budget.view(sample=decision_clock)
            if (decision_view.clock_status != 'trusted' or decision_view.remaining_work_seconds is None or
                    (not boundary_return and decision_view.remaining_work_seconds <= 0) or
                    decision_view.observed_at is None or
                    decision_view.observed_at > lease.expires_at):
                raise ValueError('decision budget is not authoritative')
            bounded = lambda name: "CASE WHEN typeof({0})='text' AND length(CAST({0} AS BLOB))<=262144 THEN {0} END AS {0}".format(name)
            terminal = connection.execute(
                "SELECT CASE WHEN typeof(state)='text' AND length(CAST(state AS BLOB))<=32 THEN state END AS state,"
                "CASE WHEN typeof(attempt)='integer' THEN attempt END AS attempt,"
                "CASE WHEN typeof(fence)='integer' THEN fence END AS fence,"
                "CASE WHEN typeof(started_at) IN ('real','integer') THEN started_at END AS started_at," +
                bounded('result_json') + ',' + bounded('command_json') +
                ' FROM kernel_executions WHERE execution_id=?', (execution_id,)).fetchone()
            if (terminal is None or terminal['state'] != decision.status or
                    (terminal['attempt'], terminal['fence']) != (lease.attempt, lease.fence) or
                    terminal['result_json'] != row['decision_json'] or
                    terminal['started_at'] != decision.started_at):
                raise ValueError('terminal result differs')
            command = ExecutionCommandV2.from_dict(json.loads(terminal['command_json']))
            if (command.execution_id != execution_id or
                    command.correlation_id != decision.correlation_id or
                    command.causation_id != decision.causation_id):
                raise ValueError('terminal command differs')
            authority_fields = ('lease_json', 'fact_json', 'decision_json', 'budget_json', 'clock_json')
            authority = connection.execute(
                "SELECT CASE WHEN typeof(state)='text' AND length(CAST(state AS BLOB))<=32 THEN state END AS state," +
                ','.join(bounded(name) for name in authority_fields) +
                ' FROM kernel_completion_authority WHERE execution_id=? AND attempt=? AND fence=?',
                (execution_id, lease.attempt, lease.fence)).fetchone()
            if (authority is None or authority['state'] != 'authorized' or
                    authority['lease_json'] != encode_json(lease.to_dict()) or
                    authority['fact_json'] != row['decision_json'] or
                    authority['decision_json'] != row['decision_json'] or
                    authority['budget_json'] != row['decision_budget_json'] or
                    authority['clock_json'] != row['decision_clock_json']):
                raise ValueError('completion decision authority differs')
        except (TypeError, ValueError, KeyError, RecursionError, OverflowError) as error:
            raise StorageIsolationError('completion authority is malformed or differs from committed bindings') from error
        if time.monotonic() >= deadline:
            raise TimeoutError('completion authority inspection deadline elapsed')
        return result

    def _get_completion_delivery_authority(self, intent_id: str, *, timeout_seconds: float) -> dict[str, Any] | None:
        """Inspect one committed authority and all its retained Kernel bindings.

        This does not establish journal delivery or handler cleanup. The
        return observation still requires the independently reviewed runtime
        capture boundary before it can establish an original return time.
        The separate witness detects a difference between retained records;
        coordinated modification of every witness cannot be detected here.
        """
        self._completion_intent_identifier(intent_id, 'identity')
        deadline = time.monotonic() + self._positive_duration(timeout_seconds, 'timeout_seconds')
        with self._control_lock(max(0, deadline - time.monotonic())):
            if self._control_deadline is not None:
                deadline = min(deadline, self._control_deadline)
            self._assert_connection_usable()
            if self._connection.in_transaction:
                raise StorageIsolationError('completion authority requires an idle connection')
            progress_connection = self._connection
            try:
                progress_connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                with self._read_snapshot() as connection:
                    if connection is not progress_connection:
                        raise StorageIsolationError('completion authority connection changed')
                    columns = ('registration_json', 'return_json', 'decision_json',
                               'decision_budget_json', 'decision_clock_json')
                    projection = ','.join(
                        "CASE WHEN typeof({0})='text' AND length(CAST({0} AS BLOB))<=262144 THEN {0} END AS {0}".format(name)
                        for name in columns)
                    row = connection.execute(
                        "SELECT CASE WHEN typeof(protocol_version)='integer' THEN protocol_version END AS protocol_version,"
                        "CASE WHEN typeof(execution_id)='text' AND length(CAST(execution_id AS BLOB))<=4096 THEN execution_id END AS execution_id,"
                        "CASE WHEN typeof(attempt)='integer' AND attempt>=1 THEN attempt END AS attempt,"
                        "CASE WHEN typeof(fence)='integer' AND fence>=1 THEN fence END AS fence," + projection +
                        ' FROM kernel_completion_delivery_authority WHERE intent_id=?', (intent_id,)).fetchone()
                    if time.monotonic() >= deadline:
                        raise TimeoutError('completion authority inspection deadline elapsed')
                    if row is None:
                        return None
                    store = connection.execute(
                        "SELECT CASE WHEN typeof(store_id)='text' AND length(CAST(store_id AS BLOB))<=4096 "
                        "THEN store_id END FROM kernel_store_identity WHERE singleton=1").fetchone()
                    return self._inspect_completion_delivery_authority_row(connection, intent_id, row, store, deadline)
            except sqlite3.OperationalError as error:
                if time.monotonic() >= deadline:
                    raise TimeoutError('completion authority inspection deadline elapsed') from error
                raise
            finally:
                self._clear_completion_progress_handler(progress_connection)

    def _get_completion_delivery_authorities(self, intent_ids, *, timeout_seconds: float) -> dict[str, Any]:
        """Batch-inspect committed authorities in one control-lock snapshot."""
        unique_ids = []
        seen = set()
        for iid in intent_ids:
            self._completion_intent_identifier(iid, 'identity')
            if iid not in seen:
                seen.add(iid)
                unique_ids.append(iid)
        if not unique_ids:
            return {}
        deadline = time.monotonic() + self._positive_duration(timeout_seconds, 'timeout_seconds')
        with self._control_lock(max(0, deadline - time.monotonic())):
            if self._control_deadline is not None:
                deadline = min(deadline, self._control_deadline)
            self._assert_connection_usable()
            if self._connection.in_transaction:
                raise StorageIsolationError('completion authority requires an idle connection')
            progress_connection = self._connection
            try:
                progress_connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                with self._read_snapshot() as connection:
                    if connection is not progress_connection:
                        raise StorageIsolationError('completion authority connection changed')
                    columns = ('registration_json', 'return_json', 'decision_json',
                               'decision_budget_json', 'decision_clock_json')
                    projection = ','.join(
                        "CASE WHEN typeof({0})='text' AND length(CAST({0} AS BLOB))<=262144 THEN {0} END AS {0}".format(name)
                        for name in columns)
                    placeholders = ','.join('?' for _ in unique_ids)
                    rows = connection.execute(
                        "SELECT CASE WHEN typeof(intent_id)='text' AND length(CAST(intent_id AS BLOB))<=4096 THEN intent_id END AS _intent_id,"
                        "CASE WHEN typeof(protocol_version)='integer' THEN protocol_version END AS protocol_version,"
                        "CASE WHEN typeof(execution_id)='text' AND length(CAST(execution_id AS BLOB))<=4096 THEN execution_id END AS execution_id,"
                        "CASE WHEN typeof(attempt)='integer' AND attempt>=1 THEN attempt END AS attempt,"
                        "CASE WHEN typeof(fence)='integer' AND fence>=1 THEN fence END AS fence," + projection +
                        f' FROM kernel_completion_delivery_authority WHERE intent_id IN ({placeholders})',
                        tuple(unique_ids),
                    ).fetchall()
                    if time.monotonic() >= deadline:
                        raise TimeoutError('completion authority inspection deadline elapsed')
                    if not rows:
                        return {iid: None for iid in unique_ids}
                    rows_by_id = {row['_intent_id']: row for row in rows if row['_intent_id'] is not None}
                    unmatched_malformed = len(rows_by_id) != len(rows)
                    store = connection.execute(
                        "SELECT CASE WHEN typeof(store_id)='text' AND length(CAST(store_id AS BLOB))<=4096 "
                        "THEN store_id END FROM kernel_store_identity WHERE singleton=1").fetchone()
                    results: dict[str, Any] = {}
                    for iid in unique_ids:
                        if time.monotonic() >= deadline:
                            raise TimeoutError('completion authority inspection deadline elapsed')
                        row = rows_by_id.get(iid)
                        if row is None:
                            results[iid] = (StorageIsolationError('completion authority is malformed or differs from committed bindings')
                                            if unmatched_malformed else None)
                            continue
                        try:
                            results[iid] = self._inspect_completion_delivery_authority_row(
                                connection, iid, row, store, deadline)
                        except TimeoutError:
                            raise
                        except sqlite3.OperationalError as error:
                            if time.monotonic() >= deadline:
                                raise TimeoutError('completion authority inspection deadline elapsed') from error
                            raise
                        except Exception as error:
                            results[iid] = error
                    return results
            except sqlite3.OperationalError as error:
                if time.monotonic() >= deadline:
                    raise TimeoutError('completion authority inspection deadline elapsed') from error
                raise
            finally:
                self._clear_completion_progress_handler(progress_connection)

    def _register_handler_completion_owner(self, lease: ExecutionLease, active, stopped, *, owner=None,
                                           _retry_until=None, _retry_check=None) -> object:
        """Bind a one-shot completion capability to the invoking worker."""
        if owner is None:
            owner = object()
        with self._control_lock(.1, _retry_until=_retry_until, _retry_check=_retry_check):
            self._handler_completion_owners[owner] = (lease, threading.get_ident(), active, stopped, {}, os.getpid(), {})
        return owner

    def _assert_boundary_return_owner_process(self, registered=None) -> None:
        if (self._delivery_connection_pid != os.getpid()
                or self._delivery_connection_owner is not self._connection
                or (registered is not None and (len(registered) < 6 or registered[5] != os.getpid()))):
            raise StorageIsolationError('boundary return owner or Kernel connection belongs to another process or connection')

    def _assert_boundary_capability_process(self, owner, captured_return) -> None:
        if captured_return is not None:
            registered = self._handler_completion_owners.get(owner)
            raw = None if registered is None else registered[4].get(captured_return)
            if raw is not None and json.loads(raw).get('capture_version') in (2, 3):
                self._assert_boundary_return_owner_process(registered)

    def _capture_owned_completion(self, owner: object, lease: ExecutionLease, context, outcome: dict):
        """Capture once on the owning thread; return an opaque one-shot capability.

        Runtime must call immediately after its handler returns and before it
        mutates the outcome; the Kernel itself takes the original clock sample.
        """
        from .context import HandlerContext
        from .completion_clock import _capture_completion_observation
        if (type(context) is not HandlerContext or context._kernel is not self
                or context.lease != lease or type(outcome) is not dict):
            raise StorageIsolationError('completion capture context differs')
        raw = encode_json(outcome)
        if len(raw.encode('utf-8')) > 256 * 1024:
            raise StorageIsolationError('completion return outcome is oversized')
        with self._control_lock(.1):
            registered = self._handler_completion_owners.get(owner)
            if (registered is None or registered[:2] != (lease, threading.get_ident())
                    or not registered[2].is_set() or registered[3].is_set() or registered[4]
                    or _runtime_owner_revoked(owner)):
                raise StorageIsolationError('completion capture owner unavailable')
        observation = _capture_completion_observation(context)
        if (observation.lease != lease or observation.sample is None or observation.envelope is None):
            raise StorageIsolationError('completion return observation unavailable')
        retained = observation.envelope.recheckpoint(sample=observation.sample)
        view = retained.view(sample=retained.checkpoint)
        if (view.clock_status != 'trusted' or view.remaining_work_seconds is None
                or view.remaining_work_seconds <= 0 or view.observed_at is None):
            raise StorageIsolationError('completion return observation is not authoritative')
        fact = encode_json({'outcome': json.loads(raw), 'completed_at': observation.completed_at,
            'sample': observation.sample.to_dict(), 'envelope': observation.envelope.to_dict(),
            'view': view.to_dict(), 'lease': lease.to_dict()})
        if len(fact.encode('utf-8')) > 256 * 1024:
            raise StorageIsolationError('completion return fact is oversized')
        token = object()
        with self._control_lock(.1):
            current = self._handler_completion_owners.get(owner)
            if (current is not registered or not current[2].is_set() or current[3].is_set()
                    or current[4] or _runtime_owner_revoked(owner)):
                raise StorageIsolationError('completion capture owner revoked')
            current[4][token] = fact
        return token, observation

    def _release_handler_completion_owner(self, owner: object, *, timeout_seconds: float = .1) -> None:
        with self._control_lock(timeout_seconds):
            self._handler_completion_owners.pop(owner, None)

    @staticmethod
    def _failure_return_matches(outcome, result):
        return (type(outcome) is dict and set(outcome) == {'kind', 'code', 'message', 'retryable', 'details'}
                and outcome['kind'] == 'error' and outcome['code'] == 'handler_error'
                and type(outcome['message']) is str and outcome['retryable'] is False
                and type(outcome['details']) is dict and set(outcome['details']) == {'exception_type'}
                and type(outcome['details']['exception_type']) is str
                and result.status == 'failed' and result.value is None and result.error is not None
                and encode_json({key: result.error.to_dict()[key] for key in
                    ('code', 'message', 'retryable', 'details')}) == encode_json({key: outcome[key]
                    for key in ('code', 'message', 'retryable', 'details')}))

    def _capture_owned_return(self, owner: object, lease: ExecutionLease, context, outcome: dict | None, *, failure: Exception | None = None, failure_slot: _FailureCaptureSlot | None = None, _work_deadline: float | None = None):
        """Capture a return before serialization or effect-list collection.

        The serialized value is observed after the sample; callers must not
        mutate it concurrently. A capability is granted only to the exact
        live worker, and it is not a completion or a durable receipt.
        """
        from .context import HandlerContext
        from .completion_clock import _capture_serialized_completion_observation
        if (_work_deadline is not None and (type(_work_deadline) not in (int, float)
                or not math.isfinite(_work_deadline))):
            raise ValueError('completion work deadline must be finite')
        self._assert_boundary_return_owner_process()
        if (type(context) is not HandlerContext or context._kernel is not self
                or context.lease != lease or (failure is None and (type(outcome) is not dict
                or set(outcome) != {'kind', 'value'} or outcome['kind'] != 'ok'))
                or (failure is not None and (outcome is not None or not isinstance(failure, Exception)))):
            raise StorageIsolationError('completion capture context differs')
        def check_wait_authority():
            # This unlocked lookup is only a stop hint; authorization and exact
            # identity are always checked again while holding the control lock.
            hint = self._handler_completion_owners.get(owner)
            if (_runtime_owner_revoked(owner) or (hint is not None
                    and (not hint[2].is_set() or hint[3].is_set()))):
                raise StorageIsolationError('completion capture owner unavailable')
            return projected_deadline()

        def projected_deadline():
            if _work_deadline is None:
                return None
            envelope = context._budget_envelope
            elapsed_sample = sample_clock(wall_time=envelope.checkpoint.wall_at)
            projected = envelope.deadline_monotonic(sample=elapsed_sample)
            return _work_deadline if projected is None else min(_work_deadline, projected)

        def control_admission(deadline=None):
            limit = projected_deadline()
            if limit is not None and deadline is not None:
                limit = min(limit, deadline)
            return self._control_lock(.1, _retry_until=limit,
                                      _retry_check=check_wait_authority)

        return_lock_owned = context._return_capture_lock._is_owned()
        try:
            if (not return_lock_owned and not context._return_capture_lock.acquire(timeout=.1)):
                raise TimeoutError('owned return boundary admission elapsed')
            with control_admission():
                registered = self._handler_completion_owners.get(owner)
                self._assert_boundary_return_owner_process(registered)
                if (registered is None or registered[:2] != (lease, threading.get_ident())
                        or not registered[2].is_set() or registered[3].is_set() or registered[4]
                        or _runtime_owner_revoked(owner)):
                    raise StorageIsolationError('completion capture owner unavailable')
                if context._owned_return_capture_started or context._return_budget_capture is not None:
                    raise StorageIsolationError('completion return boundary was already attempted')
                # A failed serialization or interrupted handoff cannot attach a
                # different outcome to this first observed return on a retry.
                context._owned_return_capture_started = True
                context._owned_return_capture_owner = owner
        finally:
            if not return_lock_owned and context._return_capture_lock._is_owned():
                context._return_capture_lock.release()
        def check_authority(deadline):
            # The monitor cannot take completion_gate while this capture is
            # active. Recheck the independent stop/revocation signals on every
            # short storage admission rather than holding shutdown until the
            # original work deadline.
            with control_admission(deadline):
                current = self._handler_completion_owners.get(owner)
                self._assert_boundary_return_owner_process(current)
                if (current is not registered or not current[2].is_set()
                        or current[3].is_set() or current[4]
                        or _runtime_owner_revoked(owner)):
                    raise StorageIsolationError('completion capture owner unavailable')

        effective_work_deadline = _work_deadline
        if effective_work_deadline is None:
            envelope = context._budget_envelope
            projected = envelope.deadline_monotonic(
                sample=sample_clock(wall_time=envelope.checkpoint.wall_at))
            if projected is not None and projected > time.monotonic() + .1:
                effective_work_deadline = projected
        observation = _capture_serialized_completion_observation(context,
            _boundary_owner=owner, _work_deadline=effective_work_deadline,
            _check_authority=check_authority)
        if (observation.lease != lease or observation.sample is None or observation.envelope is None):
            raise StorageIsolationError('completion return observation unavailable')
        retained = observation.envelope.recheckpoint(sample=observation.sample)
        view = retained.view(sample=retained.checkpoint)
        if (view.clock_status != 'trusted' or view.remaining_work_seconds is None
                or view.remaining_work_seconds <= 0 or view.observed_at is None):
            raise StorageIsolationError('completion return observation is not authoritative')
        with control_admission():
            current = self._handler_completion_owners.get(owner)
            self._assert_boundary_return_owner_process(current)
            if (current is not registered or current[:2] != (lease, threading.get_ident())
                    or not current[2].is_set() or current[3].is_set() or current[4]
                    or _runtime_owner_revoked(owner)):
                raise StorageIsolationError('completion capture owner unavailable')
        if failure is not None:
            outcome = {'kind': 'error', 'code': 'handler_error', 'message': str(failure),
                       'retryable': False, 'details': {'exception_type': type(failure).__name__}}
        raw = encode_json(outcome)
        if len(raw.encode('utf-8')) > 256 * 1024:
            raise StorageIsolationError('completion return outcome is oversized')
        fact = encode_json({'capture_version': 3 if failure is not None else 2, 'outcome': json.loads(raw),
            'completed_at': observation.completed_at, 'sample': observation.sample.to_dict(),
            'envelope': observation.envelope.to_dict(), 'view': view.to_dict(), 'lease': lease.to_dict()})
        if len(fact.encode('utf-8')) > 256 * 1024:
            raise StorageIsolationError('completion return fact is oversized')
        token = object()
        with control_admission():
            current = self._handler_completion_owners.get(owner)
            self._assert_boundary_return_owner_process(current)
            if (current is not registered or not current[2].is_set() or current[3].is_set()
                    or current[4] or _runtime_owner_revoked(owner)):
                raise StorageIsolationError('completion capture owner revoked')
            if failure is not None and failure_slot is not None:
                if type(failure_slot) is not _FailureCaptureSlot:
                    raise StorageIsolationError('failure handoff slot differs')
                failure_slot._publish(fact, lease, self._completion_clock_store_id)
            current[4][token] = fact
            return_owner = context._return_budget_capture
            current[6][token] = (return_owner, return_owner._published_token,
                observation.sample, observation.envelope, fact)
        if failure is not None:
            return token, observation, outcome
        return token, observation

    def _assert_serialized_return_receipt(self, connection, owner, captured_return, lease, result):
        """Verify live provenance of an already durably ordered return.

        The immutable terminal authority remains the existing wire format;
        this private live binding only permits a later decision watermark.
        It never supplies admission, a new lease, or a different outcome.
        """
        from .budget_capture import _KernelBudgetCapture
        registered = self._handler_completion_owners.get(owner)
        binding = None if registered is None or len(registered) < 7 else registered[6].get(captured_return)
        if binding is None:
            raise StorageIsolationError('return observation precedes the committed clock floor')
        sample_owner, token, sample, envelope, fact_json = binding
        if (type(sample_owner) is not _KernelBudgetCapture or sample_owner.kernel is not self
                or sample_owner.execution_id != lease.execution_id
                or not sample_owner._serialized_mode or not sample_owner._serialized_sample_started
                or sample_owner._published_token != token or sample_owner._published is None
                or sample_owner._serialized_sample != sample or sample_owner._serialized_fact != envelope
                or type(token) is not str or not token or len(token.encode('utf-8')) > 4096
                or registered[:2] != (lease, threading.get_ident())
                or registered[4].get(captured_return) != fact_json):
            raise StorageIsolationError('serialized return receipt owner differs')
        self._assert_boundary_return_owner_process(registered)
        fact = json.loads(fact_json)
        if (fact.get('capture_version') not in (2, 3) or fact.get('lease') != lease.to_dict()
                or fact.get('sample') != sample.to_dict() or fact.get('envelope') != envelope.to_dict()
                or fact.get('completed_at') != max(sample.wall_at, envelope.checkpoint.wall_at)
                or result.completed_at != max(result.started_at, fact['completed_at'])):
            raise StorageIsolationError('serialized return receipt fact differs')
        receipt = connection.execute(
            'SELECT execution_id,kernel_store_id,CASE WHEN length(CAST(input_json AS BLOB))<=262144 '
            'THEN input_json END FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone()
        if (receipt is None or tuple(receipt) != (lease.execution_id, self._completion_clock_store_id,
                encode_json(envelope.to_dict())) or connection.execute(
                    'SELECT token FROM kernel_budget_samples WHERE token=?', (token,)).fetchone() is not None):
            raise StorageIsolationError('serialized return receipt is unavailable')

    def _retain_owned_handler_fact(self, owner: object, lease: ExecutionLease,
                                   outcome: dict[str, Any], *,
                                   _record_live_unknown_wrap: bool = False) -> None:
        """Durably retain a returned fact without granting a completion decision."""
        payload = encode_json({'source': 'thread_handler', 'outcome': outcome})
        if len(payload.encode('utf-8')) > 256 * 1024:
            raise StorageIsolationError('handler fact exceeds the bounded receipt size')
        with self._transaction(timeout_seconds=.1, _observe_clock=False) as (connection, timestamp):
            registered = self._handler_completion_owners.get(owner)
            if (registered is None or registered[:2] != (lease, threading.get_ident())
                    or _runtime_owner_revoked(owner)):
                raise StorageIsolationError('handler fact owner is unavailable')
            row = self._get_row(connection, lease.execution_id)
            if (row['attempt'], row['fence']) != (lease.attempt, lease.fence):
                raise StaleFenceError('handler fact belongs to an earlier attempt')
            limits = connection.execute(
                'SELECT * FROM kernel_execution_limits WHERE execution_id=?', (lease.execution_id,)).fetchone()
            if (limits is None or limits['entry_state'] != 'confirmed' or
                    (limits['entry_attempt'], limits['entry_fence']) != (lease.attempt, lease.fence)):
                raise StorageIsolationError('handler fact admission is unavailable')
            budget = self._run_budget(connection, lease.execution_id,
                BudgetEnvelope.from_dict(json.loads(limits['envelope_json'])))
            clock = outcome.get('completion_clock_proof')
            lease_json = encode_json(lease.to_dict())
            clock_json = encode_json(clock)
            existing = connection.execute(
                'SELECT lease_json,fact_json,clock_json,state,decision_json '
                'FROM kernel_completion_authority WHERE execution_id=? AND attempt=? AND fence=?',
                (lease.execution_id, lease.attempt, lease.fence)).fetchone()
            if existing is not None:
                # A lost COMMIT acknowledgement may leave the exact unknown
                # fact durable. Read it back in this writer transaction; do not
                # replace it, accept a conflicting fact, or imply a decision.
                if (existing['lease_json'] == lease_json and existing['fact_json'] == payload
                        and existing['clock_json'] == clock_json and existing['state'] == 'unknown'
                        and existing['decision_json'] is None):
                    if (_record_live_unknown_wrap
                            and isinstance(outcome, dict)
                            and outcome.get('kind') == 'error'
                            and outcome.get('code') == 'budget_clock_unknown'
                            and outcome.get('control_error') is True
                            and isinstance(clock, dict)
                            and hasattr(self, '_retained_unknown_budget_facts')):
                        self._retained_unknown_budget_facts[(lease.execution_id, lease.attempt, lease.fence)] = (
                            os.getpid(), self._connection, lease_json, payload, clock_json)
                    return
                raise StorageIsolationError('handler fact conflicts with existing completion authority')
            connection.execute('INSERT INTO kernel_completion_authority '
                '(execution_id,attempt,fence,lease_json,fact_json,decision_json,budget_json,clock_json,state,created_at) '
                'VALUES(?,?,?,?,?,NULL,?,?,?,?)', (lease.execution_id, lease.attempt, lease.fence,
                    lease_json, payload, encode_json(budget.to_dict()), clock_json, 'unknown', timestamp))
            if (_record_live_unknown_wrap
                    and isinstance(outcome, dict)
                    and outcome.get('kind') == 'error'
                    and outcome.get('code') == 'budget_clock_unknown'
                    and outcome.get('control_error') is True
                    and isinstance(clock, dict)
                    and hasattr(self, '_retained_unknown_budget_facts')):
                self._retained_unknown_budget_facts[(lease.execution_id, lease.attempt, lease.fence)] = (
                    os.getpid(), self._connection, lease_json, payload, clock_json)

    @staticmethod
    def _retained_wrap_outcome_matches(retained_fact_json: str, observed_outcome: dict[str, Any]) -> bool:
        try:
            retained = json.loads(retained_fact_json)
        except Exception:
            return False
        if not isinstance(retained, dict) or retained.get('source') != 'thread_handler':
            return False
        retained_outcome = retained.get('outcome')
        if not isinstance(retained_outcome, dict) or not isinstance(observed_outcome, dict):
            return False
        comparable = dict(observed_outcome)
        persisted = comparable.pop('persisted_effect_ids', None)
        if persisted is not None:
            if type(persisted) is not list or not all(type(item) is str for item in persisted):
                return False
            reported = retained_outcome.get('effect_ids', [])
            if (type(reported) is list and all(type(item) is str for item in reported)
                    and comparable.get('effect_ids') == list(dict.fromkeys(reported + persisted))):
                comparable['effect_ids'] = reported
        return encode_json(retained_outcome) == encode_json(comparable)

    def _has_live_retained_unknown_budget_wrap(self, lease: ExecutionLease,
                                               outcome: dict[str, Any]) -> bool:
        """Check process-local live ownership of a wrapped unknown-clock fact."""
        if getattr(self, '_connection_closed', False):
            return False
        facts = getattr(self, '_retained_unknown_budget_facts', None)
        if not isinstance(facts, dict) or not isinstance(outcome, dict):
            return False
        entry = facts.get((lease.execution_id, lease.attempt, lease.fence))
        if entry is None:
            return False
        pid, conn, lease_json, payload, clock_json = entry
        if (pid != os.getpid()
                or conn is not self._connection
                or getattr(self, '_delivery_connection_pid', None) != os.getpid()
                or getattr(self, '_delivery_connection_owner', None) is not self._connection):
            return False
        clock = outcome.get('completion_clock_proof')
        return (
            isinstance(clock, dict)
            and lease_json == encode_json(lease.to_dict())
            and self._retained_wrap_outcome_matches(payload, outcome)
            and clock_json == encode_json(clock)
        )

    def _resolve_live_unknown_budget_wrap_clock(
        self,
        lease: ExecutionLease,
        proof: Any,
        *,
        timeout_seconds: float = .1,
    ) -> tuple[float, BudgetEnvelope]:
        """Verify live-process clock bounds for a retained budget_clock_unknown wrap."""
        from .budget import BudgetClockUnknownError
        if type(proof) is not dict or set(proof) != {
                'lease', 'budget_envelope', 'sample', 'timeout_seconds'}:
            raise StorageIsolationError('completion clock proof is malformed')
        if ExecutionLease.from_dict(proof['lease']) != lease:
            raise StorageIsolationError('completion clock proof belongs to another lease')
        timeout = proof['timeout_seconds']
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= .1:
            raise StorageIsolationError('completion clock proof control bound is malformed')
        envelope = BudgetEnvelope.from_dict(proof['budget_envelope'])
        sample = ClockCheckpoint.from_dict(proof['sample'])
        captured = envelope.recheckpoint(sample=sample)
        original_floor = max(sample.wall_at, captured.checkpoint.wall_at)
        if original_floor > lease.expires_at:
            raise BudgetClockUnknownError('completion_clock_original_floor_unproven')
        with self._control_lock(timeout_seconds), self._read_snapshot() as connection:
            if connection.execute('SELECT token FROM kernel_budget_samples LIMIT 1').fetchone() is not None:
                raise BudgetClockUnknownError('global budget sample is unresolved')
            clock_row = connection.execute('SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()
            store_row = connection.execute('SELECT store_id FROM kernel_store_identity WHERE singleton=1').fetchone()
            if clock_row is None or store_row is None:
                raise StorageIsolationError('kernel clock or identity is missing')
            floor = float(clock_row[0])
            store_id = store_row[0]
            if floor > lease.expires_at:
                raise BudgetClockUnknownError('completion_clock_original_floor_unproven')
            if floor > original_floor:
                ack = getattr(self, '_completion_clock_ack', None)
                if (ack is None
                        or ack[0] is not self._connection
                        or ack[1] != store_id
                        or floor > ack[2]
                        or ack[3] != os.getpid()):
                    raise BudgetClockUnknownError('completion_clock_original_floor_unproven')
        return original_floor, captured

    def _complete_retained_unknown_budget_wrap(
        self,
        lease: ExecutionLease,
        result: ExecutionResultV2,
        original_outcome: dict[str, Any],
        *,
        budget_envelope: BudgetEnvelope,
        timeout_seconds: float = .1,
    ) -> ExecutionSnapshot:
        """Authorize a wrapped budget_clock_unknown terminal decision in its live Runtime."""
        return self._complete_result(
            lease,
            result,
            timeout_seconds=timeout_seconds,
            settlement=True,
            budget_envelope=budget_envelope,
            _retained_unknown_wrap=original_outcome,
        )

    def _retain_interrupted_owned_failure(self, owner: object, lease: ExecutionLease,
                                         interruption: BaseException) -> bool:
        """Retain a captured failure on its worker without authorizing a result."""
        with self._control_lock(.1):
            registered = self._handler_completion_owners.get(owner)
            self._assert_boundary_return_owner_process(registered)
            if (registered is None or registered[:2] != (lease, threading.get_ident())
                    or _runtime_owner_revoked(owner)):
                raise StorageIsolationError('interrupted failure owner is unavailable')
            captures = tuple(registered[4].values())
            if not captures:
                return False
            if len(captures) != 1:
                raise StorageIsolationError('interrupted failure capture is ambiguous')
            fact = json.loads(captures[0])
            if fact.get('capture_version') != 3:
                return False
            if fact.get('lease') != lease.to_dict():
                raise StorageIsolationError('interrupted failure lease differs')
        self._retain_owned_handler_fact(owner, lease, {
            'kind': 'handler_failure_unknown', 'reason': 'handler_failure_interrupted',
            'completion_time_known': False, 'captured_failure': fact,
            'failure_diagnostic': {'stage': 'worker_interrupted',
                                   'diagnostic_exception_type': type(interruption).__name__}})
        return True

    def _complete_owned_handler_result(self, owner: object, lease: ExecutionLease,
                                       result: ExecutionResultV2, *, authority_lock,
                                       captured_return: object | None = None,
                                       strict_deadline: float | None = None,
                                       _begin_failure: list | None = None,
                                       _completion_guard_failure: list | None = None) -> ExecutionSnapshot:
        # Runtime revocation takes this same lock before changing local
        # authority. Acquire it before the Kernel lock to preserve lock order.
        # Check inherited v2 capabilities before touching an inherited SQLite
        # connection or lifecycle lock. Legacy return facts are unchanged.
        self._assert_boundary_capability_process(owner, captured_return)
        with authority_lock:
            return self._complete_result(lease, result,
                                         timeout_seconds=.5 if (os.name == 'nt' and strict_deadline is None) else .1,
                                         handler_owner=owner, captured_return=captured_return,
                                         _owned_strict_deadline=strict_deadline,
                                         _begin_failure=_begin_failure,
                                         _completion_guard_failure=_completion_guard_failure)

    def _owned_handler_result_committed(self, lease: ExecutionLease,
                                        result: ExecutionResultV2) -> bool:
        """Resolve an ambiguous commit only from the exact atomic Kernel rows."""
        with self._control_lock(.1):
            if self._connection.in_transaction:
                # A failed COMMIT followed by failed rollback leaves this
                # connection able to read its own uncommitted writes.
                return False
            row = self._connection.execute(
                "SELECT a.lease_json,a.fact_json,a.decision_json,a.state,e.result_json "
                "FROM kernel_completion_authority a JOIN kernel_executions e "
                "ON e.execution_id=a.execution_id WHERE a.execution_id=? AND a.attempt=? AND a.fence=?",
                (lease.execution_id, lease.attempt, lease.fence)).fetchone()
            if row is None or row['state'] != 'authorized' or row['result_json'] is None:
                return False
            expected = encode_json(result.to_dict())
            return (row['lease_json'] == encode_json(lease.to_dict()) and
                    row['fact_json'] == expected and row['decision_json'] == expected and
                    row['result_json'] == expected)

    def _is_committed_retry_result(self, lease, result, revision, *, timeout_seconds):
        """Read an exact committed retry event; never authorize a completion."""
        if (type(lease) is not ExecutionLease or type(result) is not ExecutionResultV2
                or type(revision) is not int or revision <= lease.revision
                or (result.execution_id, result.attempt, result.fence) !=
                   (lease.execution_id, lease.attempt, lease.fence)):
            return False
        deadline = time.monotonic() + timeout_seconds
        with self._control_lock(timeout_seconds):
            if time.monotonic() >= deadline:
                raise TimeoutError('retry result proof budget elapsed')
            self._assert_connection_usable()
            if self._connection.in_transaction:
                return False
            connection = self._connection
            previous_length_limit = None
            try:
                # On supported sqlite bindings, reject oversized cells before
                # the VM materializes the event for its byte-length check.
                if hasattr(connection, 'setlimit') and hasattr(sqlite3, 'SQLITE_LIMIT_LENGTH'):
                    previous_length_limit = connection.getlimit(sqlite3.SQLITE_LIMIT_LENGTH)
                    connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, min(previous_length_limit, 260 * 1024))
                connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                with self._read_snapshot() as snapshot:
                    if snapshot is not connection:
                        return False
                    row = connection.execute(
                        'SELECT attempt,fence,revision FROM kernel_executions WHERE execution_id=?',
                        (lease.execution_id,)).fetchone()
                    if (row is None or row['revision'] < revision or row['attempt'] < lease.attempt
                            or row['attempt'] == lease.attempt and row['fence'] != lease.fence):
                        return False
                    event = connection.execute(
                        "SELECT length(CAST(data_json AS BLOB)) FROM kernel_events "
                        "WHERE execution_id=? AND revision=? AND event_type='retry_scheduled'",
                        (lease.execution_id, revision)).fetchone()
                    if event is None:
                        return False
                    if event[0] > 256 * 1024:
                        raise TimeoutError('retry result exceeds proof byte budget')
                    event = connection.execute(
                        "SELECT data_json FROM kernel_events WHERE execution_id=? AND revision=? "
                        "AND event_type='retry_scheduled'", (lease.execution_id, revision)).fetchone()
                    data = json.loads(event[0])
                    matched = (type(data) is dict and
                               encode_json(data.get('result')) == encode_json(result.to_dict()))
                    if time.monotonic() >= deadline:
                        raise TimeoutError('retry result proof budget elapsed')
                    return matched
            finally:
                try:
                    self._clear_completion_progress_handler(connection)
                finally:
                    if previous_length_limit is not None:
                        connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, previous_length_limit)

    def _is_committed_supervisor_result(self, lease: ExecutionLease, result: ExecutionResultV2,
                                       *, timeout_seconds: float, max_record_bytes: int = 256 * 1024,
                                       expected_budget: BudgetEnvelope | None = None,
                                       require_host_decision: bool = False) -> bool:
        """Inspect an exact already-committed result; never perform completion."""
        deadline = time.monotonic() + timeout_seconds
        with self._control_lock(timeout_seconds):
            if time.monotonic() >= deadline:
                raise TimeoutError('supervisor result proof budget elapsed')
            self._assert_connection_usable()
            if self._connection.in_transaction:
                raise StorageIsolationError("supervisor proof requires an idle connection")
            progress_connection = self._connection
            try:
                progress_connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                with self._read_snapshot() as connection:
                    if connection is not progress_connection:
                        raise StorageIsolationError('supervisor proof connection changed')
                    return self._committed_supervisor_retry_in_snapshot(lease, result, max_record_bytes, deadline,
                                                                       expected_budget, require_host_decision, connection)
            except sqlite3.OperationalError as exc:
                if time.monotonic() >= deadline:
                    raise TimeoutError('supervisor result proof budget elapsed') from exc
                raise
            finally:
                self._clear_completion_progress_handler(progress_connection)

    def _committed_supervisor_retry_in_snapshot(self, lease: ExecutionLease, result: ExecutionResultV2,
                                                max_record_bytes: int, deadline: float,
                                                expected_budget: BudgetEnvelope | None = None,
                                                require_host_decision: bool = False, connection=None) -> bool:
        def check_time():
            if time.monotonic() >= deadline:
                raise TimeoutError('supervisor result proof budget elapsed')

        row = connection.execute(
            'SELECT attempt,fence,state,length(CAST(result_json AS BLOB)) AS result_bytes '
            'FROM kernel_executions WHERE execution_id=?', (lease.execution_id,)).fetchone()
        if row is None:
            return False
        # Later claims or cancellation cannot erase this historical receipt.
        # A different fence at the same attempt is not this generation.
        if (row['attempt'] < lease.attempt or
                (row['attempt'] == lease.attempt and row['fence'] != lease.fence) or
                (row['attempt'] > lease.attempt and row['fence'] <= lease.fence)):
            return False
        obligation = connection.execute(
            'SELECT length(CAST(resolution_json AS BLOB)) FROM kernel_supervisor_obligations '
            'WHERE execution_id=? AND attempt=? AND fence=?',
            (lease.execution_id, lease.attempt, lease.fence)).fetchone()
        if obligation is None or obligation[0] is None:
            return False
        if obligation[0] > max_record_bytes:
            raise TimeoutError('supervisor resolution exceeds proof byte budget')
        obligation = connection.execute(
            'SELECT resolution_json FROM kernel_supervisor_obligations WHERE execution_id=? AND attempt=? AND fence=?',
            (lease.execution_id, lease.attempt, lease.fence)).fetchone()
        expected = {'source': 'sdk_confirmed_supervisor_cleanup', 'result_id': result.result_id,
                    'status': result.status}
        resolution = json.loads(obligation[0])
        host_decision = resolution.get('decision') if isinstance(resolution, dict) else None
        store = connection.execute(
            'SELECT store_id FROM kernel_store_identity WHERE singleton=1').fetchone()
        host_match = (expected_budget is not None and store is not None and
            isinstance(resolution, dict) and
            resolution.get('source') == 'host_verified_supervisor_result' and
            isinstance(resolution.get('principal'), str) and bool(resolution['principal'].strip()) and
            isinstance(host_decision, dict) and host_decision.get('cleanup') == 'confirmed' and
            host_decision.get('kernel_store_id') == store[0] and
            isinstance(host_decision.get('cleanup_evidence'), str) and
            bool(host_decision['cleanup_evidence'].strip()) and
            encode_json(host_decision.get('budget_envelope')) == encode_json(expected_budget.to_dict()) and
            encode_json(host_decision.get('lease')) == encode_json(lease.to_dict()) and
            encode_json(host_decision.get('result')) == encode_json(result.to_dict()))
        if require_host_decision and not host_match:
            return False
        if (resolution != expected and resolution != {**expected, 'source': 'sdk_supervisor_not_invoked'}
                and not host_match):
            return False
        check_time()
        if ((row['attempt'], row['fence']) == (lease.attempt, lease.fence)
                and row['state'] in TERMINAL_STATES and row['result_bytes'] is not None):
            if row['result_bytes'] > max_record_bytes:
                raise TimeoutError('terminal result exceeds proof byte budget')
            saved = json.loads(connection.execute('SELECT result_json FROM kernel_executions WHERE execution_id=?',
                                                        (lease.execution_id,)).fetchone()[0])
            check_time()
            matched = encode_json(saved) == encode_json(result.to_dict())
            check_time()
            if matched:
                return True
            if (isinstance(saved, dict) and saved.get('status') == 'dead'
                    and isinstance(saved.get('error'), dict)
                    and saved['error'].get('code') == 'retry_exhausted'
                    and isinstance(saved['error'].get('details'), dict)
                    and encode_json(saved['error']['details'].get('last_result')) == encode_json(result.to_dict())):
                check_time()
                return True
        event = connection.execute(
            "SELECT length(CAST(data_json AS BLOB)) FROM kernel_events WHERE execution_id=? AND revision=? "
            "AND event_type='retry_scheduled' LIMIT 1",
            (lease.execution_id, lease.revision + 1)).fetchone()
        if event is None:
            return False
        if event[0] > max_record_bytes:
            raise TimeoutError('retry event exceeds proof byte budget')
        event = connection.execute(
            "SELECT data_json FROM kernel_events WHERE execution_id=? AND revision=? "
            "AND event_type='retry_scheduled' LIMIT 1", (lease.execution_id, lease.revision + 1)).fetchone()
        data = json.loads(event[0])
        check_time()
        matched = isinstance(data, dict) and 'result' in data and encode_json(data['result']) == encode_json(result.to_dict())
        check_time()
        return matched

    def _terminal(
        self,
        connection: sqlite3.Connection,
        row: sqlite3.Row,
        result: ExecutionResultV2,
        *,
        event_type: str,
        timestamp: float,
    ) -> ExecutionSnapshot:
        parked = self._park_unfinished_effects(
            connection, row, timestamp, trigger=f"before_terminal:{event_type}"
        )
        if parked is not None:
            return parked
        target = reduce_state(
            row["state"],
            result.status,
            execution_id=row["execution_id"],
            revision=row["revision"],
            lease_id=row["lease_id"],
            fence=row["fence"],
        )
        revision = row["revision"] + 1
        cursor = connection.execute(
            """UPDATE kernel_executions
               SET state = ?, result_json = ?, lease_id = NULL, lease_owner = NULL,
                   lease_expires_at = NULL, started_at = ?, recovery_effect_id = NULL,
                   recovery_target_state = NULL, recovery_reason = NULL,
                   revision = ?, updated_at = ?
               WHERE execution_id = ? AND state = ? AND revision = ?""",
            (
                target,
                encode_json(result.to_dict()),
                result.started_at,
                revision,
                timestamp,
                row["execution_id"],
                row["state"],
                row["revision"],
            ),
        )
        self._cas(cursor, "terminal result")
        self._mark_sync_boundary()
        self._event(
            connection,
            execution_id=row["execution_id"],
            revision=revision,
            event_type=event_type,
            from_state=row["state"],
            to_state=target,
            data={"result": result.to_dict()},
            timestamp=timestamp,
        )
        self._insert_result_outbox(connection, result, timestamp)
        return self._snapshot(self._get_row(connection, row["execution_id"]))

    @staticmethod
    def _dead_result(
        row: sqlite3.Row,
        command: ExecutionCommandV2,
        *,
        timestamp: float,
        code: str,
        message: str,
        details: dict[str, Any],
        result_id: Optional[str] = None,
        effect_ids: Optional[list[str]] = None,
    ) -> ExecutionResultV2:
        started_at = row["started_at"] if row["started_at"] is not None else timestamp
        return ExecutionResultV2(
            result_id=result_id or uuid.uuid4().hex,
            execution_id=row["execution_id"],
            status="dead",
            attempt=row["attempt"],
            fence=row["fence"],
            effect_ids=list(effect_ids or []),
            started_at=started_at,
            completed_at=timestamp,
            correlation_id=command.correlation_id,
            causation_id=command.causation_id,
            value=None,
            error=ExecutionError(
                code=code,
                message=message,
                retryable=False,
                details=details,
            ),
        )

    @staticmethod
    def _cancelled_result(
        row: sqlite3.Row,
        command: ExecutionCommandV2,
        *,
        timestamp: float,
        reason: str,
        effect_ids: list[str],
    ) -> ExecutionResultV2:
        """Build the one terminal result used by direct and recovered cancel."""

        started_at = row["started_at"] if row["started_at"] is not None else timestamp
        return ExecutionResultV2(
            result_id=uuid.uuid4().hex,
            execution_id=row["execution_id"],
            status="cancelled",
            attempt=row["attempt"],
            fence=row["fence"],
            effect_ids=effect_ids,
            started_at=started_at,
            completed_at=timestamp,
            correlation_id=command.correlation_id,
            causation_id=command.causation_id,
            value=None,
            error=ExecutionError(
                code="cancelled", message=reason, retryable=False, details={}
            ),
        )

    @staticmethod
    def _execution_effect_ids(
        connection: sqlite3.Connection,
        execution_id: str,
        *,
        states: frozenset[str] = frozenset({"committed"}),
    ) -> list[str]:
        rows = connection.execute(
            """SELECT effect_id, state FROM kernel_effects
               WHERE execution_id = ? ORDER BY effect_id""",
            (execution_id,),
        ).fetchall()
        return [row["effect_id"] for row in rows if row["state"] in states]

    def _validate_result(
        self,
        connection: sqlite3.Connection,
        row: sqlite3.Row,
        lease: ExecutionLease,
        result: ExecutionResultV2,
        timestamp: float,
        *,
        budget_envelope: BudgetEnvelope | None = None,
    ) -> ExecutionCommandV2:
        if type(result) is not ExecutionResultV2:
            raise TypeError("complete requires ExecutionResultV2")
        command = self._command(row["command_json"])
        if (
            result.execution_id != lease.execution_id
            or result.attempt != row["attempt"]
            or result.attempt != lease.attempt
            or result.fence != row["fence"]
            or result.fence != lease.fence
            or result.correlation_id != command.correlation_id
            or result.causation_id != command.causation_id
            or row["started_at"] != result.started_at
        ):
            raise StaleFenceError(
                "result identity, attempt, fence, or causal binding is stale",
                context={
                    "execution_id": lease.execution_id,
                    "result_attempt": result.attempt,
                    "lease_attempt": lease.attempt,
                    "current_attempt": row["attempt"],
                    "result_fence": result.fence,
                    "lease_fence": lease.fence,
                    "current_fence": row["fence"],
                },
            )
        accepted_at = timestamp
        if budget_envelope is not None:
            # Exact ownership and causal identity above precede SDK receipt
            # evidence. Its verified clock continuity can prove elapsed time
            # after rollback, without changing the lease or global wall clock.
            retained = self._tighten_completion_budget(connection, row, lease, budget_envelope)
            effective = retained.checkpoint.effective_time(sample_clock(wall_time=timestamp))
            if effective is not None:
                accepted_at = max(accepted_at, effective)
        if result.completed_at > accepted_at or result.completed_at > lease.expires_at:
            raise StaleFenceError(
                "result completion time is after acceptance or lease expiry",
                context={
                    "completed_at": result.completed_at,
                    "accepted_at": accepted_at,
                    "lease_expires_at": lease.expires_at,
                },
            )
        if result.effect_ids:
            rows = connection.execute(
                """SELECT effect_id, execution_id, state FROM kernel_effects
                   WHERE execution_id = ?""",
                (lease.execution_id,),
            ).fetchall()
            facts = {item["effect_id"]: item for item in rows}
            allowed = {"committed", "prepared", "performing", "indeterminate"}
            if any(
                effect_id not in facts or facts[effect_id]["state"] not in allowed
                for effect_id in result.effect_ids
            ):
                raise StaleFenceError(
                    "result references an absent, foreign, or resolved-not-applied effect"
                )
        return command

    @staticmethod
    def _retryable(result: ExecutionResultV2, command: ExecutionCommandV2) -> bool:
        if result.status == "failed":
            return bool(result.error and result.error.retryable)
        if result.status == "timed_out":
            return bool(
                result.error
                and result.error.retryable
                and command.retry_policy.retry_timeouts
            )
        return False

    def complete(self, lease: ExecutionLease, result: ExecutionResultV2, *,
                 timeout_seconds: float | None = None) -> ExecutionSnapshot:
        return self._complete_result(lease, result, timeout_seconds=timeout_seconds)

    def _restore_completion(self, lease: ExecutionLease, result: ExecutionResultV2, *,
                            timeout_seconds: float = .1) -> ExecutionSnapshot:
        """Settle a retained result without granting expired business authority.

        The exact lease, attempt, fence and revision must still own the row;
        completion must have happened before its original lease expiry. A
        cancel, reap or subsequent claim therefore wins over this receipt.
        """
        return self._complete_result(lease, result, timeout_seconds=timeout_seconds,
                                     settlement=True)

    def _complete_monitor_timeout(self, lease, result, *, budget_envelope, authority_check, strict_deadline,
                                  _thread_preentry=False):
        """Decide a live monitor timeout, atomically excluding new effects."""
        if type(result) is not ExecutionResultV2 or result.status != 'timed_out':
            raise TypeError('monitor completion requires a timeout result')
        if type(budget_envelope) is not BudgetEnvelope:
            raise TypeError('monitor completion requires its original budget')
        if not callable(authority_check):
            raise TypeError('monitor completion requires live authority')
        return self._complete_result(lease, result, timeout_seconds=.1,
            budget_envelope=budget_envelope,
            _owned_strict_deadline=strict_deadline,
            _monitor_authority_check=authority_check,
            _thread_preentry_timeout=_thread_preentry)

    @contextmanager
    def _preentry_sql_window(self, connection, deadline):
        try:
            connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
            yield
        finally:
            self._clear_completion_progress_handler(connection)

    def _complete_preentry_timeout(self, lease, result, *, authority_check, strict_deadline):
        """Decide now after a live supervisor proved pre-invocation containment."""
        if (type(result) is not ExecutionResultV2 or result.status != 'timed_out'
                or not callable(authority_check)):
            raise TypeError('preentry timeout requires a timeout and live authority')
        return self._complete_result(lease, result, timeout_seconds=.1,
            supervisor_cleanup_confirmed=True, _owned_strict_deadline=strict_deadline,
            _monitor_authority_check=authority_check, _preentry_timeout=True)

    def _complete_thread_preentry_failure(self, lease, result, *, authority_check, strict_deadline):
        """Settle an observed admission refusal with the live thread monitor."""
        if (type(result) is not ExecutionResultV2 or result.status != 'failed'
                or result.error.code != 'handler_entry_admission_failed' or not callable(authority_check)):
            raise TypeError('thread preentry failure requires a refusal and live authority')
        remaining = strict_deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('preentry decision window elapsed')
        return self._complete_result(lease, result, timeout_seconds=remaining,
            _owned_strict_deadline=strict_deadline, _monitor_authority_check=authority_check,
            _thread_preentry_failure=True)

    def _park_expired_monitor_effects(self, lease, *, budget_envelope, authority_check, strict_deadline):
        """Park exact unfinished effects for a live monitor, without completing a result."""
        if type(lease) is not ExecutionLease or type(budget_envelope) is not BudgetEnvelope:
            raise TypeError('monitor recovery requires an exact lease and budget')
        if not callable(authority_check):
            raise TypeError('monitor recovery requires live authority')
        if type(strict_deadline) not in (int, float) or not math.isfinite(strict_deadline):
            raise ValueError('monitor recovery requires a finite control deadline')
        with self._transaction(timeout_seconds=.1, strict_deadline=strict_deadline,
                               _observe_clock=False) as (connection, timestamp):
            try:
                connection.set_progress_handler(
                    lambda: int(time.monotonic() >= strict_deadline), 100)
                def check_time():
                    if time.monotonic() >= strict_deadline:
                        raise TimeoutError('monitor effect recovery control deadline elapsed')
                check_time()
                authority_check()
                row = self._assert_lease(connection, lease, timestamp=timestamp, states={'running'})
                key = (lease.execution_id, lease.lease_id, lease.attempt, lease.fence)
                if connection.execute(
                        "SELECT 1 FROM kernel_effects WHERE execution_id=? "
                        "AND state IN ('prepared','performing','indeterminate') "
                        "AND (lease_id IS NOT ? OR attempt IS NOT ? OR fence IS NOT ?) LIMIT 1",
                        key).fetchone():
                    raise StaleFenceError('unfinished effects belong to another generation')
                if not connection.execute(
                        "SELECT 1 FROM kernel_effects WHERE execution_id=? AND lease_id=? "
                        "AND attempt=? AND fence=? "
                        "AND state IN ('prepared','performing','indeterminate') LIMIT 1",
                        key).fetchone():
                    return None

                limits = connection.execute(
                    'SELECT * FROM kernel_execution_limits WHERE execution_id=?',
                    (lease.execution_id,)).fetchone()
                if (limits is None or limits['entry_state'] != 'confirmed' or
                        (limits['entry_attempt'], limits['entry_fence']) != (lease.attempt, lease.fence)):
                    raise StorageIsolationError('exact handler budget admission is unavailable')
                canonical = BudgetEnvelope.from_dict(json.loads(limits['envelope_json']))
                # Validate the supplied live envelope against the durable lineage,
                # but only durable constraints can prove the original expiration.
                merged, _ = self._merge_handler_entry_budget(
                    connection, row, lease, budget_envelope, completion=True)
                canonical = canonical.with_clock_floor(merged.checkpoint)
                # Current durable Run restrictions remain authoritative; never
                # inherit caller-only cutoffs as evidence of expiration.
                canonical = self._run_budget(connection, lease.execution_id, canonical)

                def check_expired_authority():
                    authority_check()
                    self._assert_budget_clock(connection, lease.execution_id)
                    now = self._advance_clock(connection)
                    self._assert_lease_row(row, lease, timestamp=now, states={'running'})
                    view = canonical.view(sample=sample_clock(wall_time=now))
                    if (view.clock_status != 'trusted' or view.observed_at is None
                            or view.remaining_work_seconds is None or view.remaining_work_seconds > 0
                            or view.observed_at >= lease.expires_at):
                        raise StorageIsolationError('monitor deadline or lease is not proven')

                check_expired_authority()
                def check_precommit_authority():
                    try:
                        check_time()
                        connection.set_progress_handler(
                            lambda: int(time.monotonic() >= strict_deadline), 100)
                        check_expired_authority()
                        check_time()
                    finally:
                        self._clear_completion_progress_handler(connection)
                self._precommit_authority_checks.append(check_precommit_authority)
                parked = self._park_unfinished_effects(
                    connection, row, self._advance_clock(connection), trigger='monitor_expired',
                    _check_control_deadline=check_time)
                if parked is None:
                    raise StorageIsolationError('unfinished monitor effects disappeared')
                return parked
            finally:
                # Remove interruption before transaction rollback/cleanup.
                self._clear_completion_progress_handler(connection)

    def _complete_sdk_result(self, lease: ExecutionLease, result: ExecutionResultV2, *,
                             budget_envelope: BudgetEnvelope | None,
                             timeout_seconds: float = .1,
                             settlement: bool = False,
                             supervisor_cleanup_confirmed: bool = False,
                             supervisor_not_invoked: bool = False,
                             supervisor_registration_uncertain: bool = False,
                             _settlement_handoff=None) -> ExecutionSnapshot:
        """Settle original SDK result and its observed budget in one transaction."""
        return self._complete_result(lease, result, timeout_seconds=timeout_seconds,
                                     settlement=settlement, budget_envelope=budget_envelope,
                                     supervisor_cleanup_confirmed=supervisor_cleanup_confirmed,
                                     supervisor_not_invoked=supervisor_not_invoked,
                                     supervisor_registration_uncertain=supervisor_registration_uncertain,
                                     _settlement_handoff=_settlement_handoff)

    def _retain_committed_settlement(self, connection, lease, result, completed, handoff, timestamp):
        producer, binding, evidence = handoff
        identity = (lease.execution_id, lease.attempt, lease.fence)
        row = connection.execute(
            "SELECT execution_id,attempt,fence,state FROM kernel_lifecycle_producers WHERE token=?",
            (producer,)).fetchone()
        if row is None or tuple(row)[:3] != identity or row["state"] != "open":
            raise StorageIsolationError("committed settlement producer does not own this generation")
        payload = {
            "journal": binding, "lease": lease.to_dict(), "result": result.to_dict(),
            "evidence": {**evidence, "execution_state": completed.state,
                         "execution_revision": completed.revision, "result_id": result.result_id},
        }
        encoded = encode_json(payload)
        # A terminal CAS can contribute one receipt beyond the producer's
        # diagnostic slots. The receipt has the original result's size contract.
        event_id = uuid.uuid4().hex
        self._authorize_lifecycle(connection, *identity, "append", timestamp, {
            "producer_id": producer, "event_id": event_id, "phase": _COMMITTED_SETTLEMENT_PHASE,
            "payload": payload,
        })
        connection.execute(
            "INSERT INTO kernel_lifecycle_outbox(token,event_id,phase,payload_json,delivered) VALUES(?,?,?,?,0)",
            (producer, event_id, _COMMITTED_SETTLEMENT_PHASE, encoded))
        self._lifecycle_insert_seq += 1

    def _assert_copied_legacy_connection_owner(self, expected_connection=None):
        if (self._completion_clock_connection_path is None or
                getattr(self, '_delivery_connection_pid', None) != os.getpid() or
                getattr(self, '_delivery_connection_owner', None) is not self._connection or
                (expected_connection is not None and expected_connection is not self._connection)):
            raise StorageIsolationError('copied legacy Kernel connection owner unavailable')

    def _complete_copied_legacy_result(self, lease: ExecutionLease, result: ExecutionResultV2, *,
                                       budget_envelope: BudgetEnvelope | None,
                                       timeout_seconds: float,
                                       supervisor_cleanup_confirmed: bool = False,
                                       supervisor_not_invoked: bool = False,
                                       supervisor_registration_uncertain: bool = False) -> ExecutionSnapshot:
        """Complete a caller-verified copied v4 result only for a legacy claim.

        The caller must separately verify immutable journal provenance and
        original evidence. This method checks the current claim and excludes
        delivery admissions/registrations in the same transaction as the CAS;
        it does not authenticate the journal or cleanup evidence itself.
        Already terminal executions require independent exact-result readback.
        """
        self._assert_copied_legacy_connection_owner()
        deadline = time.monotonic() + self._positive_duration(timeout_seconds, 'timeout_seconds')
        encoded = self._encode_copied_legacy_inputs(lease, result, budget_envelope, deadline)
        # Own immutable copies throughout validation and commit; callers may
        # still mutate nested values of the input objects concurrently.
        lease = ExecutionLease.from_dict(json.loads(encoded[0]))
        result = ExecutionResultV2.from_dict(json.loads(encoded[1]))
        budget_envelope = None if encoded[2] == 'null' else BudgetEnvelope.from_dict(json.loads(encoded[2]))
        remaining = deadline-time.monotonic()
        if remaining <= 0:
            raise TimeoutError('copied legacy completion deadline elapsed')
        return self._complete_result(lease, result, timeout_seconds=remaining,
                                     settlement=True, budget_envelope=budget_envelope,
                                     supervisor_cleanup_confirmed=supervisor_cleanup_confirmed,
                                     supervisor_not_invoked=supervisor_not_invoked,
                                     supervisor_registration_uncertain=supervisor_registration_uncertain,
                                     _copied_legacy_only=True, _copied_legacy_encoded=encoded,
                                     _copied_legacy_deadline=deadline)

    @staticmethod
    def _encode_copied_legacy_inputs(lease, result, budget, deadline):
        # Own bounded copies before contract to_dict/from_dict can traverse any
        # caller-mutable result values or effect IDs.
        from .settlement import _activated_json
        if type(lease) is not ExecutionLease or type(result) is not ExecutionResultV2:
            raise TypeError('copied legacy witness requires exact lease and result')
        if budget is not None and type(budget) is not BudgetEnvelope:
            raise TypeError('copied legacy witness requires an exact budget or None')
        if (result.execution_id, result.attempt, result.fence) != (lease.execution_id, lease.attempt, lease.fence):
            raise ValueError('copied legacy result identity differs')
        error = result.error
        if error is not None and type(error) is not ExecutionError:
            raise TypeError('copied legacy error must be exact')
        error_wire = None if error is None else {
            'code': error.code, 'message': error.message, 'retryable': error.retryable,
            'details': error.details, 'schema_version': error.schema_version}
        result_wire = {'result_id': result.result_id, 'execution_id': result.execution_id,
            'status': result.status, 'attempt': result.attempt, 'fence': result.fence,
            'effect_ids': result.effect_ids, 'started_at': result.started_at,
            'completed_at': result.completed_at, 'correlation_id': result.correlation_id,
            'causation_id': result.causation_id, 'value': result.value,
            'error': error_wire, 'schema_version': result.schema_version}
        budget_wire = None
        if budget is not None:
            constraints = []
            for constraint in budget.constraints:
                if time.monotonic() >= deadline:
                    raise TimeoutError('copied legacy encoding deadline elapsed')
                if len(constraints) >= 262144:
                    raise ValueError('copied legacy budget exceeds bound')
                constraints.append(constraint.to_dict())
            budget_wire = {'schema_version': 1, 'constraints': constraints,
                           'checkpoint': budget.checkpoint.to_dict(), 'started_at': budget.started_at}
        nodes = 0
        size = 0
        active = set()
        def snapshot(value, depth=0):
            nonlocal nodes, size
            if time.monotonic() >= deadline:
                raise TimeoutError('copied legacy encoding deadline elapsed')
            nodes += 1
            if nodes > 262144 or depth > 64:
                raise ValueError('copied legacy evidence exceeds structural bound')
            kind = type(value)
            if kind is str:
                if len(value) > 262144 - size:
                    raise ValueError('copied legacy evidence exceeds byte bound')
                size += len(value.encode('utf-8')) + 2
            elif kind in (dict, list):
                marker = id(value)
                if marker in active:
                    raise ValueError('copied legacy evidence is cyclic')
                active.add(marker)
                try:
                    if kind is list:
                        value = [snapshot(item, depth + 1) for item in value]
                    else:
                        copied = {}
                        for key, item in value.items():
                            if type(key) is not str:
                                raise ValueError('copied legacy evidence has a non-string key')
                            copied[snapshot(key, depth + 1)] = snapshot(item, depth + 1)
                        value = copied
                finally:
                    active.remove(marker)
            elif value is None or kind in (bool, int, float):
                if kind is int and value.bit_length() > 16384:
                    raise ValueError('copied legacy integer exceeds bound')
                size += 1
            else:
                raise ValueError('copied legacy evidence is not JSON')
            if size > 262144:
                raise ValueError('copied legacy evidence exceeds byte bound')
            return value
        owned = snapshot([lease.to_dict(), result_wire, budget_wire])
        return tuple(_activated_json(value, deadline) for value in owned)

    def _write_copied_legacy_witness(self, connection, lease, encoded, row, snapshot, deadline, supervisor_flags):
        """Write only after the result transition and its event exist in this transaction."""
        if snapshot.state == 'recovery_required':
            return snapshot
        if time.monotonic() >= deadline:
            raise TimeoutError('copied legacy witness deadline elapsed')
        event = connection.execute('SELECT event_type,from_state,to_state,data_json,created_at FROM kernel_events '
            'WHERE execution_id=? AND revision=?', (lease.execution_id, row['revision'] + 1)).fetchone()
        if event is None or event['from_state'] != 'running' or event['to_state'] != snapshot.state:
            raise StorageIsolationError('copied legacy transition evidence unavailable')
        event_data = json.loads(event['data_json'])
        event_result = event_data.get('result') if type(event_data) is dict else None
        if event['event_type'] == 'retry_exhausted_dead' and type(event_result) is dict:
            event_result = (event_result.get('error') or {}).get('details', {}).get('last_result')
        if encode_json(event_result) != encoded[1]:
            raise StorageIsolationError('copied legacy transition result differs')
        store = connection.execute('SELECT store_id FROM kernel_store_identity WHERE singleton=1').fetchone()
        if store is None or type(store[0]) is not str or not store[0] or len(store[0].encode('utf-8')) > 4096:
            raise StorageIsolationError('copied legacy Kernel identity unavailable')
        from .settlement import _activated_json
        decision = _activated_json({'revision': row['revision'] + 1, 'event_type': event['event_type'],
            'state': event['to_state'], 'data': event_data, 'created_at': event['created_at'],
            'supervisor_flags': list(supervisor_flags)}, deadline)
        if sum(len(value.encode('utf-8')) for value in (store[0], *encoded, decision)) > 256 * 1024:
            raise ValueError('copied legacy witness exceeds readback bound')
        connection.execute('INSERT INTO kernel_copied_legacy_witness '
            '(execution_id,attempt,fence,protocol_version,store_id,lease_json,result_json,budget_json,decision_json) '
            'VALUES(?,?,?,?,?,?,?,?,?)', (lease.execution_id, lease.attempt, lease.fence, 1, store[0], *encoded, decision))
        return snapshot

    def _read_copied_legacy_witness(self, lease, result, *, budget_envelope, timeout_seconds,
                                    max_bytes=256 * 1024, supervisor_cleanup_confirmed=False,
                                    supervisor_not_invoked=False, supervisor_registration_uncertain=False):
        """Read an exact prior copied-result decision; absence is unknown.

        This never authenticates a journal record or authorizes a completion.
        """
        self._assert_copied_legacy_connection_owner()
        deadline = time.monotonic() + self._positive_duration(timeout_seconds, 'timeout_seconds')
        if type(max_bytes) is not int or not 1 <= max_bytes <= 256 * 1024:
            raise ValueError('invalid copied legacy readback bound')
        flags = [supervisor_cleanup_confirmed, supervisor_not_invoked, supervisor_registration_uncertain]
        if any(type(item) is not bool for item in flags) or (flags[0] and flags[1]) or (flags[2] and not flags[1]):
            raise ValueError('invalid copied legacy supervisor flags')
        encoded = self._encode_copied_legacy_inputs(lease, result, budget_envelope, deadline)
        if sum(len(value.encode('utf-8')) for value in encoded) > max_bytes:
            raise ValueError('copied legacy inputs exceed bound')
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('copied legacy readback deadline elapsed')
        with self._control_lock(remaining):
            self._assert_connection_usable()
            self._assert_copied_legacy_connection_owner()
            progress_connection = self._connection
            try:
                progress_connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                with self._read_snapshot() as connection:
                    if connection is not progress_connection:
                        raise StorageIsolationError('copied legacy connection changed')
                    key = (lease.execution_id, lease.attempt, lease.fence)
                    sizes = connection.execute("SELECT typeof(protocol_version),protocol_version,"
                        "length(CAST(store_id AS BLOB))+length(CAST(lease_json AS BLOB))+"
                        "length(CAST(result_json AS BLOB))+length(CAST(budget_json AS BLOB))+"
                        "length(CAST(decision_json AS BLOB)) FROM kernel_copied_legacy_witness "
                        "WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
                    if sizes is None:
                        return None
                    if sizes[0] != 'integer' or sizes[1] != 1 or type(sizes[2]) is not int or sizes[2] > max_bytes:
                        raise StorageIsolationError('copied legacy witness malformed or oversized')
                    witness = connection.execute('SELECT store_id,lease_json,result_json,budget_json,decision_json '
                        'FROM kernel_copied_legacy_witness WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
                    store = connection.execute('SELECT store_id FROM kernel_store_identity WHERE singleton=1').fetchone()
                    if (store is None or type(store[0]) is not str or store[0] != witness['store_id'] or
                            tuple(witness[name] for name in ('lease_json','result_json','budget_json')) != encoded):
                        raise StorageIsolationError('copied legacy witness identity or evidence differs')
                    if (connection.execute('SELECT 1 FROM kernel_completion_admissions WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone() or
                            connection.execute('SELECT 1 FROM kernel_completion_intents WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()):
                        raise StorageIsolationError('copied legacy claim has delivery admission')
                    decision = json.loads(witness['decision_json'])
                    if (type(decision) is not dict or set(decision) != {'revision','event_type','state','data','created_at','supervisor_flags'} or
                            type(decision['revision']) is not int or decision['revision'] <= lease.revision or
                            type(decision['supervisor_flags']) is not list or
                            any(type(flag) is not bool for flag in decision['supervisor_flags']) or
                            decision['supervisor_flags'] != flags or
                            encode_json(decision) != witness['decision_json']):
                        raise StorageIsolationError('copied legacy witness decision malformed')
                    event = connection.execute("SELECT event_type,from_state,to_state,created_at,"
                        "CASE WHEN typeof(data_json)='text' AND length(CAST(data_json AS BLOB))<=? THEN data_json END AS data_json "
                        "FROM kernel_events WHERE execution_id=? AND revision=?", (max_bytes, lease.execution_id, decision['revision'])).fetchone()
                    if (event is None or event['from_state'] != 'running' or event['event_type'] != decision['event_type'] or
                            event['to_state'] != decision['state'] or event['created_at'] != decision['created_at'] or
                            event['data_json'] is None or encode_json(decision['data']) != event['data_json']):
                        raise StorageIsolationError('copied legacy witness transition differs')
                    output = decision['data'].get('result') if type(decision['data']) is dict else None
                    if decision['event_type'] == 'retry_exhausted_dead' and type(output) is dict:
                        output = (output.get('error') or {}).get('details', {}).get('last_result')
                    if encode_json(output) != encoded[1]:
                        raise StorageIsolationError('copied legacy witness result differs')
                    if time.monotonic() >= deadline:
                        raise TimeoutError('copied legacy readback deadline elapsed')
                    self._assert_copied_legacy_connection_owner()
                    return decision
            finally:
                self._clear_completion_progress_handler(progress_connection)

    def reconcile_supervisor_result(self, credential: Any, *, lease: ExecutionLease,
                                    result: ExecutionResultV2, budget_envelope: BudgetEnvelope,
                                    kernel_store_id: str, cleanup_evidence: str) -> ExecutionSnapshot:
        """Apply an independently host-verified original result and cleanup decision.

        A settlement journal observation alone is not authority. The configured
        verifier must authenticate the complete decision and its permission.
        """
        if type(lease) is not ExecutionLease or type(result) is not ExecutionResultV2:
            raise TypeError("reconciliation requires an exact lease and result")
        if type(budget_envelope) is not BudgetEnvelope:
            raise TypeError("reconciliation requires the original budget envelope")
        if type(cleanup_evidence) is not str or not cleanup_evidence.strip():
            raise ValueError("cleanup evidence must be non-empty")
        if type(kernel_store_id) is not str or not kernel_store_id.strip():
            raise ValueError("kernel store identity must be non-empty")
        decision = {"kernel_store_id": kernel_store_id, "lease": lease.to_dict(), "result": result.to_dict(),
                    "budget_envelope": budget_envelope.to_dict(), "cleanup": "confirmed",
                    "cleanup_evidence": cleanup_evidence}
        if len(encode_json(decision).encode("utf-8")) > 65536:
            raise ValueError("reconciliation decision exceeds its bound")
        return self._complete_result(lease, result, settlement=True, budget_envelope=budget_envelope,
                                     host_reconciliation=(credential, decision))

    def _complete_result(self, lease: ExecutionLease, result: ExecutionResultV2, *,
                         timeout_seconds: float | None = None,
                         settlement: bool = False,
                         budget_envelope: BudgetEnvelope | None = None,
                         supervisor_cleanup_confirmed: bool = False,
                         supervisor_not_invoked: bool = False,
                         supervisor_registration_uncertain: bool = False,
                         host_reconciliation: tuple[Any, dict] | None = None,
                         handler_owner: object | None = None,
                         captured_return: object | None = None,
                         _copied_legacy_only: bool = False, _copied_legacy_encoded=None,
                         _copied_legacy_deadline: float | None = None,
                         _owned_strict_deadline: float | None = None,
                         _monitor_authority_check=None,
                         _preentry_timeout: bool = False,
                         _thread_preentry_timeout: bool = False,
                         _thread_preentry_failure: bool = False,
                         _settlement_handoff=None,
                         _begin_failure: list | None = None,
                         _completion_guard_failure: list | None = None,
                         _retained_unknown_wrap: dict[str, Any] | None = None) -> ExecutionSnapshot:
        if type(lease) is not ExecutionLease:
            raise TypeError("complete requires ExecutionLease")
        if type(result) is not ExecutionResultV2:
            raise TypeError("complete requires ExecutionResultV2")
        if budget_envelope is not None and type(budget_envelope) is not BudgetEnvelope:
            raise TypeError("budget must be a BudgetEnvelope or None")
        if type(supervisor_cleanup_confirmed) is not bool:
            raise TypeError("supervisor_cleanup_confirmed must be a bool")
        if type(supervisor_not_invoked) is not bool or (supervisor_not_invoked and supervisor_cleanup_confirmed):
            raise TypeError("supervisor_not_invoked must be an exclusive bool")
        if type(supervisor_registration_uncertain) is not bool or (supervisor_registration_uncertain and not supervisor_not_invoked):
            raise TypeError("uncertain registration requires not-invoked proof")
        if _copied_legacy_only:
            self._assert_copied_legacy_connection_owner()
        if _retained_unknown_wrap is not None:
            if (not self._has_live_retained_unknown_budget_wrap(lease, _retained_unknown_wrap)
                    or result.status != 'failed' or result.error is None
                    or result.error.code != 'budget_clock_unknown' or result.error.retryable is not False):
                raise StorageIsolationError('retained unknown completion authority is unconfirmed')
        self._assert_boundary_capability_process(handler_owner, captured_return)
        thread_preentry = _thread_preentry_timeout or _thread_preentry_failure
        preentry_decision = _preentry_timeout or thread_preentry
        with self._transaction(timeout_seconds=timeout_seconds,
                               _observe_clock=handler_owner is None and not preentry_decision,
                               strict_deadline=_copied_legacy_deadline,
                               _begin_failure=_begin_failure,
                               _completion_work_deadline=_owned_strict_deadline) as (connection, timestamp), \
                (self._preentry_sql_window(connection, _owned_strict_deadline)
                 if preentry_decision else nullcontext()):
            if preentry_decision:
                if (_monitor_authority_check is None
                        or (not thread_preentry and not supervisor_cleanup_confirmed)
                        or (thread_preentry and (supervisor_cleanup_confirmed
                            or supervisor_not_invoked or handler_owner is not None
                            or host_reconciliation is not None or _preentry_timeout))
                        or settlement or result.status != ('failed' if _thread_preentry_failure else 'timed_out')):
                    raise StorageIsolationError('preentry decision requires live cleanup authority')
                row = self._assert_lease(connection, lease, timestamp=timestamp, states={'running'})
                self._assert_completion_admission(connection, lease)
                limits = connection.execute(
                    'SELECT * FROM kernel_execution_limits WHERE execution_id=?',
                    (lease.execution_id,)).fetchone()
                if (limits is None or limits['entry_state'] != 'pending'
                        or (limits['entry_attempt'], limits['entry_fence']) != (lease.attempt, lease.fence)):
                    raise StorageIsolationError('preentry decision requires exact pending admission')
                canonical = BudgetEnvelope.from_dict(json.loads(limits['envelope_json']))
                if (_thread_preentry_timeout and (type(budget_envelope) is not BudgetEnvelope
                        or budget_envelope.constraints != canonical.constraints
                        or budget_envelope.started_at != canonical.started_at)):
                    raise StorageIsolationError('thread preentry original budget differs')
                cutoff = next((item for item in canonical.constraints
                               if item.origin_id == 'execution:' + lease.execution_id), None)
                command = self._command(row['command_json'])
                if (not _thread_preentry_failure and (cutoff is None or cutoff.source != 'execution' or canonical.started_at is None
                        or not math.isclose(cutoff.deadline_at,
                            canonical.started_at + command.timeout_seconds, rel_tol=0, abs_tol=1e-6))):
                    raise StorageIsolationError('preentry original cutoff is unavailable')
                canonical = self._run_budget(connection, lease.execution_id, canonical)
                obligation = connection.execute(
                    'SELECT resolution_json FROM kernel_supervisor_obligations '
                    'WHERE execution_id=? AND attempt=? AND fence=?',
                    (lease.execution_id, lease.attempt, lease.fence)).fetchone()
                if not thread_preentry and (obligation is None or obligation[0] is not None):
                    raise StorageIsolationError('preentry supervisor obligation is unavailable')
                if thread_preentry and obligation is not None:
                    raise StorageIsolationError('thread preentry cannot replace a native supervisor')
                if connection.execute('SELECT 1 FROM kernel_effects WHERE execution_id=? LIMIT 1',
                                      (lease.execution_id,)).fetchone():
                    raise StorageIsolationError('preentry decision cannot have effects')

                def check_preentry_authority():
                    if time.monotonic() >= _owned_strict_deadline:
                        raise TimeoutError('preentry decision window elapsed')
                    _monitor_authority_check()
                    self._assert_budget_clock(connection, lease.execution_id)
                    if connection.execute('SELECT token FROM kernel_budget_samples LIMIT 1').fetchone():
                        raise StorageIsolationError('global budget sample is unresolved')
                    now = self._advance_clock(connection)
                    self._assert_lease_row(row, lease, timestamp=now, states={'running'})
                    view = canonical.view(sample=sample_clock(wall_time=now))
                    if (view.clock_status != 'trusted' or view.observed_at is None
                            or view.observed_at >= lease.expires_at):
                        raise StorageIsolationError('preentry cutoff or lease is not proven')
                    if _thread_preentry_failure:
                        if view.remaining_hard_seconds is not None and view.remaining_hard_seconds <= 0:
                            raise StorageIsolationError('preentry failure exceeded its hard deadline')
                    elif view.observed_at < cutoff.work_deadline_at:
                        raise StorageIsolationError('preentry cutoff or lease is not proven')
                    return view

                view = check_preentry_authority()
                timestamp = view.observed_at
                budget_envelope = canonical.recheckpoint(sample=sample_clock(wall_time=view.observed_at))
                result = replace(result, started_at=row['started_at'], completed_at=view.observed_at,
                                 effect_ids=[], error=replace(result.error, retryable=False))
                def check_preentry_commit():
                    with self._preentry_sql_window(connection, _owned_strict_deadline):
                        check_preentry_authority()
                self._precommit_authority_checks.append(check_preentry_commit)
            if _monitor_authority_check is not None:
                _monitor_authority_check()
                self._precommit_authority_checks.append(_monitor_authority_check)
                if connection.execute(
                        "SELECT 1 FROM kernel_effects WHERE execution_id=? "
                        "AND state IN ('prepared','performing','indeterminate') "
                        "AND (lease_id IS NOT ? OR attempt IS NOT ? OR fence IS NOT ?) LIMIT 1",
                        (lease.execution_id, lease.lease_id, lease.attempt, lease.fence)).fetchone():
                    raise StaleFenceError('unfinished effects belong to another generation')
            if _copied_legacy_only:
                self._assert_copied_legacy_connection_owner(connection)
                self._precommit_authority_checks.append(
                    lambda: self._assert_copied_legacy_connection_owner(connection))
                # This transaction also excludes a concurrent intent
                # registration. Check claim provenance as well as both tables:
                # a missing/corrupt marker is not proof of a legacy claim.
                self._assert_lease(connection, lease, timestamp=timestamp,
                                   states={'running'}, settlement=True)
                self._assert_completion_admission(connection, lease)
                key = (lease.execution_id, lease.attempt, lease.fence)
                if (connection.execute('SELECT 1 FROM kernel_completion_admissions '
                                       'WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
                        or connection.execute('SELECT 1 FROM kernel_completion_intents '
                                              'WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()):
                    raise StorageIsolationError('copied legacy recovery requires an unregistered legacy claim')
            authority_clock = None
            serialized_return_receipt = False
            if handler_owner is not None:
                def check_handler_owner():
                    registered = self._handler_completion_owners.get(handler_owner)
                    if (registered is None or registered[:2] != (lease, threading.get_ident()) or
                            not registered[2].is_set() or registered[3].is_set() or _runtime_owner_revoked(handler_owner)):
                        raise StorageIsolationError("handler completion owner was revoked")
                check_handler_owner()
                # Stop may race a transaction that already acquired its
                # gate. Abort before commit when that revocation is visible;
                # the runtime retains an unconfirmed handoff otherwise.
                self._precommit_authority_checks.append(check_handler_owner)
                # A sample from any execution can still advance the one
                # shared watermark. A later ACK must not rewrite history.
                if connection.execute("SELECT token FROM kernel_budget_samples LIMIT 1").fetchone() is not None:
                    error = StorageIsolationError("global budget sample is unresolved")
                    # This refusal precedes return-capability consumption and
                    # result writes. The evidence is provisional until all
                    # transaction and control cleanup has actually unwound.
                    if _completion_guard_failure is not None and not _completion_guard_failure:
                        _completion_guard_failure.append((error, connection))
                    raise error
                if timestamp > result.completed_at:
                    self._assert_serialized_return_receipt(connection, handler_owner, captured_return, lease, result)
                    serialized_return_receipt = True
                timestamp = self._advance_clock(connection)
                authority_clock = sample_clock(wall_time=timestamp)
            host_record = None
            if host_reconciliation is not None:
                credential, decision = host_reconciliation
                def verify_host():
                    try:
                        proof = self._authority_verifier(credential)
                        principal = proof["principal"]
                        store = connection.execute("SELECT store_id FROM kernel_store_identity WHERE singleton=1").fetchone()
                        if (type(principal) is not str or not principal.strip() or
                            store is None or store[0] != decision["kernel_store_id"] or
                            self._number(proof["expires_at"], "authority expiry", minimum=0.0) <= self._advance_clock(connection) or
                            encode_json(proof["supervisor_result_reconciliation"]) != encode_json(decision) or
                            not any(tuple(p) == (lease.execution_id, "kernel:reconcile_supervisor_result") for p in proof["permissions"])):
                            raise ValueError("reconciliation authority differs")
                        return principal
                    except Exception:
                        raise StorageIsolationError("host did not authenticate supervisor result reconciliation") from None
                principal = verify_host()
                def recheck_host():
                    if verify_host() != principal:
                        raise StorageIsolationError("supervisor result authority changed")
                self._precommit_authority_checks.append(recheck_host)
                host_record = encode_json({"source": "host_verified_supervisor_result", "principal": principal,
                                           "decision": decision})
                self._assert_budget_clock(connection, lease.execution_id)
                if budget_envelope.checkpoint.effective_time(sample_clock(wall_time=timestamp)) is None:
                    raise StorageIsolationError("reconciliation clock continuity is unknown")
            def resolve_supervisor():
                # An unacknowledged sample on this execution or an ancestor
                # fences cleanup resolution as well as future admission. The
                # check and resolution must share this transaction.
                self._assert_budget_clock(connection, lease.execution_id)
                key = (lease.execution_id, lease.attempt, lease.fence)
                obligation = connection.execute("SELECT resolution_json FROM kernel_supervisor_obligations "
                    "WHERE execution_id=? AND attempt=? AND fence=?", key).fetchone()
                if obligation is None:
                    if supervisor_registration_uncertain:
                        return
                    raise CASConflictError("exact supervisor obligation is unavailable")
                resolution = host_record or encode_json({"source": "sdk_supervisor_not_invoked" if supervisor_not_invoked else "sdk_confirmed_supervisor_cleanup", "result_id": result.result_id,
                                                         "status": result.status})
                if obligation[0] is not None and obligation[0] != resolution:
                    raise CASConflictError("supervisor obligation has a different resolution")
                connection.execute("UPDATE kernel_supervisor_obligations SET resolution_json=? WHERE execution_id=? "
                                   "AND attempt=? AND fence=? AND resolution_json IS NULL", (resolution, *key))
            row = self._get_row(connection, lease.execution_id)
            if host_record is not None:
                if (row["attempt"], row["fence"]) != (lease.attempt, lease.fence):
                    raise StaleFenceError("supervisor execution generation changed")
                obligation = connection.execute("SELECT resolution_json FROM kernel_supervisor_obligations "
                    "WHERE execution_id=? AND attempt=? AND fence=?",
                    (lease.execution_id, lease.attempt, lease.fence)).fetchone()
                if obligation is None:
                    raise CASConflictError("exact supervisor obligation is unavailable")
                if obligation[0] is not None:
                    if obligation[0] != host_record:
                        raise CASConflictError("supervisor obligation has a different resolution")
                    if row["state"] == "queued":
                        event = connection.execute("SELECT data_json FROM kernel_events WHERE execution_id=? "
                            "AND revision=? AND event_type='retry_scheduled' LIMIT 1",
                            (lease.execution_id, lease.revision + 1)).fetchone()
                        if event is None or encode_json(json.loads(event[0])["result"]) != encode_json(result.to_dict()):
                            raise CASConflictError("original retry receipt is unavailable")
                    elif row["state"] in TERMINAL_STATES:
                        saved = self._result(row["result_json"])
                        if saved is None or (saved.to_json() != result.to_json() and not (
                            saved.status == "dead" and saved.error is not None and
                            saved.error.code == "retry_exhausted" and
                            encode_json(saved.error.details.get("last_result")) == encode_json(result.to_dict())
                        )):
                            raise CASConflictError("reconciled terminal result is no longer current")
                    else:
                        raise CASConflictError("reconciled result is no longer current")
                    return self._snapshot(row)
            if _retained_unknown_wrap is not None:
                if (row["attempt"], row["fence"]) != (lease.attempt, lease.fence):
                    raise StaleFenceError("retained unknown completion generation changed")
                if connection.execute("SELECT token FROM kernel_budget_samples LIMIT 1").fetchone() is not None:
                    raise StorageIsolationError("global budget sample is unresolved")
                wrap_authority = connection.execute(
                    "SELECT lease_json,fact_json,clock_json,state,decision_json "
                    "FROM kernel_completion_authority WHERE execution_id=? AND attempt=? AND fence=?",
                    (lease.execution_id, lease.attempt, lease.fence),
                ).fetchone()
                if (wrap_authority is None
                        or wrap_authority["lease_json"] != encode_json(lease.to_dict())
                        or not self._retained_wrap_outcome_matches(wrap_authority["fact_json"], _retained_unknown_wrap)
                        or wrap_authority["clock_json"] != encode_json(_retained_unknown_wrap.get("completion_clock_proof"))):
                    raise StorageIsolationError("retained unknown completion fact differs")
                if row["state"] in TERMINAL_STATES:
                    if (wrap_authority["state"] != "authorized"
                            or wrap_authority["decision_json"] != encode_json(result.to_dict())):
                        raise StorageIsolationError("retained unknown completion decision differs")
                elif wrap_authority["state"] != "unknown" or wrap_authority["decision_json"] is not None:
                    raise StorageIsolationError("retained unknown completion authority is already decided")
            if row["state"] in TERMINAL_STATES:
                current = self._result(row["result_json"])
                # Dataclass/Python equality is not a wire identity: it folds
                # values such as 1, 1.0, and True together.  Duplicate
                # results must match the exact canonical contract payload.
                if current is not None and current.to_json() == result.to_json():
                    if budget_envelope is not None:
                        self._assert_budget_clock(connection, lease.execution_id)
                        # An earlier exact result receipt does not prove its
                        # independently retained floor reached Kernel storage.
                        self._validate_result(connection, row, lease, result, timestamp,
                                              budget_envelope=budget_envelope)
                    if supervisor_cleanup_confirmed or supervisor_not_invoked or host_record is not None:
                        if (row["attempt"], row["fence"]) != (lease.attempt, lease.fence):
                            raise CASConflictError("supervisor execution generation changed")
                        resolve_supervisor()
                    return self._snapshot(row)
                if current is not None and current.result_id == result.result_id:
                    raise ResultConflictError("duplicate result_id has different content")
                raise InvalidStateTransitionError(
                    lease.execution_id,
                    row["state"],
                    result.status,
                    revision=row["revision"],
                    lease_id=lease.lease_id,
                    fence=lease.fence,
                    reason="terminal state is immutable",
                )
            row = self._assert_lease(
                connection, lease, timestamp=timestamp, states={"running"},
                settlement=settlement,
            )
            if result.status == 'succeeded':
                # A marked claim must not be completed by an older caller that
                # does not produce its atomic return witness and delivery
                # authority. Resolve the claim event and marker inside this
                # same write transaction, before any business transition.
                self._assert_completion_admission(connection, lease)
                marked = connection.execute(
                    'SELECT 1 FROM kernel_completion_admissions '
                    'WHERE execution_id=? AND attempt=? AND fence=?',
                    (lease.execution_id, lease.attempt, lease.fence)).fetchone()
                if marked is not None and (handler_owner is None or captured_return is None):
                    raise StorageIsolationError('marked success requires owned delivery authority')
            self._authorize_managed_operation(
                connection,
                lease.execution_id,
                timestamp=timestamp,
                operation="execution completion",
                settlement=True,
            )
            if handler_owner is not None:
                limits = connection.execute(
                    "SELECT * FROM kernel_execution_limits WHERE execution_id=?", (lease.execution_id,)).fetchone()
                if (limits is None or limits['entry_state'] != 'confirmed' or
                    (limits['entry_attempt'], limits['entry_fence']) != (lease.attempt, lease.fence)):
                    raise StorageIsolationError("exact handler admission is unavailable")
                budget_envelope = self._run_budget(connection, lease.execution_id,
                    BudgetEnvelope.from_dict(json.loads(limits['envelope_json'])))
                boundary_return = False
                if captured_return is not None:
                    registered = self._handler_completion_owners.get(handler_owner)
                    captured = None if registered is None else registered[4].get(captured_return)
                    if captured is None:
                        raise StorageIsolationError('owned return capability unavailable')
                    try:
                        fact = json.loads(captured)
                        boundary_return = (type(fact.get('capture_version')) is int
                                           and fact['capture_version'] in (2, 3))
                        return_sample = ClockCheckpoint.from_dict(fact['sample'])
                        projected = BudgetEnvelope.from_dict(fact['envelope']).recheckpoint(
                            sample=return_sample).recheckpoint(sample=authority_clock)
                        budget_envelope = budget_envelope.with_clock_floor(projected.checkpoint)
                    except (ValueError, KeyError, TypeError, BudgetClockUnknownError) as error:
                        raise StorageIsolationError('return and decision clock lineage differs') from error
                view = budget_envelope.view(sample=authority_clock)
                if (view.clock_status != 'trusted' or view.remaining_work_seconds is None or
                    (not boundary_return and view.remaining_work_seconds <= 0) or view.observed_at is None or
                    view.observed_at > lease.expires_at):
                    raise StorageIsolationError("handler completion deadline is not proven")
                actual_effects = self._execution_effect_ids(connection, lease.execution_id,
                    states=frozenset({'committed', 'prepared', 'performing', 'indeterminate'}))
                if set(actual_effects) != set(result.effect_ids):
                    raise StorageIsolationError("handler effects changed during completion")
                if connection.execute("SELECT effect_id FROM kernel_effects WHERE execution_id=? "
                    "AND state IN ('prepared','performing','indeterminate') LIMIT 1",
                    (lease.execution_id,)).fetchone() is not None:
                    raise StorageIsolationError("handler effects remain unresolved")
            if budget_envelope is not None:
                # A retained completion floor cannot establish the current
                # clock while another sample on this lineage is unresolved.
                # Check in the same transaction as result publication even
                # when there is no proof permitting supervisor resolution.
                self._assert_budget_clock(connection, lease.execution_id)
            command = self._validate_result(connection, row, lease, result, timestamp,
                                            budget_envelope=budget_envelope)
            if handler_owner is not None:
                payload = encode_json(result.to_dict())
                if captured_return is not None:
                    registered = self._handler_completion_owners.get(handler_owner)
                    fact_json = None if registered is None else registered[4].get(captured_return)
                    if fact_json is None:
                        raise StorageIsolationError('owned return capability unavailable')
                    fact = json.loads(fact_json)
                    outcome = fact['outcome']
                    return_envelope = BudgetEnvelope.from_dict(fact['envelope'])
                    try:
                        self._assert_completion_budget_lineage(return_envelope, budget_envelope, lease.execution_id,
                            ClockCheckpoint.from_dict(fact['sample']), authority_clock)
                        if boundary_return:
                            self._assert_boundary_return_budget(return_envelope, budget_envelope,
                                ClockCheckpoint.from_dict(fact['sample']))
                    except ValueError as error:
                        raise StorageIsolationError('return and decision budget lineage differs') from error
                    returned_effects = outcome.get('effect_ids') if type(outcome) is dict else None
                    boundary_return = (type(fact.get('capture_version')) is int
                                       and fact['capture_version'] in (2, 3))
                    failure_return = boundary_return and fact['capture_version'] == 3
                    if boundary_return:
                        self._assert_boundary_return_owner_process(registered)
                    effects_valid = (True if failure_return else set(outcome) == {'kind', 'value'} if boundary_return and type(outcome) is dict
                        else type(returned_effects) is list and
                        all(type(item) is str for item in returned_effects) and
                        set(returned_effects).issubset(result.effect_ids))
                    matches = (self._failure_return_matches(outcome, result) if failure_return else
                        type(outcome) is dict and result.status == 'succeeded' and outcome.get('kind') == 'ok'
                        and encode_json(outcome.get('value')) == encode_json(result.value))
                    if (not matches
                            or not effects_valid
                            or result.started_at != row['started_at']
                            or result.completed_at != max(result.started_at, fact['completed_at'])):
                        raise StorageIsolationError('completion result differs from owned return')
                    self._assert_completion_admission(connection, lease)
                    marker = connection.execute(
                        'SELECT 1 FROM kernel_completion_admissions WHERE execution_id=? AND attempt=? AND fence=?',
                        (lease.execution_id, lease.attempt, lease.fence)).fetchone()
                    if marker is None:
                        raise StorageIsolationError('completion delivery requires versioned admission')
                    intent = connection.execute(
                        'SELECT intent_id,execution_id,attempt,fence,lease_json,kernel_store_id,runtime_source_id,'
                        'journal_path,journal_incarnation_id FROM kernel_completion_intents '
                        'WHERE execution_id=? AND attempt=? AND fence=?',
                        (lease.execution_id, lease.attempt, lease.fence)).fetchone()
                    if intent is None:
                        raise StorageIsolationError('completion delivery intent unavailable')
                    registration = encode_json(dict(intent))
                    def check_return_capability():
                        current = self._handler_completion_owners.get(handler_owner)
                        if (current is None or current[4].get(captured_return) != fact_json):
                            raise StorageIsolationError('owned return capability revoked')
                        if serialized_return_receipt:
                            self._assert_serialized_return_receipt(
                                connection, handler_owner, captured_return, lease, result)
                        if boundary_return:
                            self._assert_boundary_return_owner_process(current)
                            # The running lease was checked in this same write
                            # transaction, which excludes a competing fence or
                            # cancellation. Recheck its clock immediately
                            # before authorizing the transaction: validation
                            # above may itself have crossed the lease expiry.
                            # A stalled COMMIT can still finish later; this is
                            # an in-transaction decision, not proof of when
                            # the database became physically durable.
                            final_clock = sample_clock(wall_time=self._advance_clock(connection))
                            try:
                                final_budget = budget_envelope.recheckpoint(sample=final_clock)
                            except BudgetClockUnknownError as error:
                                raise StorageIsolationError('handler completion decision clock is unknown') from error
                            final_view = final_budget.view(sample=final_budget.checkpoint)
                            if (final_view.clock_status != 'trusted' or final_view.observed_at is None
                                    or final_view.observed_at >= lease.expires_at):
                                raise StorageIsolationError('handler completion lease expired before decision')
                    self._precommit_authority_checks.append(check_return_capability)
                    connection.execute('INSERT INTO kernel_completion_delivery_authority '
                        '(intent_id,execution_id,attempt,fence,protocol_version,registration_json,return_json,'
                        'decision_json,decision_budget_json,decision_clock_json) VALUES(?,?,?,?,?,?,?,?,?,?)',
                        (intent['intent_id'], lease.execution_id, lease.attempt, lease.fence, 1,
                         registration, fact_json, payload, encode_json(budget_envelope.to_dict()),
                         encode_json(authority_clock.to_dict())))
                    connection.execute('INSERT INTO kernel_completion_return_witness '
                        '(intent_id,execution_id,attempt,fence,protocol_version,lease_json,return_json) '
                        'VALUES(?,?,?,?,?,?,?)', (intent['intent_id'], lease.execution_id,
                         lease.attempt, lease.fence, 1, encode_json(lease.to_dict()), fact_json))
                connection.execute("INSERT INTO kernel_completion_authority "
                    "(execution_id,attempt,fence,lease_json,fact_json,decision_json,budget_json,clock_json,state,created_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)", (lease.execution_id, lease.attempt, lease.fence,
                    encode_json(lease.to_dict()), payload, payload, encode_json(budget_envelope.to_dict()),
                    encode_json(authority_clock.to_dict()), 'authorized', timestamp))
            parked = self._park_unfinished_effects(
                connection, row, timestamp, trigger=f"complete:{result.status}"
            )
            if parked is not None:
                return parked
            if _retained_unknown_wrap is not None:
                cursor = connection.execute(
                    "UPDATE kernel_completion_authority SET state='authorized', decision_json=? "
                    "WHERE execution_id=? AND attempt=? AND fence=? AND state='unknown' AND decision_json IS NULL",
                    (encode_json(result.to_dict()), lease.execution_id, lease.attempt, lease.fence),
                )
                self._cas(cursor, "retained unknown completion wrap decision")
            if supervisor_cleanup_confirmed or supervisor_not_invoked or host_record is not None:
                resolve_supervisor()
            managed_deadline_elapsed = False
            deadline = connection.execute(
                "SELECT c.deadline_at FROM kernel_managed_executions m "
                "JOIN kernel_run_controls c ON c.run_id=m.run_id "
                "WHERE m.execution_id=?", (lease.execution_id,),
            ).fetchone()
            if deadline is not None:
                managed_deadline_elapsed = deadline is not None and deadline[0] <= timestamp
            # A validated monitor timeout can prove a later time from elapsed
            # clock continuity even when the transaction wall clock lags.
            if (_monitor_authority_check is not None and command.deadline_at is not None
                    and command.deadline_at <= max(timestamp, result.completed_at)):
                managed_deadline_elapsed = True
            # No callable was admitted and the original execution cutoff is
            # exhausted. A retry cannot obtain a new entry budget here.
            if self._retryable(result, command) and not managed_deadline_elapsed and not preentry_decision:
                if row["attempt"] >= command.retry_policy.max_attempts:
                    dead = self._dead_result(
                        row,
                        command,
                        timestamp=timestamp,
                        code="retry_exhausted",
                        message="retryable result exhausted the attempt budget",
                        details={
                            "max_attempts": command.retry_policy.max_attempts,
                            "last_result": result.to_dict(),
                        },
                        result_id=result.result_id,
                        effect_ids=self._execution_effect_ids(
                            connection, row["execution_id"]
                        ),
                    )
                    completed = self._terminal(
                        connection,
                        row,
                        dead,
                        event_type="retry_exhausted_dead",
                        timestamp=timestamp,
                    )
                    if _settlement_handoff is not None:
                        self._retain_committed_settlement(connection, lease, result, completed,
                                                          _settlement_handoff, timestamp)
                    if _copied_legacy_only:
                        return self._write_copied_legacy_witness(connection, lease, _copied_legacy_encoded,
                                                                 row, completed, _copied_legacy_deadline,
                                                                 (supervisor_cleanup_confirmed, supervisor_not_invoked, supervisor_registration_uncertain))
                    return completed
                reduce_state(
                    row["state"],
                    "retry",
                    execution_id=lease.execution_id,
                    revision=row["revision"],
                    lease_id=lease.lease_id,
                    fence=lease.fence,
                )
                revision = row["revision"] + 1
                redeliveries = row["redelivery_count"] + 1
                delay = command.retry_policy.delay_for_attempt(row["attempt"])
                next_at = self._checked_add(timestamp, delay, "retry delay")
                cursor = connection.execute(
                    """UPDATE kernel_executions
                       SET state = 'queued', redelivery_count = ?, next_attempt_at = ?,
                           lease_id = NULL, lease_owner = NULL, lease_expires_at = NULL,
                           started_at = NULL, recovery_effect_id = NULL,
                           revision = ?, updated_at = ?
                       WHERE execution_id = ? AND state = 'running' AND revision = ?""",
                    (
                        redeliveries,
                        next_at,
                        revision,
                        timestamp,
                        lease.execution_id,
                        row["revision"],
                    ),
                )
                self._cas(cursor, "execution retry")
                self._event(
                    connection,
                    execution_id=lease.execution_id,
                    revision=revision,
                    event_type="retry_scheduled",
                    from_state="running",
                    to_state="queued",
                    data={"result": result.to_dict(), "next_attempt_at": next_at},
                    timestamp=timestamp,
                )
                completed = self._snapshot(self._get_row(connection, lease.execution_id))
                if _copied_legacy_only:
                    return self._write_copied_legacy_witness(connection, lease, _copied_legacy_encoded,
                                                             row, completed, _copied_legacy_deadline,
                                                             (supervisor_cleanup_confirmed, supervisor_not_invoked, supervisor_registration_uncertain))
                return completed
            completed = self._terminal(
                connection,
                row,
                result,
                event_type=result.status,
                timestamp=timestamp,
            )
            if _settlement_handoff is not None:
                self._retain_committed_settlement(connection, lease, result, completed,
                                                  _settlement_handoff, timestamp)
            if _copied_legacy_only:
                return self._write_copied_legacy_witness(connection, lease, _copied_legacy_encoded,
                                                         row, completed, _copied_legacy_deadline,
                                                         (supervisor_cleanup_confirmed, supervisor_not_invoked, supervisor_registration_uncertain))
            return completed

    def require_effect_recovery(
        self, lease: ExecutionLease, effect_id: str, *, timeout_seconds: float | None = None
    ) -> ExecutionSnapshot:
        return self._require_effect_recovery(lease, effect_id, timeout_seconds=timeout_seconds)

    @staticmethod
    def _effect_recovery_receipt_witness(lease, effect_id, receipt):
        return {"lease": lease.to_dict(), "effect_id": effect_id, "journal": receipt}

    def _committed_effect_recovery(self, lease: ExecutionLease, effect_id: str, receipt: dict, *,
                                   timeout_seconds: float) -> bool:
        """Prove the original park committed for this specific journal receipt."""
        deadline = time.monotonic() + timeout_seconds
        witness = encode_json(self._effect_recovery_receipt_witness(lease, effect_id, receipt))
        with self._control_lock(timeout_seconds), self._read_snapshot() as connection:
            row = connection.execute(
                "SELECT 1 FROM kernel_events WHERE execution_id=? AND revision=? "
                "AND event_type='effect_recovery_required' AND from_state='running' AND to_state='recovery_required' "
                "AND json_extract(data_json, '$.trigger')='handler_recovery_signal' "
                "AND json_extract(data_json, '$.settlement_receipt')=?",
                (lease.execution_id, lease.revision + 1, witness),
            ).fetchone()
            if time.monotonic() >= deadline:
                raise TimeoutError("effect recovery receipt proof window elapsed")
            return row is not None

    def _require_effect_recovery(self, lease: ExecutionLease, effect_id: str, *,
                                 timeout_seconds: float | None = None,
                                 settlement: bool = False,
                                 settlement_receipt: dict | None = None,
                                 authority_check=None,
                                 strict_deadline: float | None = None,
                                 exact_effect_generation: bool = False) -> ExecutionSnapshot:
        if type(effect_id) is not str or not effect_id.strip():
            raise ValueError("effect_id must be a non-empty string")
        with self._transaction(timeout_seconds=timeout_seconds,
                               strict_deadline=strict_deadline) as (connection, timestamp):
            if authority_check is not None:
                authority_check()
                self._precommit_authority_checks.append(authority_check)
            row = self._assert_lease(
                connection, lease, timestamp=timestamp, states={"running"},
                settlement=settlement,
            )
            if settlement:
                # A legacy deferred receipt is not authority for a marked or
                # registered generation. Serialize this exclusion with both
                # registration and the effect-recovery transition.
                try:
                    self._assert_completion_admission(connection, lease)
                except StorageIsolationError as error:
                    raise LegacySettlementAuthorityUnknown(
                        'legacy effect recovery claim provenance is unavailable') from error
                key = (lease.execution_id, lease.attempt, lease.fence)
                if (connection.execute('SELECT 1 FROM kernel_completion_admissions '
                                       'WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()
                        or connection.execute('SELECT 1 FROM kernel_completion_intents '
                                              'WHERE execution_id=? AND attempt=? AND fence=?', key).fetchone()):
                    raise LegacySettlementAuthorityUnknown(
                        'legacy effect recovery cannot own a delivery claim')
            effect = connection.execute(
                """SELECT execution_id, state FROM kernel_effects
                   WHERE effect_id = ?""",
                (effect_id,),
            ).fetchone()
            if (
                effect is None
                or effect["execution_id"] != lease.execution_id
                or effect["state"] not in {"prepared", "performing", "indeterminate"}
            ):
                raise StaleFenceError(
                    "recovery requires an unfinished effect owned by the execution",
                    context={"execution_id": lease.execution_id, "effect_id": effect_id},
                )
            if exact_effect_generation and connection.execute(
                    "SELECT 1 FROM kernel_effects WHERE execution_id=? "
                    "AND state IN ('prepared','performing','indeterminate') "
                    "AND (lease_id IS NOT ? OR attempt IS NOT ? OR fence IS NOT ?) LIMIT 1",
                    (lease.execution_id, lease.lease_id, lease.attempt, lease.fence)).fetchone():
                raise StaleFenceError('unfinished effects belong to another generation')
            parked = self._park_unfinished_effects(
                connection, row, timestamp, trigger="handler_recovery_signal",
                settlement_receipt=(None if settlement_receipt is None else
                                    self._effect_recovery_receipt_witness(lease, effect_id, settlement_receipt)),
            )
            assert parked is not None
            return parked

    def dead_letter(self, lease: ExecutionLease, error: ExecutionError) -> ExecutionSnapshot:
        if type(error) is not ExecutionError or error.retryable:
            raise ValueError("dead_letter requires a non-retryable ExecutionError")
        with self._transaction() as (connection, timestamp):
            row = self._assert_lease(
                connection, lease, timestamp=timestamp, states={"leased", "running"}
            )
            self._authorize_managed_operation(
                connection,
                lease.execution_id,
                timestamp=timestamp,
                operation="dead-letter transition",
                settlement=True,
            )
            parked = self._park_unfinished_effects(
                connection, row, timestamp, trigger="dead_letter"
            )
            if parked is not None:
                return parked
            command = self._command(row["command_json"])
            result = self._dead_result(
                row,
                command,
                timestamp=timestamp,
                code=error.code,
                message=error.message,
                details=error.details,
                effect_ids=self._execution_effect_ids(connection, row["execution_id"]),
            )
            return self._terminal(
                connection, row, result, event_type="permanent_dead", timestamp=timestamp
            )

    def cancel(
        self,
        execution_id: str | ExecutionLease,
        lease: Optional[ExecutionLease] = None,
        *,
        reason: str = "execution cancelled",
        expected_revision: Optional[int] = None,
        expected_supervision: dict[str, Any] | None = None,
        timeout_seconds: float | None = None,
        _expected_generation: tuple[int, int] | None = None,
    ) -> ExecutionSnapshot:
        """Cancel an execution through either worker or external authority.

        A worker may present its live lease.  A bridge/control caller cannot
        know that private lease, so it must instead present the exact current
        execution revision.  The transaction then revokes the active state;
        any later completion under the old fence is rejected by the terminal
        state/CAS checks.  Unfinished effects still fail closed through the
        existing recovery-required path.
        """

        if isinstance(execution_id, ExecutionLease):
            if lease is not None:
                raise ValueError("lease supplied twice")
            lease = execution_id
            execution_id = lease.execution_id
        if type(execution_id) is not str or not execution_id.strip():
            raise ValueError("execution_id must be a non-empty string")
        if type(reason) is not str or not reason.strip():
            raise ValueError("reason must be a non-empty string")
        if expected_revision is not None and (
            type(expected_revision) is not int or expected_revision < 0
        ):
            raise ValueError("expected_revision must be an integer >= 0 or None")
        if lease is not None and expected_revision is not None:
            raise ValueError("lease and expected_revision are mutually exclusive")
        recovery_effect_id: Optional[str] = None
        answer: Optional[ExecutionSnapshot] = None
        with self._transaction(timeout_seconds=timeout_seconds) as (connection, timestamp):
            row = self._get_row(connection, execution_id)
            if _expected_generation is not None and (row["attempt"], row["fence"]) != _expected_generation:
                raise CASConflictError("execution generation changed before cancellation")
            if expected_supervision is not None:
                self._assert_stall_disposition(connection, row, expected_supervision)
            if row["state"] in TERMINAL_STATES:
                if row["state"] == "cancelled":
                    return self._snapshot(row)
                raise InvalidStateTransitionError(
                    execution_id,
                    row["state"],
                    "cancelled",
                    revision=row["revision"],
                    lease_id=row["lease_id"],
                    fence=row["fence"],
                    reason="a non-cancelled terminal execution is immutable",
                )
            control = connection.execute(
                "SELECT c.state FROM kernel_managed_executions m "
                "LEFT JOIN kernel_run_controls c ON c.run_id=m.run_id "
                "WHERE m.execution_id=?", (execution_id,),
            ).fetchone()
            if control is not None or execution_id.startswith("sdk-managed:"):
                if control is None or control[0] is None:
                    raise StorageIsolationError("managed cancellation lacks Run control")
                if control[0] not in {"pausing", "paused"}:
                    raise CASConflictError(
                        "managed cancellation requires a persisted pause barrier"
                    )
            if row["state"] == "recovery_required":
                recovery_effect_id = row["recovery_effect_id"]
                if lease is None:
                    if expected_revision is not None and row["revision"] != expected_revision:
                        raise CASConflictError(
                            "execution cancellation revision conflict: "
                            f"expected {expected_revision}, found {row['revision']}"
                        )
                    if expected_revision is not None:
                        parked = self._park_unfinished_effects(
                            connection,
                            row,
                            timestamp,
                            trigger="cancel",
                            cancel_reason=reason,
                        )
                        assert parked is not None
                        recovery_effect_id = parked.recovery_effect_id
                        answer = parked
                if answer is None:
                    answer = self._snapshot(row)
            elif row["state"] in {"leased", "running"}:
                if lease is None:
                    if expected_revision is None:
                        raise StaleFenceError(
                            "active execution cancellation requires a live lease "
                            "or exact expected_revision"
                        )
                    if row["revision"] != expected_revision:
                        raise CASConflictError(
                            "execution cancellation revision conflict: "
                            f"expected {expected_revision}, found {row['revision']}"
                        )
                else:
                    row = self._assert_lease(
                        connection,
                        lease,
                        timestamp=timestamp,
                        states={"leased", "running"},
                    )
            elif expected_revision is not None and row["revision"] != expected_revision:
                raise CASConflictError(
                    "execution cancellation revision conflict: "
                    f"expected {expected_revision}, found {row['revision']}"
                )
            if row["state"] != "recovery_required":
                parked = self._park_unfinished_effects(
                    connection,
                    row,
                    timestamp,
                    trigger="cancel",
                    cancel_reason=reason,
                )
            else:
                parked = None
            if row["state"] != "recovery_required" and parked is not None:
                recovery_effect_id = parked.recovery_effect_id
                answer = parked
            elif row["state"] != "recovery_required":
                command = self._command(row["command_json"])
                result = self._cancelled_result(
                    row,
                    command,
                    timestamp=timestamp,
                    reason=reason,
                    effect_ids=self._execution_effect_ids(connection, execution_id),
                )
                answer = self._terminal(
                    connection, row, result, event_type="cancelled", timestamp=timestamp
                )
        assert answer is not None
        if recovery_effect_id is not None:
            error = EffectRecoveryRequiredError(recovery_effect_id)
            error._cancellation_snapshot = answer
            raise error
        return answer

    def _release_unentered_claim(
        self,
        lease: ExecutionLease,
        *,
        max_control_redeliveries: int,
        delay_seconds: float,
        reason: dict[str, Any],
        supervisor_not_invoked: bool = False,
        retract_completion_admission: bool = False,
        timeout_seconds: float | None = 0.1,
    ) -> ExecutionSnapshot | None:
        """Requeue a claimed execution whose handler code never started, without consuming retry attempts."""
        if max_control_redeliveries <= 0:
            return None
        with self._transaction(timeout_seconds=timeout_seconds) as (connection, timestamp):
            row = self._get_row(connection, lease.execution_id)
            if row["state"] != "running" or (row["attempt"], row["fence"], row["lease_id"]) != (
                lease.attempt, lease.fence, lease.lease_id
            ):
                return None
            if row["redelivery_count"] >= max_control_redeliveries:
                return None
            if connection.execute(
                "SELECT 1 FROM kernel_effects WHERE execution_id = ? LIMIT 1",
                (lease.execution_id,),
            ).fetchone() is not None:
                return None
            if connection.execute(
                "SELECT 1 FROM kernel_completion_intents WHERE execution_id = ? AND attempt = ? AND fence = ? LIMIT 1",
                (lease.execution_id, lease.attempt, lease.fence),
            ).fetchone() is not None:
                return None
            has_admission = connection.execute(
                "SELECT 1 FROM kernel_completion_admissions WHERE execution_id = ? AND attempt = ? AND fence = ? LIMIT 1",
                (lease.execution_id, lease.attempt, lease.fence),
            ).fetchone() is not None
            if has_admission and not retract_completion_admission:
                return None
            limits = connection.execute(
                "SELECT entry_state, entry_attempt, entry_fence FROM kernel_execution_limits WHERE execution_id = ?",
                (lease.execution_id,),
            ).fetchone()
            if (
                limits is not None
                and limits["entry_state"] == "confirmed"
                and (limits["entry_attempt"], limits["entry_fence"]) == (lease.attempt, lease.fence)
            ):
                return None
            command = self._command(row["command_json"])
            if command.deadline_at is not None and command.deadline_at <= timestamp:
                return None
            managed_deadline = connection.execute(
                "SELECT c.deadline_at FROM kernel_managed_executions m "
                "JOIN kernel_run_controls c ON c.run_id = m.run_id "
                "WHERE m.execution_id = ?",
                (lease.execution_id,),
            ).fetchone()
            if managed_deadline is not None and managed_deadline[0] <= timestamp:
                return None
            next_at = self._checked_add(timestamp, max(0.0, float(delay_seconds)), "control redelivery delay")
            if command.deadline_at is not None and next_at >= command.deadline_at:
                return None
            if supervisor_not_invoked:
                obligation = connection.execute(
                    "SELECT resolution_json FROM kernel_supervisor_obligations "
                    "WHERE execution_id = ? AND attempt = ? AND fence = ?",
                    (lease.execution_id, lease.attempt, lease.fence),
                ).fetchone()
                if obligation is not None and obligation[0] is None:
                    self._assert_budget_clock(connection, lease.execution_id)
                    resolution = encode_json(
                        {
                            "source": "sdk_supervisor_not_invoked",
                            "status": "control_redelivery",
                            "redelivery_count": row["redelivery_count"] + 1,
                        }
                    )
                    connection.execute(
                        "UPDATE kernel_supervisor_obligations SET resolution_json = ? "
                        "WHERE execution_id = ? AND attempt = ? AND fence = ? AND resolution_json IS NULL",
                        (resolution, lease.execution_id, lease.attempt, lease.fence),
                    )
            if (
                limits is not None
                and limits["entry_state"] == "pending"
                and (limits["entry_attempt"], limits["entry_fence"]) == (lease.attempt, lease.fence)
            ):
                connection.execute(
                    "UPDATE kernel_execution_limits SET entry_state = 'unentered', "
                    "entry_attempt = NULL, entry_fence = NULL WHERE execution_id = ?",
                    (lease.execution_id,),
                )
            if has_admission and retract_completion_admission:
                with _retract_completion_admission_access(connection, self._authorizer):
                    connection.execute(
                        "DELETE FROM kernel_completion_admissions WHERE execution_id = ? AND attempt = ? AND fence = ?",
                        (lease.execution_id, lease.attempt, lease.fence),
                    )
            authority = connection.execute(
                f"SELECT m.run_id,{unlimited_adoption('m.run_id')},c.claims_used "
                "FROM kernel_managed_executions AS m JOIN kernel_run_controls AS c ON c.run_id=m.run_id "
                "WHERE m.execution_id=?",
                (lease.execution_id,),
            ).fetchone()
            if authority is not None and authority[2] > 0:
                assignments = "claims_used=claims_used-1"
                predicate = "claims_used > 0"
                access = nullcontext()
                if authority[1]:
                    assignments += ",max_claims=claims_used-1"
                    predicate += " AND max_claims=claims_used"
                    access = claim_counter_mirror_access(connection, self._authorizer)
                with access:
                    connection.execute(
                        f"UPDATE kernel_run_controls SET {assignments} WHERE run_id=? AND {predicate}",
                        (authority[0],),
                    )
            reduce_state(
                row["state"],
                "retry",
                execution_id=lease.execution_id,
                revision=row["revision"],
                lease_id=lease.lease_id,
                fence=lease.fence,
            )
            new_attempt = row["attempt"]
            redeliveries = row["redelivery_count"] + 1
            revision = row["revision"] + 1
            cursor = connection.execute(
                """UPDATE kernel_executions
                   SET state = 'queued', attempt = ?, redelivery_count = ?, next_attempt_at = ?,
                       lease_id = NULL, lease_owner = NULL, lease_expires_at = NULL,
                       started_at = NULL, recovery_effect_id = NULL,
                       revision = ?, updated_at = ?
                   WHERE execution_id = ? AND state = 'running' AND revision = ?""",
                (
                    new_attempt,
                    redeliveries,
                    next_at,
                    revision,
                    timestamp,
                    lease.execution_id,
                    row["revision"],
                ),
            )
            self._cas(cursor, "control redelivery")
            self._event(
                connection,
                execution_id=lease.execution_id,
                revision=revision,
                event_type="control_redelivery_scheduled",
                from_state="running",
                to_state="queued",
                data={
                    "attempt": new_attempt,
                    "redelivery_count": redeliveries,
                    "next_attempt_at": next_at,
                    "reason": reason,
                },
                timestamp=timestamp,
            )
            return self._snapshot(self._get_row(connection, lease.execution_id))
