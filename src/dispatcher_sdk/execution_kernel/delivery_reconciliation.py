"""Bounded registration-first reconciliation of committed delivery facts.

This is a recovery building block, not Runtime integration or a delivery ACK.
The host must preserve this coordinator's exact Kernel and journal bindings and
use cooperating storage maintenance. Handler-return timing and cleanup remain
separate facts; this reader does not establish either one.
"""
from __future__ import annotations

import math
import os
from pathlib import Path
import threading
import time
from typing import Any

from ._sqlite_execution import SQLiteKernel
from .settlement import SettlementIntentActivation, SettlementJournal, _json

_BASE_SIA_INSPECT_PREENTRY = SettlementIntentActivation.inspect_preentry_intent
_BASE_SIA_RECONCILE = SettlementIntentActivation.reconcile_committed_delivery
_BASE_SIA_INSPECT = SettlementIntentActivation.inspect_committed_delivery
_BASE_SJ_PROOF = SettlementJournal._committed_delivery_proof
_BASE_KERNEL_LIST = SQLiteKernel._list_completion_intents
_BASE_KERNEL_AUTH = SQLiteKernel._get_completion_delivery_authority
_BASE_KERNEL_AUTHS = SQLiteKernel._get_completion_delivery_authorities

# Retain the coordinator as well as its exact activation while opening or
# closing is unresolved. Other coordinators must never close that resource.
_ACTIVATION_GUARD_LOCK = threading.Lock()
_ACTIVATION_GUARDS: dict[tuple[int, str], object] = {}


class CompletionDeliveryReconciler:
    """Scan all registrations fairly, verifying only one configured journal.

    A cursor is a transient SQLite rowid hint. Restart at None after storage
    maintenance and continue after the returned cursor; an empty page wraps to
    None. Keep calling after unknowns, including previously delivered rows.
    Forking while a coordinator or its activation is in use is unsupported;
    inherited coordinators and their process-local guards cannot be reused.
    """

    def __init__(self, kernel: SQLiteKernel, *, source_id: str, journal_path: str,
                 journal_incarnation_id: str, journal_version: int = 7,
                 _borrowed_activation: SettlementIntentActivation | None = None):
        if (type(kernel) is not SQLiteKernel or kernel._completion_clock_connection_path is None
                or getattr(kernel, '_delivery_connection_pid', None) != os.getpid()
                or getattr(kernel, '_delivery_connection_owner', None) is not kernel._connection):
            raise ValueError('a current-process persistent SQLiteKernel is required')
        for value in (source_id, journal_incarnation_id):
            if type(value) is not str or len(value) > 4096 or not value.strip() or len(value.encode('utf-8')) > 4096:
                raise ValueError('invalid delivery binding')
        if not isinstance(journal_path, (str, Path)) or len(str(journal_path)) > 4096:
            raise ValueError('invalid delivery journal path')
        self._kernel = kernel
        self._pid = os.getpid()
        self._kernel_path = str(kernel._completion_clock_connection_path)
        self._binding = (kernel._completion_clock_store_id, source_id,
                         str(Path(journal_path).expanduser().resolve()), journal_incarnation_id)
        if len(self._binding[2].encode('utf-8')) > 4096 or self._binding[2] == self._kernel_path:
            raise ValueError('invalid delivery journal path')
        if type(journal_version) is not int or journal_version not in (7, 8):
            raise ValueError('unsupported delivery journal version')
        self._journal_version = journal_version
        self._lock = threading.Lock()
        self._retained: list[SettlementIntentActivation] = []
        self._borrowed_activation = _borrowed_activation
        self._borrowed_journal = None
        self._borrowed_participant = None
        self._borrowed_identity = None
        if _borrowed_activation is not None:
            if journal_version != 8 or type(_borrowed_activation) is not SettlementIntentActivation:
                raise ValueError('borrowing requires an exact v8 activation')
            # A constructor has no deadline. Never wait for the owner's lock
            # or inspect its journal when its binding is not immediately known.
            if not _borrowed_activation._condition.acquire(blocking=False):
                raise ValueError('borrowed activation is busy')
            try:
                journal = _borrowed_activation._journal
                if (self._pid != _borrowed_activation._pid or _borrowed_activation._state != 'open'
                        or _borrowed_activation._validated_version != 8 or journal is None
                        or journal._intent_binding != self._binding
                        or journal.kernel_path != self._kernel_path
                        or journal.path != self._binding[2]
                        or journal._legacy_identity is None or _borrowed_activation._participant is None):
                    raise ValueError('borrowed activation binding or ownership differs')
                self._borrowed_journal = journal
                self._borrowed_participant = _borrowed_activation._participant
                self._borrowed_identity = journal._legacy_identity
            finally:
                _borrowed_activation._condition.release()

    def _check_borrowed(self, deadline_at: float) -> None:
        owner = self._borrowed_activation
        if owner is None:
            return
        if not owner._condition.acquire(timeout=self._remaining(deadline_at)):
            raise TimeoutError('borrowed activation admission timed out')
        try:
            journal = owner._journal
            if (owner._pid != os.getpid() or owner._state != 'open'
                    or owner._validated_version != 8 or journal is not self._borrowed_journal
                    or owner._participant is not self._borrowed_participant
                    or journal._legacy_identity != self._borrowed_identity
                    or journal._intent_binding != self._binding or journal.path != self._binding[2]
                    or journal.kernel_path != self._kernel_path):
                raise RuntimeError('borrowed activation binding or ownership is unavailable')
        finally:
            owner._condition.release()

    def _guard_acquire(self, deadline_at: float) -> bool:
        if not _ACTIVATION_GUARD_LOCK.acquire(timeout=self._remaining(deadline_at)):
            raise TimeoutError('delivery activation guard admission timed out')
        try:
            key = (self._pid, self._binding[2])
            if key in _ACTIVATION_GUARDS:
                return False
            _ACTIVATION_GUARDS[key] = self
            return True
        finally:
            _ACTIVATION_GUARD_LOCK.release()

    def _guard_release(self, deadline_at: float) -> bool:
        try:
            remaining = self._remaining(deadline_at)
        except TimeoutError:
            return False
        if not _ACTIVATION_GUARD_LOCK.acquire(timeout=remaining):
            return False
        try:
            key = (self._pid, self._binding[2])
            if _ACTIVATION_GUARDS.get(key) is self:
                del _ACTIVATION_GUARDS[key]
            return True
        finally:
            _ACTIVATION_GUARD_LOCK.release()

    def _guard_pending(self, deadline_at: float) -> bool:
        if not _ACTIVATION_GUARD_LOCK.acquire(timeout=self._remaining(deadline_at)):
            raise TimeoutError('delivery activation guard admission timed out')
        try:
            return (self._pid, self._binding[2]) in _ACTIVATION_GUARDS
        finally:
            _ACTIVATION_GUARD_LOCK.release()

    @staticmethod
    def _remaining(deadline_at: float) -> float:
        if type(deadline_at) not in (int, float) or not math.isfinite(deadline_at):
            raise ValueError('deadline_at must be a finite monotonic deadline')
        remaining = deadline_at - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('delivery reconciliation deadline elapsed')
        return remaining

    def _check_owner(self) -> None:
        kernel = self._kernel
        if (self._pid != os.getpid() or getattr(kernel, '_delivery_connection_pid', None) != self._pid
                or getattr(kernel, '_delivery_connection_owner', None) is not kernel._connection):
            raise RuntimeError('delivery reconciler Kernel ownership is unavailable')

    def _drain(self, deadline_at: float) -> None:
        for owner in tuple(self._retained):
            self._remaining(deadline_at)
            try:
                owner.close(deadline_at=deadline_at)
            except Exception:
                # Preserve the exact owner, including an unknown close.
                continue
            self._retained.remove(owner)
        if not self._retained:
            self._guard_release(deadline_at)

    def drain(self, *, deadline_at: float) -> int:
        """Try confirmed closes for retained owners; return the unresolved count."""
        self._check_owner()
        if not self._lock.acquire(timeout=self._remaining(deadline_at)):
            raise TimeoutError('delivery reconciliation admission timed out')
        try:
            self._check_owner()
            if self._borrowed_activation is not None:
                self._check_borrowed(deadline_at)
                return 0
            self._drain(deadline_at)
            return int(self._guard_pending(deadline_at))
        finally:
            self._lock.release()

    def scan(self, *, deadline_at: float, cursor: int | None = None, limit: int = 16) -> dict[str, Any]:
        """Inspect at most one registration page without invoking completion.

        ``unknown`` and ``pending`` are not delivery acknowledgements. A
        ``reconciled`` item has an exact proof readback and, for an internally
        opened owner, a confirmed close. A borrowed owner remains with its
        caller. Neither case proves execution-resource cleanup.
        """
        self._check_owner()
        if type(limit) is not int or not 1 <= limit <= 32:
            raise ValueError('limit must be between 1 and 32')
        if cursor is not None and (type(cursor) is not int or not -(1 << 63) <= cursor < (1 << 63)):
            raise ValueError('invalid scan cursor')
        if not self._lock.acquire(timeout=self._remaining(deadline_at)):
            raise TimeoutError('delivery reconciliation admission timed out')
        try:
            self._check_owner()
            if self._borrowed_activation is not None:
                self._check_borrowed(deadline_at)
            else:
                self._drain(deadline_at)
            rows = SQLiteKernel._list_completion_intents(self._kernel, after_rowid=cursor, limit=limit,
                                                           timeout_seconds=self._remaining(deadline_at))
            reports = []
            next_cursor = cursor
            borrowed_owner = self._borrowed_activation
            borrowed_journal = None if borrowed_owner is None else getattr(borrowed_owner, '_journal', None)
            can_batch_borrowed = (
                borrowed_owner is not None
                and borrowed_journal is not None
                and type(borrowed_owner) is SettlementIntentActivation
                and type(borrowed_journal) is SettlementJournal
                and type(self._kernel) is SQLiteKernel
                and SQLiteKernel._list_completion_intents is _BASE_KERNEL_LIST
                and SQLiteKernel._get_completion_delivery_authority is _BASE_KERNEL_AUTH
                and SQLiteKernel._get_completion_delivery_authorities is _BASE_KERNEL_AUTHS
                and SettlementIntentActivation.inspect_preentry_intent is _BASE_SIA_INSPECT_PREENTRY
                and SettlementIntentActivation.reconcile_committed_delivery is _BASE_SIA_RECONCILE
                and SettlementIntentActivation.inspect_committed_delivery is _BASE_SIA_INSPECT
                and SettlementJournal._committed_delivery_proof is _BASE_SJ_PROOF
                and '_list_completion_intents' not in vars(self._kernel)
                and '_get_completion_delivery_authority' not in vars(self._kernel)
                and '_get_completion_delivery_authorities' not in vars(self._kernel)
                and 'inspect_preentry_intent' not in vars(borrowed_owner)
                and 'reconcile_committed_delivery' not in vars(borrowed_owner)
                and 'inspect_committed_delivery' not in vars(borrowed_owner)
                and '_committed_delivery_proof' not in vars(borrowed_journal)
                and '_read_preentry_intent' not in vars(borrowed_journal)
                and '_connection' not in vars(borrowed_journal)
            )
            batch_outcomes: dict[int, dict[str, Any]] = {}
            batch_error: Exception | None = None
            batch_checked_borrowed = False
            if can_batch_borrowed and rows:
                matching_indices = [
                    idx for idx, reg in enumerate(rows)
                    if 'error' not in reg and (
                        reg['kernel_store_id'], reg['runtime_source_id'],
                        reg['journal_path'], reg['journal_incarnation_id']
                    ) == self._binding
                ]
                if matching_indices:
                    try:
                        self._check_borrowed(deadline_at)
                        outcomes = borrowed_owner._operation(
                            '_batch_scan_borrowed', deadline_at, self._kernel,
                            [rows[idx] for idx in matching_indices],
                        )
                        self._check_borrowed(deadline_at)
                        batch_checked_borrowed = True
                        for idx, outcome in zip(matching_indices, outcomes):
                            batch_outcomes[idx] = outcome
                    except Exception as error:
                        batch_error = error
                        batch_outcomes = {idx: {'status': 'error'} for idx in matching_indices}
            for idx, registration in enumerate(rows):
                if time.monotonic() >= deadline_at:
                    break
                if idx in batch_outcomes and batch_outcomes[idx].get('status') != 'individual':
                    next_cursor = registration['scan_rowid']
                    report = {'cursor': next_cursor, 'intent_id': registration['intent_id'],
                              'execution_id': registration['execution_id'], 'attempt': registration['attempt'],
                              'fence': registration['fence'], 'state': 'unknown'}
                    outcome = batch_outcomes[idx]
                    status = outcome['status']
                    if status == 'reconciled':
                        report.update(state='reconciled', reason='exact_committed_proof')
                    elif status == 'pending':
                        report.update(state='pending', reason='committed_authority_unavailable')
                    elif status == 'intent_unavailable':
                        report['reason'] = 'journal_intent_unavailable'
                    elif status == 'intent_differs':
                        report['reason'] = 'journal_intent_differs'
                    else:
                        report.update(state='unknown', reason='reconciliation_error',
                                      error_type=type(batch_error).__name__ if batch_error is not None else 'RuntimeError')
                    reports.append(report)
                    continue
                next_cursor = registration['scan_rowid']
                if 'error' in registration:
                    reports.append({'cursor': next_cursor, 'state': 'unknown', 'reason': registration['error']})
                    continue
                report = {'cursor': next_cursor, 'intent_id': registration['intent_id'],
                          'execution_id': registration['execution_id'], 'attempt': registration['attempt'],
                          'fence': registration['fence'], 'state': 'unknown'}
                expected_binding = (registration['kernel_store_id'], registration['runtime_source_id'],
                                    registration['journal_path'], registration['journal_incarnation_id'])
                if expected_binding != self._binding:
                    report['reason'] = 'registration_binding_differs'
                    reports.append(report)
                    continue
                borrowed = self._borrowed_activation is not None
                if not borrowed and self._retained:
                    report['reason'] = 'activation_cleanup_pending'
                    reports.append(report)
                    continue
                if not borrowed and not self._guard_acquire(deadline_at):
                    report['reason'] = 'activation_cleanup_pending'
                    reports.append(report)
                    continue
                owner = None
                try:
                    if borrowed:
                        if not batch_checked_borrowed:
                            self._check_borrowed(deadline_at)
                        owner = self._borrowed_activation
                    else:
                        activate = (SettlementIntentActivation.open_delivery if self._journal_version == 7
                                    else SettlementIntentActivation.open_provenance_delivery)
                        owner = activate(
                            self._binding[2], source_id=self._binding[1], kernel_path=self._kernel_path,
                            kernel_store_id=self._binding[0], journal_incarnation_id=self._binding[3],
                            deadline_at=deadline_at, _owner_observer=self._retained.append)
                    pre = batch_outcomes.get(idx)
                    if pre is not None and pre.get('status') == 'individual' and pre.get('authority') is not None:
                        authority = pre['authority']
                        proof = owner.reconcile_committed_delivery(
                            self._kernel, registration['intent_id'], deadline_at=deadline_at, _authority=authority)
                        readback = owner.inspect_committed_delivery(
                            self._kernel, registration['intent_id'], deadline_at=deadline_at, _authority=authority)
                        if readback != proof or proof != authority:
                            report['reason'] = 'proof_readback_differs'
                        else:
                            report.update(state='reconciled', reason='exact_committed_proof')
                    else:
                        intent = owner.inspect_preentry_intent(registration['intent_id'], deadline_at=deadline_at)
                        if intent is None or intent.get('oversized'):
                            report['reason'] = 'journal_intent_unavailable'
                        else:
                            actual = (intent['intent_id'], intent['execution_id'], intent['attempt'], intent['fence'],
                                      _json(intent['lease']), intent['kernel_store_id'], intent['runtime_source_id'],
                                      intent['journal_path'], intent['journal_incarnation_id'])
                            names = ('intent_id', 'execution_id', 'attempt', 'fence', 'lease_json', 'kernel_store_id',
                                     'runtime_source_id', 'journal_path', 'journal_incarnation_id')
                            if actual != tuple(registration[name] for name in names):
                                report['reason'] = 'journal_intent_differs'
                            else:
                                authority = SQLiteKernel._get_completion_delivery_authority(
                                    self._kernel, registration['intent_id'], timeout_seconds=self._remaining(deadline_at))
                                if authority is None:
                                    report.update(state='pending', reason='committed_authority_unavailable')
                                else:
                                    proof = owner.reconcile_committed_delivery(
                                        self._kernel, registration['intent_id'], deadline_at=deadline_at, _authority=authority)
                                    readback = owner.inspect_committed_delivery(
                                        self._kernel, registration['intent_id'], deadline_at=deadline_at, _authority=authority)
                                    if readback != proof or proof != authority:
                                        report['reason'] = 'proof_readback_differs'
                                    else:
                                        report.update(state='reconciled', reason='exact_committed_proof')
                    if borrowed:
                        self._check_borrowed(deadline_at)
                except Exception as error:
                    report.update(state='unknown', reason='reconciliation_error', error_type=type(error).__name__)
                finally:
                    if borrowed:
                        # The caller alone owns closing or replacing this exact
                        # activation, even after an uncertain operation.
                        pass
                    elif owner is not None:
                        try:
                            owner.close(deadline_at=deadline_at)
                        except Exception:
                            report.update(state='unknown', reason='activation_close_unconfirmed')
                        else:
                            self._retained.remove(owner)
                    else:
                        # Open may have failed after publishing an owner. Only
                        # a confirmed clean/closed owner can be discarded.
                        if time.monotonic() < deadline_at:
                            try:
                                self._drain(deadline_at)
                            except TimeoutError:
                                pass
                    if not borrowed and not self._retained:
                        self._guard_release(deadline_at)
                reports.append(report)
            # At most one opening or retained activation per path and process.
            # A deadline can elapse after the last operation; conservatively
            # report pending when it cannot be checked in the remaining time.
            if self._borrowed_activation is not None:
                retained_count = 0
            else:
                try:
                    retained_count = int(self._guard_pending(deadline_at))
                except TimeoutError:
                    retained_count = 1
            return {'items': reports, 'cursor': next_cursor if rows else None,
                    'retained_owner_count': retained_count}
        finally:
            self._lock.release()
