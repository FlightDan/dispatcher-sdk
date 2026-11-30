"""One cancellation deadline covers only proved uncommitted admission replay."""
import json
from pathlib import Path
import sqlite3
import sys
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from tests._acceptance_evidence import retained_directory

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.application import Task
from dispatcher_sdk.observability import ObservationOptions
from dispatcher_sdk.execution_kernel.errors import CASConflictError, EffectRecoveryRequiredError
import dispatcher_sdk.execution_kernel.runtime as runtime_module


def unused(payload, context):
    raise AssertionError('cancellation fixture executed business')

unused.__execution_kernel_revision__ = 'cancel-admission-fixture-v1'


class CancelAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.root = retained_directory('sdk-cancel-admission-')
        self.runtime = Kernel.open_sqlite(self.root/'kernel.sqlite3', {'unused': unused}, isolation_mode='thread')
        self.addCleanup(self.close_with_evidence)
        self.runtime.submit(self.runtime.command('unused', execution_id='parent', idempotency_key='parent',
            correlation_id='cancel-admission', timeout_seconds=5, payload={}))
        self.lease = self.runtime.kernel.claim_and_start('manual-owner', execution_id='parent')
        self.token = self.runtime.kernel.register_stall_episode('parent', attempt=self.lease.attempt,
            fence=self.lease.fence, progress_revision=0, episode_id='original-episode', policy_version='v1')
        self.calls, self.raw_errors = [], []
        self.actual_cancel = self.runtime.kernel.cancel
        self.evidence = {'test': self.id(), 'runtime_import': runtime_module.__file__,
            'interpreter': sys.executable, 'kernel_path': self.runtime.kernel.db_path, 'records': []}

    def close_with_evidence(self):
        try:
            self.runtime.close()
        except BaseException as error:
            # Preserve a close-time backlog without retrying or hiding failure.
            self.evidence['close_failure'] = {
                'error_type': type(error).__name__,
                'pending_notes': list(self.runtime._diagnostic_pending),
                'finished_producers': list(self.runtime._lifecycle_finished),
                'diagnostic_errors': dict(self.runtime._diagnostic_errors),
            }
            (self.root / 'evidence.json').write_text(json.dumps(self.evidence, indent=2), encoding='utf-8')
            raise

    def tearDown(self):
        self.evidence['cancel_attempts'] = self.calls
        path = self.root/'evidence.json'
        path.write_text(json.dumps(self.evidence, indent=2), encoding='utf-8')
        print('cancel_admission_evidence=' + str(path), flush=True)

    def observed_cancel(self, *args, **kwargs):
        kernel = self.runtime.kernel
        entry = {'at': time.monotonic(), 'timeout_seconds': kwargs['timeout_seconds'],
            'expected_revision': kwargs['expected_revision'],
            'expected_supervision': dict(kwargs['expected_supervision']) if kwargs.get('expected_supervision') else None,
            'changes_before': kernel._connection.total_changes}
        self.calls.append(entry)
        try:
            return self.actual_cancel(*args, **kwargs)
        except Exception as error:
            self.raw_errors.append(error)
            entry.update(error_type=type(error).__name__, error=str(error),
                sqlite_errorcode=getattr(error, 'sqlite_errorcode', None))
            raise
        finally:
            entry.update(changes_after=kernel._connection.total_changes,
                in_transaction_after=kernel._connection.in_transaction)

    def cancel(self, timeout=.5):
        return self.runtime.cancel('parent', expected_revision=self.lease.revision,
            expected_supervision=self.token, timeout_seconds=timeout)

    def writer(self):
        connection = sqlite3.connect(self.runtime.kernel.db_path, timeout=.1, check_same_thread=False)
        connection.execute('BEGIN IMMEDIATE')
        return connection

    def test_stall_disposition_waits_for_transient_control_lock(self):
        locked, release = threading.Event(), threading.Event()
        def holder():
            with self.runtime.kernel._control_lock(1):
                locked.set()
                release.wait(2)
        thread = threading.Thread(target=holder)
        thread.start()
        self.assertTrue(locked.wait(1))
        timer = threading.Timer(.22, release.set)
        timer.start()
        try:
            result = self.runtime.cancel_if_stalled(
                {'kind': 'stalled', 'disposition': self.token}, timeout_seconds=2)
            self.assertEqual(result.state, 'cancelled')
        finally:
            release.set()
            thread.join(2)
            timer.cancel()

    def test_stall_disposition_timeout_does_not_cancel(self):
        locked, release = threading.Event(), threading.Event()
        def holder():
            with self.runtime.kernel._control_lock(1):
                locked.set()
                release.wait(2)
        thread = threading.Thread(target=holder)
        thread.start()
        self.assertTrue(locked.wait(1))
        try:
            started = time.monotonic()
            with self.assertRaises(TimeoutError):
                self.runtime.cancel_if_stalled({'kind': 'stalled', 'disposition': self.token}, timeout_seconds=.15)
            self.assertLess(time.monotonic() - started, 1)
        finally:
            release.set()
            thread.join(2)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'running')

    def test_stall_disposition_lifecycle_condition_respects_original_deadline(self):
        locked, release = threading.Event(), threading.Event()
        def holder():
            with self.runtime._lifecycle_condition:
                locked.set()
                release.wait(2)
        thread = threading.Thread(target=holder)
        thread.start()
        self.assertTrue(locked.wait(1))
        try:
            started = time.monotonic()
            with self.assertRaisesRegex(TimeoutError, 'lifecycle admission timed out'):
                self.runtime.cancel_if_stalled({'kind': 'stalled', 'disposition': self.token}, timeout_seconds=.15)
            self.assertLess(time.monotonic() - started, 1)
        finally:
            release.set()
            thread.join(2)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'running')
        self.assertEqual(self.runtime._active_runs, 0)

    def test_task_forwards_conditional_cancel_timeout(self):
        calls = []
        notice = {'kind': 'stalled', 'execution_id': 'parent', 'disposition': self.token}
        fake = SimpleNamespace(_snapshot=lambda request_id: {'command': {'execution_id': 'parent'}},
            runtime=SimpleNamespace(cancel_if_stalled=lambda *args, **kwargs: calls.append((args, kwargs))))
        Task(fake, 'request').cancel_if_stalled(notice, reason='test', timeout_seconds=.7)
        self.assertEqual(calls, [((notice,), {'reason': 'test', 'timeout_seconds': .7})])

    def test_stall_disposition_rechecks_progress_after_control_wait(self):
        locked, release = threading.Event(), threading.Event()
        def holder():
            with self.runtime.kernel._control_lock(1):
                locked.set()
                release.wait(2)
                self.runtime.kernel.confirm_progress(self.lease, 'new-progress')
        thread = threading.Thread(target=holder)
        thread.start()
        self.assertTrue(locked.wait(1))
        timer = threading.Timer(.22, release.set)
        timer.start()
        try:
            with self.assertRaises(CASConflictError):
                self.runtime.cancel_if_stalled({'kind': 'stalled', 'disposition': self.token}, timeout_seconds=2)
            self.assertEqual(self.runtime.kernel.get('parent').state, 'running')
        finally:
            release.set()
            thread.join(2)
            timer.cancel()

    def actual_busy(self):
        path = self.root/'busy.sqlite3'
        owner = sqlite3.connect(path)
        owner.execute('CREATE TABLE control(value)')
        owner.commit()
        reader = sqlite3.connect(path, timeout=.001)
        owner.execute('BEGIN EXCLUSIVE')
        try:
            try:
                reader.execute('SELECT * FROM control').fetchall()
            except sqlite3.OperationalError as error:
                self.assertEqual(str(error), 'database is locked')
                if hasattr(error, 'sqlite_errorcode'):
                    self.assertEqual(error.sqlite_errorcode, getattr(sqlite3, 'SQLITE_BUSY', 5))
                return error
            self.fail('exclusive writer did not block reader')
        finally:
            owner.rollback()
            owner.close()
            reader.close()

    def test_real_writer_release_retries_same_authority_within_original_deadline(self):
        writer = self.writer()
        def release():
            time.sleep(.22)
            writer.rollback()
            writer.close()
        releaser = threading.Thread(target=release)
        releaser.start()
        before = time.monotonic()
        try:
            with patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
                result = self.cancel(timeout=1)
                cancel_completed_at = time.monotonic()
        finally:
            releaser.join(1)
        elapsed = cancel_completed_at-before
        self.evidence['records'].append({'scenario': 'writer_release', 'original_timeout': 1,
            'asserted_elapsed_bound': 1, 'elapsed': elapsed, 'result': result.to_dict()})
        self.assertEqual(result.state, 'cancelled')
        self.assertGreaterEqual(len(self.calls), 2)
        self.assertLess(elapsed, 1)
        self.assertTrue(all(call['expected_revision'] == self.lease.revision for call in self.calls))
        self.assertTrue(all(call['expected_supervision'] == self.token for call in self.calls))
        self.assertTrue(all(call['at'] < before+1 for call in self.calls))
        self.assertEqual(self.calls[0]['changes_before'], self.calls[0]['changes_after'])

    def test_persistent_writer_exhausts_original_bound_and_retains_last_busy(self):
        writer = self.writer()
        try:
            with patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    # Patch/context construction is fixture setup, outside
                    # the same public .25s cancellation admission window.
                    before = time.monotonic()
                    self.cancel(timeout=.25)
            self.evidence['records'].append({'scenario': 'persistent_writer', 'original_timeout': .25,
                'began': before, 'elapsed': time.monotonic()-before, 'error': str(caught.exception)})
            self.assertIs(caught.exception, self.raw_errors[-1])
            self.assertEqual(str(caught.exception), 'database is locked')
            if hasattr(caught.exception, 'sqlite_errorcode'):
                self.assertEqual(caught.exception.sqlite_errorcode, getattr(sqlite3, 'SQLITE_BUSY', 5))
            self.assertEqual(self.runtime.kernel.get('parent').state, 'running')
            self.assertTrue(all(call['at'] < before+.25 for call in self.calls))
            self.assertLessEqual(len(self.calls), 3)
        finally:
            writer.rollback()
            writer.close()

    def test_lifecycle_admission_spends_the_same_original_control_window(self):
        writer = self.writer()
        ready, admission_started, release = (threading.Event(), threading.Event(), threading.Event())
        original_timeout, lifecycle_delay = .75, .18
        admission_start = []

        def hold_lifecycle():
            with self.runtime._lifecycle_lock:
                ready.set()
                if not admission_started.wait(2):
                    return
                release_at = admission_start[0] + lifecycle_delay
                while not release.is_set():
                    remaining = release_at - time.monotonic()
                    if remaining <= 0:
                        break
                    release.wait(remaining)

        holder = threading.Thread(target=hold_lifecycle)
        holder.start()
        original_bounded_lifecycle = self.runtime._bounded_lifecycle

        def observe_lifecycle_admission(timeout_seconds, **kwargs):
            admission_start.append(time.monotonic())
            admission_started.set()
            return original_bounded_lifecycle(timeout_seconds, **kwargs)

        try:
            self.assertTrue(ready.wait(2))
            # Allow real retry slices after lifecycle admission. A restarted
            # window would extend even the last slice past the caller's cutoff.
            with patch.object(self.runtime, '_cancel_with_deadline',
                              wraps=self.runtime._cancel_with_deadline) as cancel_with_deadline, \
                    patch.object(self.runtime, '_bounded_lifecycle', side_effect=observe_lifecycle_admission), \
                    patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    self.cancel(timeout=original_timeout)
            self.assertTrue(self.calls)
            self.assertIs(caught.exception, self.raw_errors[-1])
            control_deadline = cancel_with_deadline.call_args.kwargs['control_deadline']
            lifecycle_wait = self.calls[0]['at'] - admission_start[0]
            last_slice_end = self.calls[-1]['at'] + self.calls[-1]['timeout_seconds']
            self.evidence['records'].append({'scenario': 'lifecycle_consumes_original_window',
                'original_timeout': original_timeout, 'lifecycle_wait': lifecycle_wait,
                'control_deadline': control_deadline, 'last_slice_end': last_slice_end})
            self.assertGreaterEqual(lifecycle_wait, lifecycle_delay)
            # Kernel-entry timestamps are taken after the Runtime computes the
            # forwarded timeout. Allow scheduling between those observations.
            for call in self.calls:
                self.assertLessEqual(call['at'] + call['timeout_seconds'], control_deadline + .03)
        finally:
            release.set()
            admission_started.set()
            holder.join(2)
            writer.rollback()
            writer.close()
        self.assertEqual('running', self.runtime.kernel.get('parent').state)

    def test_progress_committed_before_retry_rejects_original_stall_token(self):
        writer = self.writer()
        first_busy = threading.Event()
        def observe(*args, **kwargs):
            try:
                return self.observed_cancel(*args, **kwargs)
            except sqlite3.OperationalError:
                first_busy.set()
                raise
        def progress():
            first_busy.wait(1)
            # This actual authoritative progress update becomes visible
            # atomically when the external writer releases admission.
            writer.execute('UPDATE kernel_supervision SET progress_revision=1,progress_at=?, '
                'episode_id=NULL,episode_progress_revision=NULL WHERE execution_id=?', (time.time(), 'parent'))
            writer.execute('INSERT INTO kernel_progress_keys VALUES(?,?,?,?)',
                ('parent', self.lease.attempt, 'between-attempts', 1))
            writer.commit()
            writer.close()
        updater = threading.Thread(target=progress)
        updater.start()
        began = time.monotonic()
        try:
            with patch.object(self.runtime.kernel, 'cancel', side_effect=observe):
                with self.assertRaises(CASConflictError):
                    self.cancel(timeout=1)
            self.assertEqual(self.runtime.kernel.get('parent').state, 'running')
            self.assertEqual(self.runtime.kernel.supervision_status('parent')['progress_revision'], 1)
            self.evidence['records'].append({'scenario': 'progress_invalidates_original_token',
                'execution_state': 'running', 'original_token': self.token,
                'original_timeout': 1, 'began': began, 'elapsed': time.monotonic()-began})
            # A real commit can span more than one short admission attempt.
            # Every rejected attempt must preserve authority and spend the
            # same caller window; the final stale token must never cancel.
            self.assertGreaterEqual(len(self.calls), 2)
            self.assertTrue(all(call['expected_supervision'] == self.token for call in self.calls))
            self.assertTrue(all(call['at'] < began+1 for call in self.calls))
            for call in self.calls[:-1]:
                self.assertEqual(call['error_type'], 'OperationalError')
                self.assertEqual(call['error'], 'database is locked')
                self.assertEqual(call['changes_before'], call['changes_after'])
                self.assertFalse(call['in_transaction_after'])
            self.assertEqual(self.calls[-1]['error_type'], 'CASConflictError')
        finally:
            updater.join(1)
            if updater.is_alive():
                writer.rollback()
                writer.close()

    def _legacy_message_retries(self, message):
        # Each independent classifier probe owns its Runtime and close window.
        # This stub tests retries, not actual cancellation or cleanup evidence.
        raw = sqlite3.OperationalError(message)
        self.assertFalse(hasattr(raw, 'sqlite_errorcode'))
        calls = []
        def unavailable_once(*args, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                raise raw
            return self.runtime.kernel.get('parent')
        with patch.object(self.runtime.kernel, 'cancel', side_effect=unavailable_once):
            self.assertEqual(self.cancel().state, 'running')
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(call['expected_supervision'] == self.token for call in calls))
        self.assertEqual(self.runtime.kernel.get('parent').state, 'running')

    def _legacy_message_refused(self, message, code=None):
        raw = sqlite3.OperationalError(message)
        if code is not None:
            raw.sqlite_errorcode = code
        with patch.object(self.runtime.kernel, 'cancel', side_effect=raw) as operation:
            with self.assertRaises(sqlite3.OperationalError) as caught:
                self.cancel()
        self.assertIs(caught.exception, raw)
        self.assertEqual(operation.call_count, 1)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'running')

    def test_exact_legacy_database_lock_retries(self):
        self._legacy_message_retries('database is locked')

    def test_exact_legacy_table_lock_retries(self):
        self._legacy_message_retries('database table is locked')

    def test_exact_legacy_schema_lock_retries(self):
        self._legacy_message_retries('database schema is locked')

    def test_nonexact_legacy_lock_is_not_retried(self):
        self._legacy_message_refused('database is locked: control')

    def test_legacy_io_error_is_not_retried(self):
        self._legacy_message_refused('disk I/O error')

    def test_sqlite_error_code_overrides_legacy_text(self):
        self._legacy_message_refused('database is locked', 10)

    def test_transaction_write_followed_by_busy_is_not_retried(self):
        raw = self.actual_busy()
        calls = []
        def wrote_then_failed(*args, **kwargs):
            calls.append(kwargs)
            self.runtime.kernel.verify(self.lease)
            raise raw
        with patch.object(self.runtime.kernel, 'cancel', side_effect=wrote_then_failed):
            with self.assertRaises(sqlite3.OperationalError) as caught:
                self.cancel()
        self.assertIs(caught.exception, raw)
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'running')

    def test_known_commit_followed_by_busy_is_not_replayed(self):
        raw = self.actual_busy()
        calls = []
        def committed_then_failed(*args, **kwargs):
            calls.append(kwargs)
            self.actual_cancel(*args, **kwargs)
            raise raw
        with patch.object(self.runtime.kernel, 'cancel', side_effect=committed_then_failed):
            with self.assertRaises(sqlite3.OperationalError) as caught:
                self.cancel()
        self.assertIs(caught.exception, raw)
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'cancelled')
        local = self.runtime.observe('parent')['local_cancellation_diagnostics']
        self.assertFalse(local['persisted'])
        self.assertEqual(local['notes'][-1]['details']['authority'], 'unknown')
        self.assertEqual(local['notes'][-1]['details']['message'], str(raw))

    def test_retained_transaction_after_busy_is_not_retried(self):
        raw = self.actual_busy()
        calls = []
        def retained_transaction(*args, **kwargs):
            calls.append(kwargs)
            self.runtime.kernel._connection.execute('BEGIN IMMEDIATE')
            raise raw
        try:
            with patch.object(self.runtime.kernel, 'cancel', side_effect=retained_transaction):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    self.cancel()
            self.assertIs(caught.exception, raw)
            self.assertEqual(len(calls), 1)
            self.assertTrue(self.runtime.kernel._connection.in_transaction)
        finally:
            self.runtime.kernel._connection.rollback()

    def test_committed_effect_recovery_is_not_retried_and_preserves_cleanup_path(self):
        self.runtime.kernel.prepare_effect(self.lease, effect_id='unfinished', name='external', request={})
        with patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
            with self.assertRaises(EffectRecoveryRequiredError):
                self.cancel()
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'recovery_required')

    def test_finished_producer_drain_stops_at_deadline_and_retains_remaining(self):
        self.runtime._lifecycle_finished.update(('finished-a', 'finished-b'))
        clock = [1.0]
        def finish(token, **kwargs):
            clock[0] = 10.0
            return True
        try:
            with patch.object(runtime_module.time, 'monotonic', side_effect=lambda: clock[0]), \
                 patch.object(self.runtime, '_settlement_journal', None), \
                 patch.object(self.runtime.kernel, 'lifecycle_finish', side_effect=finish) as finished:
                self.runtime._retry_diagnostic_notes(10.0)
            self.assertEqual(finished.call_count, 1)
            self.assertEqual(len(self.runtime._lifecycle_finished), 1)
            self.assertNotIn(finished.call_args.args[0], self.runtime._lifecycle_finished)
        finally:
            self.runtime._lifecycle_finished.difference_update(('finished-a', 'finished-b'))

    def test_reserve_crossing_deadline_defers_append_until_next_drain(self):
        runtime = self.runtime
        identity = {'execution_id': 'parent', 'attempt': self.lease.attempt, 'fence': self.lease.fence}
        runtime._diagnostic_pending['boundary-note'] = (identity, 'phase', {'value': 1})
        runtime._lifecycle_note_tokens['boundary-note'] = 'boundary-token'
        clock = [1.0]
        def reserve(*args, **kwargs):
            clock[0] = 10.0
            return True
        try:
            with patch.object(runtime_module.time, 'monotonic', side_effect=lambda: clock[0]), \
                 patch.object(runtime, '_settlement_journal', None), \
                 patch.object(runtime.kernel, 'lifecycle_reserve', side_effect=reserve) as reserved, \
                 patch.object(runtime.kernel, 'lifecycle_append', return_value=(1, True)) as appended, \
                 patch.object(runtime.kernel, 'lifecycle_finish', return_value=True):
                runtime._retry_diagnostic_notes(10.0)
                self.assertEqual(reserved.call_count, 1)
                appended.assert_not_called()
                self.assertIn('boundary-note', runtime._diagnostic_pending)
                clock[0] = 1.0
                reserved.side_effect = None
                reserved.return_value = True
                runtime._retry_diagnostic_notes(10.0)
                self.assertEqual(appended.call_count, 1)
                self.assertNotIn('boundary-note', runtime._diagnostic_pending)
        finally:
            runtime._diagnostic_pending.pop('boundary-note', None)
            runtime._lifecycle_note_tokens.pop('boundary-note', None)
            runtime._lifecycle_finished.discard('boundary-token')
            runtime._lifecycle_token_generations.pop('boundary-token', None)

    def test_receiver_crossing_deadline_defers_ack_until_next_drain(self):
        runtime = self.runtime
        identity = {'execution_id': 'parent', 'attempt': self.lease.attempt, 'fence': self.lease.fence}
        runtime._diagnostic_pending['boundary-note'] = (identity, 'phase', {'value': 1})
        runtime._lifecycle_note_tokens['boundary-note'] = 'boundary-token'
        runtime._lifecycle_enqueued.add('boundary-note')
        event = {**identity, 'event_id': 'boundary-note', 'sequence': 1, 'phase': 'phase',
                 'payload': {'value': 1}, 'receiver_store_id': 'fixture'}
        clock, noted = [1.0], []
        def receive(*args, **kwargs):
            noted.append(args)
            if len(noted) == 1:
                clock[0] = 10.0
        journal = SimpleNamespace(lifecycle_note=receive)
        try:
            with patch.object(runtime_module.time, 'monotonic', side_effect=lambda: clock[0]), \
                 patch.object(runtime, '_settlement_journal', journal), \
                 patch.object(runtime.kernel, 'lifecycle_peek', side_effect=[event, event, None]), \
                 patch.object(runtime.kernel, 'lifecycle_ack', return_value=True) as ack, \
                 patch.object(runtime.kernel, 'lifecycle_finish', return_value=True):
                runtime._retry_diagnostic_notes(10.0, priority_execution_id='parent')
                ack.assert_not_called()
                self.assertIn('boundary-note', runtime._diagnostic_received)
                self.assertIn('boundary-note', runtime._diagnostic_pending)
                clock[0] = 1.0
                runtime._retry_diagnostic_notes(10.0, priority_execution_id='parent')
                self.assertEqual(ack.call_count, 1)
                self.assertEqual(len(noted), 2)
                self.assertNotIn('boundary-note', runtime._diagnostic_pending)
        finally:
            runtime._diagnostic_pending.pop('boundary-note', None)
            runtime._lifecycle_note_tokens.pop('boundary-note', None)
            runtime._lifecycle_enqueued.discard('boundary-note')
            runtime._diagnostic_received.discard('boundary-note')
            runtime._lifecycle_token_generations.pop('boundary-token', None)

    def test_legacy_receiver_identity_lookup_uses_remaining_deadline(self):
        event = {'execution_id': 'parent', 'attempt': self.lease.attempt,
                 'fence': self.lease.fence, 'event_id': 'legacy-note', 'sequence': 1,
                 'phase': 'phase', 'payload': {}, 'receiver_store_id': None}
        clock = [1.0]
        def peek(**kwargs):
            clock[0] = 10.0
            return event
        journal = SimpleNamespace(lifecycle_note=lambda *args, **kwargs: None)
        with patch.object(runtime_module.time, 'monotonic', side_effect=lambda: clock[0]), \
             patch.object(self.runtime, '_settlement_journal', journal), \
             patch.object(self.runtime.kernel, 'lifecycle_peek', side_effect=peek), \
             patch.object(self.runtime.kernel, 'kernel_store_identity') as identity:
            self.runtime._retry_diagnostic_notes(10.0)
        identity.assert_not_called()

    def test_recovery_error_with_expired_journal_evidence(self):
        self.runtime.kernel.prepare_effect(self.lease, effect_id='unfinished', name='external', request={})
        stages = []
        self.runtime.cancellation_journal = SimpleNamespace(
            _begin=lambda *args, **kwargs: 'receipt',
            _record=lambda receipt, stage, evidence, **kwargs: stages.append(stage))
        real_monotonic = time.monotonic
        elapsed = [False]
        def clock():
            return real_monotonic() + (10 if elapsed[0] else 0)
        def cleanup(*args, **kwargs):
            elapsed[0] = True
            return ()
        with patch.object(runtime_module.time, 'monotonic', side_effect=clock), \
             patch.object(self.runtime, 'recover_sandboxes', side_effect=cleanup), \
             patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
            with self.assertRaises(EffectRecoveryRequiredError) as caught:
                self.cancel(timeout=1)
        self.assertIs(caught.exception, self.raw_errors[0])
        self.assertIsInstance(caught.exception.__cause__, RuntimeError)
        self.assertIn('durable evidence', str(caught.exception.__cause__))
        self.assertIsInstance(caught.exception.__cause__.__cause__, TimeoutError)
        self.assertIn('authority_revoked', stages)
        self.assertNotIn('remote_cleanup', stages)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'recovery_required')

    def test_receipt_setup_cannot_grant_fresh_control_time(self):
        stages = []
        def slow_begin(*args, **kwargs):
            time.sleep(.13)
            return 'receipt'
        self.runtime.cancellation_journal = SimpleNamespace(_begin=slow_begin,
            _record=lambda receipt, stage, evidence, **kw: stages.append(stage))
        with patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
            with self.assertRaises(TimeoutError):
                self.cancel(timeout=.12)
        self.assertEqual(self.calls, [])
        self.assertEqual(stages, [])
        local = self.runtime.observe('parent')['local_cancellation_diagnostics']
        self.assertEqual([note['phase'] for note in local['notes']],
                         ['cancellation_requested', 'cancellation_failure'])
        self.assertTrue(all(not note['persisted'] for note in local['notes']))
        self.assertTrue(all(note['request_receipt_id'] == 'receipt' and note['request_persisted']
                            for note in local['notes']))
        self.assertEqual(self.runtime.kernel.get('parent').state, 'running')

    def test_postcommit_evidence_uses_original_deadline_and_cleanup_still_runs(self):
        stages, cleanup = [], []
        self.runtime.cancellation_journal = SimpleNamespace(
            _begin=lambda *args, **kwargs: 'receipt',
            _record=lambda receipt, stage, evidence, **kwargs: stages.append((stage, kwargs)))
        def slow_note(*args, **kwargs):
            time.sleep(.18)
            return False
        original_cleanup = self.runtime.recover_sandboxes
        def observed_cleanup(*args, **kwargs):
            cleanup.append(True)
            return original_cleanup(*args, **kwargs)
        with patch.object(self.runtime, '_diagnostic_note', side_effect=slow_note), \
             patch.object(self.runtime, '_retry_diagnostic_notes') as retries, \
             patch.object(self.runtime, 'observation_journal', None), \
             patch.object(self.runtime, 'recover_sandboxes', side_effect=observed_cleanup):
            with self.assertRaisesRegex(RuntimeError, 'durable evidence') as caught:
                self.cancel(timeout=.12)
        self.assertIsInstance(caught.exception.__cause__, TimeoutError)
        self.assertEqual(stages, [])
        retries.assert_not_called()
        self.assertEqual(cleanup, [True])
        self.assertEqual(self.runtime.kernel.get('parent').state, 'cancelled')
        local = self.runtime.observe('parent')['local_cancellation_diagnostics']
        self.assertTrue({'cancellation_requested', 'cancellation_authority_revoked',
                         'cancellation_process_cleanup', 'cancellation_remote_cleanup'} <=
                        {note['phase'] for note in local['notes']})
        self.assertFalse(local['persisted'])

    def test_optional_diagnostics_share_one_budget_and_later_facts_stay_queued(self):
        real_clock = time.monotonic
        offset = [0.0]
        note_timeouts, drains, observation_calls = [], [], []
        real_note = self.runtime._diagnostic_note
        def clock():
            return real_clock() + offset[0]
        def note(*args, **kwargs):
            note_timeouts.append(kwargs['timeout_seconds'])
            return real_note(*args, **kwargs)
        def drain(deadline, **kwargs):
            drains.append((deadline, clock(), kwargs.get('priority_execution_id')))
            if len(drains) == 1:
                offset[0] = .2
        observation = SimpleNamespace(phase=lambda *args, **kwargs: observation_calls.append(args))
        with patch.object(runtime_module.time, 'monotonic', side_effect=clock), \
             patch.object(self.runtime, '_diagnostic_note', side_effect=note), \
             patch.object(self.runtime, '_retry_diagnostic_notes', side_effect=drain), \
             patch.object(self.runtime, 'observation_journal', observation):
            result = self.cancel(timeout=1)
        self.assertEqual(result.state, 'cancelled')
        self.assertGreaterEqual(len(note_timeouts), 4)
        self.assertGreater(note_timeouts[0], 0)
        self.assertTrue(all(value == 0 for value in note_timeouts[1:]))
        self.assertEqual(observation_calls, [])
        phases = {item[1] for item in self.runtime._diagnostic_pending.values()}
        self.assertTrue({'cancellation_requested', 'cancellation_authority_revoked',
                         'cancellation_process_cleanup', 'cancellation_remote_cleanup'} <= phases)
        self.assertTrue(all(deadline <= now for deadline, now, priority in drains[1:] if priority == 'parent'))

    def test_failed_cancel_local_diagnostics_are_bounded_without_journal_io(self):
        options = ObservationOptions(queue_items=2, queue_bytes=1200, query_bytes=4096)
        with Kernel.open_sqlite(self.root/'bounded.sqlite3', {'unused': unused},
                               isolation_mode='thread', observation_options=options) as runtime:
            queued = runtime.submit(runtime.command('unused', execution_id='bounded',
                idempotency_key='bounded', correlation_id='bounded', timeout_seconds=5, payload={}))
            raw = RuntimeError('original failure ' + 'x' * 16000)
            with patch.object(runtime.kernel, 'cancel', side_effect=raw), \
                    patch.object(runtime, '_diagnostic_note') as notes, \
                    patch.object(runtime_module.ObservationJournal, 'phase') as phases:
                for _ in range(3):
                    with self.assertRaises(RuntimeError) as caught:
                        runtime.cancel('bounded', expected_revision=queued.revision, timeout_seconds=.2)
                    self.assertIs(caught.exception, raw)
                notes.assert_not_called()
                phases.assert_not_called()
            with patch.object(runtime, 'observation_journal', None), \
                    patch.object(runtime_module.sqlite3, 'connect', side_effect=AssertionError('unexpected query SQL')):
                report = runtime.observe('bounded')
            self.assertFalse(report['complete'])
            local = report['local_cancellation_diagnostics']
            self.assertLessEqual(len(local['notes']), 2)
            self.assertTrue(local['loss_observed'])
            self.assertEqual(local['loss_scope'], 'runtime')
            self.assertLessEqual(len(json.dumps(report, ensure_ascii=False).encode('utf-8')), options.query_bytes)
            self.assertEqual(runtime.kernel.get('bounded').revision, queued.revision)
            self.evidence['records'].append({'scenario': 'bounded_local_failure_no_storage', 'report': report})

    def test_successful_cancel_keeps_local_facts_when_optional_writers_exhaust_its_allowance(self):
        journal = self.runtime._settlement_journal
        kernel = self.runtime.kernel
        identity = ('parent', self.lease.attempt, self.lease.fence)
        phases = {'cancellation_requested', 'cancellation_authority_revoked',
                  'cancellation_process_cleanup', 'cancellation_remote_cleanup'}
        writers = []
        try:
            for path in (journal.path, self.runtime.observation_journal.path):
                writer = sqlite3.connect(path, timeout=.1)
                writers.append(writer)
                writer.execute('BEGIN IMMEDIATE')
            before = time.monotonic()
            with patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
                result = self.cancel(timeout=.3)
            elapsed = time.monotonic() - before
            self.assertEqual('cancelled', result.state)
            self.assertEqual(1, len(self.calls))
            # Two independently held writers must share the original allowance;
            # each cancellation phase cannot start another pair of .1s waits.
            self.assertLess(elapsed, .6)
            report = self.runtime.observe('parent', timeout=1)
            local = report['local_cancellation_diagnostics']
            self.assertFalse(report['complete'])
            self.assertFalse(local['persisted'])
            notes = {item['phase']: item for item in local['notes']}
            self.assertEqual(phases, set(notes))
            for note in notes.values():
                self.assertFalse(note['persisted'])
                self.assertNotIn('persisted_at', note)
                self.assertEqual({'execution_id': 'parent', 'attempt': self.lease.attempt,
                    'fence': self.lease.fence}, note['identity'])
            self.assertLessEqual(notes['cancellation_requested']['captured_at'],
                                 notes['cancellation_authority_revoked']['captured_at'])
            held = journal.inspect_notes('parent', timeout_seconds=1)
            self.assertTrue(held['complete'])
            self.assertEqual([], held['notes'])
            with self.runtime._diagnostic_pending_lock:
                pending = dict(self.runtime._diagnostic_pending)
            self.assertEqual(len(phases), len(pending))
            self.assertEqual(phases, {phase for _, phase, _ in pending.values()})
            self.evidence['records'].append({'scenario': 'successful_cancel_optional_writers_held',
                'original_timeout': .3, 'elapsed': elapsed, 'report': report})
        finally:
            for writer in writers:
                try:
                    writer.rollback()
                finally:
                    writer.close()
        # Verify delivery after the fixture removes contention, before close.
        self.runtime._drain_diagnostic_notes(time.monotonic() + 3)
        durable = journal.inspect_notes('parent', timeout_seconds=1)
        acknowledged = {event_id: kernel.lifecycle_event_delivered(
            event_id, identity=identity, timeout_seconds=1) for event_id in pending}
        open_producers = kernel.lifecycle_list_open_producers(timeout_seconds=1)['producers']
        self.evidence['records'].append({'scenario': 'successful_cancel_optional_writers_released',
            'durable': durable, 'acknowledged': acknowledged, 'open_producers': open_producers})
        self.assertTrue(durable['complete'])
        self.assertEqual(list(pending.values()), [
            (note['identity'], note['phase'], note['evidence']) for note in durable['notes']])
        self.assertEqual(dict.fromkeys(pending, True), acknowledged)
        self.assertEqual([], open_producers)
        self.assertFalse(self.runtime._diagnostic_close_pending())
        self.assertEqual('cancelled', kernel.get('parent').state)

    def test_failed_cancel_historical_filters_and_restart_do_not_claim_durability(self):
        path = self.root/'historical.sqlite3'
        with Kernel.open_sqlite(path, {'unused': unused}, isolation_mode='thread') as runtime:
            queued = runtime.submit(runtime.command('unused', execution_id='historical',
                idempotency_key='historical', correlation_id='historical', timeout_seconds=5, payload={}))
            raw = RuntimeError('control operation raised before returning')
            with patch.object(runtime.kernel, 'cancel', side_effect=raw):
                with self.assertRaises(RuntimeError) as caught:
                    runtime.cancel('historical', expected_revision=queued.revision)
                self.assertIs(caught.exception, raw)
            # The raised operation leaves its producer's final evidence
            # uncertain. This fixture knows the patched call returned and
            # explicitly authorizes recovery before admitting a new attempt.
            kernel = runtime.kernel
            identity = ('historical', queued.attempt, queued.fence)
            producers = [item for item in kernel.lifecycle_list_open_producers()['producers']
                         if (item['execution_id'], item['attempt'], item['fence']) == identity]
            self.assertEqual(len(producers), 1)
            self.assertIsNone(kernel.claim_and_start('manual-owner', execution_id='historical'))
            journal = runtime._settlement_journal
            def verify(credential, operation, observed, event):
                proof = (event or {}).get('proof', {})
                committed = operation == 'ack' and journal.lifecycle_receipt_committed(
                    {key: observed[key] for key in ('execution_id', 'attempt', 'fence')},
                    event['phase'], event['payload'], store_id=event['store_id'],
                    outbox_sequence=event['sequence'])
                return {'allowed': True, 'expires_at': kernel._wall_time() + 100,
                        'producer_dead': operation == 'recover' and proof.get('returned') is True,
                        'evidence_unknown_acknowledged': proof.get('unknown_acknowledged') is True,
                        'receiver_committed': committed}
            kernel._lifecycle_verifier = verify
            self.assertTrue(kernel.lifecycle_recover_producer(producers[0]['token'],
                {'returned': True, 'unknown_acknowledged': True}, identity=identity))
            runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True)
            self.assertIsNone(kernel.lifecycle_peek(execution_id='historical'))
            lease = runtime.kernel.claim_and_start('manual-owner', execution_id='historical')
            self.assertGreater(lease.attempt, queued.attempt)
            for filters in ({'attempt': queued.attempt}, {'fence': queued.fence},
                            {'attempt': queued.attempt, 'fence': queued.fence}):
                report = runtime.observe('historical', **filters)
                local = report['local_cancellation_diagnostics']
                self.assertEqual(len(local['notes']), 2)
                self.assertTrue(all(note['identity'] == {'execution_id': 'historical',
                    'attempt': queued.attempt, 'fence': queued.fence} for note in local['notes']))
                self.assertTrue(all(note['identity_scope'] == 'kernel_execution' and
                                    note['workflow_metadata'] == 'unknown' for note in local['notes']))
                self.evidence['records'].append({'scenario': 'historical_local_failure',
                    'filters': filters, 'local': local})
            self.assertNotIn('local_cancellation_diagnostics', runtime.observe('historical'))
        with Kernel.open_sqlite(path, {'unused': unused}, isolation_mode='thread') as reopened:
            self.assertNotIn('local_cancellation_diagnostics',
                             reopened.observe('historical', attempt=queued.attempt, fence=queued.fence))
            self.assertEqual(reopened.kernel.get('historical').attempt, lease.attempt)

    def test_secondary_diagnostic_rendering_cannot_replace_original_error(self):
        class Unrenderable(RuntimeError):
            def __str__(self):
                raise ValueError('secondary rendering failure')
        raw = Unrenderable()
        with patch.object(self.runtime.kernel, 'cancel', side_effect=raw):
            with self.assertRaises(Unrenderable) as caught:
                self.cancel()
        self.assertIs(caught.exception, raw)
        local = self.runtime.observe('parent')['local_cancellation_diagnostics']
        self.assertTrue(local['loss_observed'])
        self.assertEqual(local['loss_scope'], 'runtime')

    def test_real_kernel_lock_admission_release_uses_the_original_deadline(self):
        ready = threading.Event()
        def hold():
            with self.runtime.kernel._lock:
                ready.set()
                time.sleep(.22)
        holder = threading.Thread(target=hold)
        holder.start()
        self.assertTrue(ready.wait(.5))
        before = time.monotonic()
        try:
            with patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
                result = self.cancel(timeout=1)
            self.assertEqual(result.state, 'cancelled')
            self.assertEqual(len(self.calls), 1)
            self.assertGreater(self.calls[0]['at']-before, .20)
            self.assertLess(time.monotonic()-before, 5)
            self.evidence['records'].append({'scenario': 'kernel_lock_admission_release',
                'original_timeout': 5, 'elapsed': time.monotonic()-before})
        finally:
            holder.join(1)

    def test_receipt_evidence_failure_is_surfaced_after_revocation_without_business_retry(self):
        raw = self.actual_busy()
        authority = threading.Event()
        authority.set()
        self.runtime._thread_authority_by_execution[('parent', self.lease.attempt, self.lease.fence)] = authority
        def failed_begin(*args, **kwargs):
            raise raw
        self.runtime.cancellation_journal = SimpleNamespace(_begin=failed_begin)
        with patch.object(self.runtime.kernel, 'cancel', side_effect=self.observed_cancel):
            with self.assertRaises(RuntimeError) as caught:
                self.cancel()
        self.assertIs(caught.exception.__cause__, raw)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.runtime.kernel.get('parent').state, 'cancelled')
        self.assertFalse(authority.is_set())


if __name__ == '__main__':
    unittest.main()
