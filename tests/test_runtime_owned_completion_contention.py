"""A transient completion admission must not strand an on-time result."""
import contextlib
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from tests import test_runtime_delivery_v8_integration as fixture


class OwnedCompletionContentionTests(unittest.TestCase):
    def test_delivery_guard_contention_preserves_captured_return(self):
        self.exercise_delivery_guard('success')

    def test_delivery_guard_stop_does_not_commit(self):
        self.exercise_delivery_guard('stop')

    def test_delivery_guard_revocation_does_not_commit(self):
        self.exercise_delivery_guard('revoked')

    def test_delivery_guard_expiry_does_not_commit(self):
        self.exercise_delivery_guard('expiry')

    def exercise_delivery_guard(self, mode):
        root = Path(tempfile.mkdtemp(prefix='sdk-owned-delivery-guard-'))
        calls, holders = [], []
        def handler(payload, context):
            calls.append(True)
            return 'done'
        handler.__execution_kernel_revision__ = 'owned-delivery-guard-v1'
        runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
            root, handler,
            timeout_seconds=(3.5 if os.name == 'nt' else 1) if mode == 'expiry' else (10 if os.name == 'nt' else 5))
        original = runtime._complete_live_owned_candidate
        ready = threading.Event()
        def complete(*args, **kwargs):
            def hold():
                with activation._condition:
                    ready.set()
                    if mode == 'stop':
                        runtime._stop_requested.set()
                    elif mode == 'revoked':
                        args[0].revoked = True
                    time.sleep((4.0 if os.name == 'nt' else 1.2) if mode == 'expiry' else .3)
            thread = threading.Thread(target=hold)
            holders.append(thread)
            thread.start()
            self.assertTrue(ready.wait(5 if os.name == 'nt' else 1))
            return original(*args, **kwargs)
        try:
            with patch.object(runtime, '_complete_live_owned_candidate', side_effect=complete):
                result = runtime.run_once()
            self.assertEqual(result.execution_id, 'job')
            if mode == 'success':
                self.assertEqual(result.state, 'succeeded')
                self.assertEqual(result.result.value, 'done')
            else:
                self.assertNotEqual(result.state, 'succeeded')
                self.assertIsNone(runtime.kernel.get('job').result)
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(holders), 1)
        finally:
            for thread in holders:
                thread.join(6 if os.name == 'nt' else 2)
            runtime.close()
            activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_owned_decision_control_admission_preserves_captured_return(self):
        self.exercise_decision_control('success')

    def test_owned_decision_control_stop_does_not_commit(self):
        self.exercise_decision_control('stop')

    def test_owned_decision_control_revocation_does_not_commit(self):
        self.exercise_decision_control('revoked')

    def test_owned_decision_control_original_deadline_does_not_commit(self):
        self.exercise_decision_control('expiry')

    def test_owned_decision_body_timeout_is_not_retried(self):
        self.exercise_decision_control('body')

    def exercise_decision_control(self, mode):
        root = Path(tempfile.mkdtemp(prefix='sdk-owned-decision-control-'))
        calls, candidates, holders = [], [], []
        unrelated_progress, released = [], []

        def handler(payload, context):
            calls.append(True)
            return 'done'

        handler.__execution_kernel_revision__ = 'owned-decision-control-v1'
        runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
            root, handler,
            timeout_seconds=(3.5 if os.name == 'nt' else 1) if mode == 'expiry' else (10 if os.name == 'nt' else 5))
        original = runtime.kernel._complete_owned_handler_result

        def complete(owner, lease, candidate, **kwargs):
            candidates.append(candidate.to_json())
            if len(candidates) == 1:
                ready = threading.Event()

                def hold():
                    with runtime.kernel._lock:
                        ready.set()
                        if mode in {'stop', 'revoked'}:
                            time.sleep(.05)
                            if mode == 'stop':
                                runtime._stop_requested.set()
                            else:
                                owner.revoked = True
                        time.sleep((4.0 if os.name == 'nt' else 1.2) if mode == 'expiry' else .3)
                        released.append(time.monotonic())

                def unrelated():
                    time.sleep(.15)
                    with runtime._lifecycle_lock:
                        unrelated_progress.append(time.monotonic())

                if mode == 'success':
                    observer = threading.Thread(target=unrelated)
                    holders.append(observer)
                    observer.start()
                thread = threading.Thread(target=hold)
                holders.append(thread)
                thread.start()
                self.assertTrue(ready.wait(5 if os.name == 'nt' else 1))
            return original(owner, lease, candidate, **kwargs)

        body_entries = []
        validate = runtime.kernel._validate_result
        def validate_result(*args, **kwargs):
            if mode == 'body':
                body_entries.append(True)
                from dispatcher_sdk.execution_kernel.errors import _ControlAdmissionTimeout
                raise _ControlAdmissionTimeout('injected body error')
            return validate(*args, **kwargs)

        try:
            with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=complete), \
                    patch.object(runtime.kernel, '_validate_result', side_effect=validate_result):
                result = runtime.run_once(execution_id='job')
            if mode == 'success':
                self.assertEqual(result.state, 'succeeded')
                self.assertEqual(len(unrelated_progress), 1)
                self.assertLess(unrelated_progress[0], released[0])
            else:
                self.assertNotEqual(result.state, 'succeeded')
                self.assertIsNone(runtime.kernel.get('job').result)
                if mode == 'body':
                    self.assertEqual(len(body_entries), 1)
                    self.assertEqual(len(candidates), 2)
            self.assertEqual(len(calls), 1)
            self.assertTrue(all(candidate == candidates[0] for candidate in candidates))
        finally:
            for thread in holders:
                thread.join(6 if os.name == 'nt' else 2)
            runtime.close()
            activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_control_lock_release_before_original_deadline_preserves_candidate(self):
        self.exercise_candidate_read('success')

    def test_stop_during_candidate_read_admission_does_not_commit(self):
        self.exercise_candidate_read('stop')

    def test_deadline_during_candidate_read_admission_does_not_commit(self):
        self.exercise_candidate_read('expiry')

    def exercise_candidate_read(self, mode):
        root = Path(tempfile.mkdtemp(prefix='sdk-owned-candidate-read-'))
        calls, holders = [], []
        def handler(payload, context):
            calls.append(True)
            return 'done'
        handler.__execution_kernel_revision__ = 'owned-candidate-read-v1'
        runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
            root, handler,
            timeout_seconds=(3.5 if os.name == 'nt' else 1) if mode == 'expiry' else (10 if os.name == 'nt' else 5))
        original = runtime.kernel._capture_owned_return
        def capture(*args, **kwargs):
            value = original(*args, **kwargs)
            ready = threading.Event()
            def hold():
                with runtime.kernel._lock:
                    ready.set()
                    if mode == 'stop':
                        time.sleep(.06)
                        runtime._stop_requested.set()
                    time.sleep((4.0 if os.name == 'nt' else 1.2) if mode == 'expiry' else .4)
            thread = threading.Thread(target=hold)
            holders.append(thread)
            thread.start()
            self.assertTrue(ready.wait(5 if os.name == 'nt' else 1))
            return value
        try:
            with patch.object(runtime.kernel, '_capture_owned_return', side_effect=capture):
                result = runtime.run_once(execution_id='job')
            if mode == 'success':
                self.assertEqual(result.state, 'succeeded')
            else:
                self.assertNotEqual(result.state, 'succeeded')
                self.assertIsNone(runtime.kernel.get('job').result)
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(holders), 1)
        finally:
            for thread in holders:
                thread.join(6 if os.name == 'nt' else 2)
            runtime.close()
            activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_lifecycle_release_within_original_budget_commits_candidate(self):
        self.exercise_lifecycle('success')

    def test_stop_during_lifecycle_admission_never_commits(self):
        self.exercise_lifecycle('stop')

    def test_deadline_during_lifecycle_admission_never_commits(self):
        self.exercise_lifecycle('expiry')

    def test_lifecycle_contention_before_candidate_does_not_drop_return(self):
        self.exercise_lifecycle('success', before_candidate=True)

    def test_stop_before_candidate_never_commits(self):
        self.exercise_lifecycle('stop', before_candidate=True)

    def test_deadline_before_candidate_never_commits(self):
        self.exercise_lifecycle('expiry', before_candidate=True)

    def exercise_lifecycle(self, mode, *, before_candidate=False):
        root = Path(tempfile.mkdtemp(prefix='sdk-owned-lifecycle-contention-'))
        calls = []
        def handler(payload, context):
            calls.append(True)
            return 'done'
        handler.__execution_kernel_revision__ = 'owned-lifecycle-contention-v1'
        runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
            root, handler,
            timeout_seconds=(7.0 if os.name == 'nt' else 1) if mode == 'expiry' else (15 if os.name == 'nt' else 5))
        original = runtime._complete_live_owned_candidate
        original_effects = runtime.kernel.effect_ids_for_attempt
        holders = []
        def start_holder():
            ready = threading.Event()
            def hold():
                with runtime._lifecycle_lock:
                    ready.set()
                    if mode == 'stop':
                        time.sleep(.06)
                        runtime._stop_requested.set()
                    time.sleep((8.0 if os.name == 'nt' else 1.2) if mode == 'expiry' else .25)
            thread = threading.Thread(target=hold)
            holders.append(thread)
            thread.start()
            self.assertTrue(ready.wait(8 if os.name == 'nt' else 1))
        def complete(*args, **kwargs):
            if not before_candidate:
                start_holder()
            return original(*args, **kwargs)
        def effects(*args, **kwargs):
            value = original_effects(*args, **kwargs)
            if (before_candidate and not holders and
                    kwargs.get('states') == {'prepared', 'performing', 'committed', 'indeterminate'}):
                start_holder()
            return value
        try:
            with patch.object(runtime, '_complete_live_owned_candidate', side_effect=complete), \
                    patch.object(runtime.kernel, 'effect_ids_for_attempt', side_effect=effects):
                result = runtime.run_once(execution_id='job')
            self.assertEqual(len(holders), 1)
            if mode == 'success':
                self.assertEqual(result.state, 'succeeded')
            else:
                self.assertNotEqual(result.state, 'succeeded')
                self.assertIsNone(runtime.kernel.get('job').result)
            self.assertEqual(len(calls), 1)
        finally:
            for thread in holders:
                thread.join(10 if os.name == 'nt' else 2)
                self.assertFalse(thread.is_alive())
            runtime.close()
            activation.close(deadline_at=time.monotonic() + (8 if os.name == 'nt' else 2))

    def test_writer_release_within_original_budget_commits_same_candidate(self):
        self.exercise('success')

    def test_ordinary_failure_uses_same_bounded_completion_retry(self):
        self.exercise('failure')

    def test_stop_during_admission_does_not_commit_candidate(self):
        self.exercise('stop')

    def test_original_deadline_stops_admission_retry(self):
        self.exercise('expiry')

    def test_unclassified_failure_never_retries(self):
        self.exercise('unknown')

    def test_committed_response_loss_uses_exact_receipt_without_retry(self):
        self.exercise('lost_response')

    def test_admitted_body_uses_original_work_deadline(self):
        self.exercise('body')

    def exercise(self, mode):
        root = Path(tempfile.mkdtemp(prefix='sdk-owned-completion-contention-'))
        candidates, returns, holders, errors, attempts = [], [], [], [], []

        def handler(payload, context):
            returns.append(time.monotonic())
            if mode == 'failure':
                raise ValueError('original failure')
            return 'done'
        handler.__execution_kernel_revision__ = 'owned-completion-contention-v1'
        runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
            root, handler,
            timeout_seconds=(7.0 if os.name == 'nt' else 2) if mode == 'expiry' else (15 if os.name == 'nt' else 5))
        original = runtime.kernel._complete_owned_handler_result

        def complete(owner, lease, result, **kwargs):
            candidates.append(result.to_dict())
            if mode == 'unknown':
                raise sqlite3.OperationalError('database is locked')
            if mode == 'lost_response':
                original(owner, lease, result, **kwargs)
                raise TimeoutError('commit response lost')
            if len(candidates) == 1:
                ready = threading.Event()
                def hold():
                    try:
                        with contextlib.closing(sqlite3.connect(runtime.kernel.db_path)) as connection, connection:
                            connection.execute('BEGIN IMMEDIATE')
                            ready.set()
                            if mode == 'stop':
                                time.sleep(.06)
                                runtime._stop_requested.set()
                            time.sleep((8.0 if os.name == 'nt' else 2.5) if mode == 'expiry' else .25)
                            connection.rollback()
                    except BaseException as error:
                        errors.append(error)
                        ready.set()
                thread = threading.Thread(target=hold)
                holders.append(thread)
                thread.start()
                self.assertTrue(ready.wait(8 if os.name == 'nt' else 1))
                self.assertFalse(errors)
            try:
                return original(owner, lease, result, **kwargs)
            except Exception as error:
                attempts.append({'type': type(error).__name__, 'message': str(error),
                                 'evidence': len(kwargs.get('_begin_failure', []))})
                raise

        validate = runtime.kernel._validate_result
        def validate_result(*args, **kwargs):
            if mode == 'body':
                time.sleep(.12)
            return validate(*args, **kwargs)

        try:
            with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=complete), \
                    patch.object(runtime.kernel, '_validate_result', side_effect=validate_result):
                result = runtime.run_once(execution_id='job')
            for thread in holders:
                thread.join(10 if os.name == 'nt' else 2)
                self.assertFalse(thread.is_alive())
            self.assertFalse(errors)
            self.assertEqual(len(returns), 1)
            if mode in {'stop', 'expiry', 'unknown'}:
                self.assertNotEqual(result.state, 'succeeded')
                self.assertIsNone(runtime.kernel.get('job').result)
                if mode == 'unknown':
                    self.assertEqual(len(candidates), 1)
                    with contextlib.closing(sqlite3.connect((root / 'kernel.settlements.sqlite3').as_uri() + '?mode=ro', uri=True)) as db, db:
                        payload = json.loads(db.execute(
                            'SELECT payload_json FROM settlement_records WHERE execution_id=?', ('job',)).fetchone()[0])
                    self.assertEqual(payload['outcome']['_sdk_completion_decision_error'], {
                        'phase': 'owned_decision', 'exception_type': 'OperationalError'})
            else:
                self.assertEqual(result.state, 'failed' if mode == 'failure' else 'succeeded')
                self.assertEqual(result.result.result_id, candidates[0]['result_id'])
                if mode == 'lost_response':
                    self.assertEqual(len(candidates), 1)
            self.assertTrue(all(item == candidates[0] for item in candidates))
        finally:
            for thread in holders:
                thread.join(10 if os.name == 'nt' else 2)
            evidence = {'candidates': candidates, 'handler_returns': returns, 'attempt_errors': attempts,
                        'state': runtime.kernel.get('job').state}
            (root / 'evidence.json').write_text(json.dumps(evidence, indent=2))
            print('owned_completion_contention_evidence=' + str(root / 'evidence.json'))
            runtime.close()
            activation.close(deadline_at=time.monotonic() + (8 if os.name == 'nt' else 2))
