"""A real retained sample ACK racing its caller must not cause a new sample.

Only the exception-delivery interval is gated. SQLite samples, publication,
receipts, clocks and authority remain real; no SDK tables are mutated.
"""
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel, ExecutionCommandV2, RetryPolicy, StaleFenceError
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel import context as handler_context, supervision
from tests._acceptance_evidence import retained_directory


class EntryCaptureAckRaceTests(unittest.TestCase):
    def test_ack_between_calls_consumes_original_sample(self):
        self.run_between_calls()

    def test_ack_after_owner_admission_delay_consumes_original_sample(self):
        self.run_between_calls(owner_busy=True)

    def test_ack_between_calls_requires_its_exact_fact(self):
        for invalid in ('token', 'capture', 'entry', 'cleanup'):
            with self.subTest(invalid=invalid):
                self.run_between_calls(invalid)

    def run_between_calls(self, invalid=None, *, owner_busy=False):
        root = retained_directory('sdk-entry-ack-between-calls-')
        kernel = SQLiteKernel(root / 'kernel.sqlite3')
        self.addCleanup(kernel.close)
        command = ExecutionCommandV2('entry', 'entry', 'fixture', 'run', None,
            'fixture', 1, RetryPolicy(), 30, {})
        kernel.submit(command)
        lease = kernel.claim_and_start('worker')
        envelope = kernel.prepare_execution_budget(lease)
        deadline = time.monotonic() + 10
        context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
            budget_envelope=envelope, service_spec={'guard_budget': True,
                '_entry_startup_deadline': deadline})
        self.addCleanup(context.close)
        owner = _KernelBudgetCapture(kernel, command.execution_id)
        context._budget_capture = owner
        samples, errors = [], []
        original_sample = supervision.sample_clock
        original_call = _KernelBudgetCapture.__call__
        acknowledged = False
        lock_held, release_lock = threading.Event(), threading.Event()

        def hold_owner():
            with owner._lock:
                lock_held.set()
                release_lock.wait(3)

        holder = threading.Thread(target=hold_owner)

        def delay_publication(**kwargs):
            time.sleep(.12)
            samples.append(original_sample(**kwargs))
            return samples[-1]

        def observe_error(capture, *args, **kwargs):
            try:
                return original_call(capture, *args, **kwargs)
            except TimeoutError as error:
                errors.append(error)
                if owner_busy and len(errors) == 2:
                    self.assertEqual(str(error), 'budget capture owner admission timed out')
                    release_lock.set()
                raise

        def acknowledge_between_attempts(seconds):
            nonlocal acknowledged
            if owner_busy and holder.ident is None:
                holder.start()
                self.assertTrue(lock_held.wait(2))
                return
            if not acknowledged:
                token, captured = owner._pending
                self.assertIsNotNone(captured)
                self.assertFalse(kernel._drain_budget_samples(time.monotonic() + 1))
                self.assertIsNone(owner._pending)
                self.assertEqual(owner._published_token, token)
                if invalid == 'token':
                    owner._published_token = 'different-token'
                elif invalid == 'capture':
                    errors[0].budget_sample_envelope = captured.with_clock_floor(captured.checkpoint)
                elif invalid == 'entry':
                    owner._published_entry = True
                elif invalid == 'cleanup':
                    errors[0].__cause__ = RuntimeError('unconfirmed cleanup')
                acknowledged = True
            time.sleep(seconds)

        try:
            with patch.object(handler_context, 'time', SimpleNamespace(
                        monotonic=time.monotonic, sleep=acknowledge_between_attempts)), \
                    patch.object(supervision, 'sample_clock', side_effect=delay_publication), \
                    patch.object(_KernelBudgetCapture, '__call__', observe_error):
                if invalid is None:
                    result = context._capture_entry_budget()
                    self.assertEqual(result.constraints, envelope.constraints)
                    self.assertEqual(result.started_at, envelope.started_at)
                    self.assertEqual(result.checkpoint, owner._published.checkpoint)
                else:
                    with self.assertRaises(TimeoutError) as caught:
                        context._capture_entry_budget()
                    self.assertIs(caught.exception, errors[0])
        finally:
            release_lock.set()
            if holder.ident is not None:
                holder.join(2)
                self.assertFalse(holder.is_alive())
        self.assertTrue(acknowledged)
        self.assertEqual(len(samples), 1)
        self.assertLess(time.monotonic(), deadline)

    def run_race(self, mode='exact', *, retained_retry=False):
        root = retained_directory('sdk-entry-ack-race-test-')
        kernel = SQLiteKernel(root / 'kernel.sqlite3')
        self.addCleanup(kernel.close)
        command = ExecutionCommandV2('entry', 'entry', 'fixture', 'run', None,
            'fixture', 1, RetryPolicy(), .2 if mode == 'work_expired' else 30, {})
        kernel.submit(command)
        lease = kernel.claim_and_start('worker')
        envelope = kernel.prepare_execution_budget(lease)
        if mode == 'work_expired':
            envelope = envelope.enter_handler(.2, origin_id=command.execution_id,
                                               sample=supervision.sample_clock())
        active = threading.Event()
        active.set()
        entry_started = time.monotonic()
        entry_deadline = entry_started + (.18 if retained_retry and mode == 'expired' else .08 if mode == 'expired' else 3)
        context = HandlerContext(command, lease, HandlerEffects(kernel, lease, active.is_set),
            budget_envelope=envelope, service_spec={'guard_budget': True,
                '_entry_startup_deadline': entry_deadline})
        owner = _KernelBudgetCapture(kernel, command.execution_id)
        context._budget_capture = owner
        caught, drained = threading.Event(), threading.Event()
        errors, samples, observed = [], [], {}
        original_call = _KernelBudgetCapture.__call__
        original_sample = supervision.sample_clock
        original_finish = kernel._finish_budget_sample
        original_entry_sample = context._sample
        caller_thread = threading.get_ident()
        failures_seen = []

        def entry_monotonic():
            # In the expiry case, cross the original startup cutoff exactly
            # after the ACK. SQLite's clock and deadlines remain real.
            if mode == 'expired':
                return entry_deadline if observed.get('exact_ack') else entry_started
            if mode == 'work_expired':
                return entry_started
            return time.monotonic()

        def entry_sample():
            if mode == 'work_expired' and not observed.get('exact_ack'):
                return envelope.checkpoint
            return original_entry_sample()

        def delayed_finish(*args, **kwargs):
            if retained_retry and threading.get_ident() == caller_thread and failures_seen:
                time.sleep(.12)
                raise TimeoutError('injected retained publication admission timeout')
            return original_finish(*args, **kwargs)

        def sample(**kwargs):
            samples.append(time.monotonic())
            if len(samples) == 1:
                time.sleep(.12)  # Exceed the unchanged <=100ms sampling call.
            return original_sample(**kwargs)

        def maintenance():
            if not caught.wait(2):
                errors.append('failure not observed')
                return
            try:
                observed['drain_remaining'] = kernel._drain_budget_samples(time.monotonic() + 1)
            except Exception as exc:
                errors.append(type(exc).__name__)
            finally:
                drained.set()

        def deliver_failure(capture, *args, **kwargs):
            try:
                return original_call(capture, *args, **kwargs)
            except TimeoutError as exc:
                failures_seen.append(exc)
                if retained_retry and len(failures_seen) == 1:
                    raise
                self.assertIs(capture, owner)
                self.assertIsNotNone(capture._pending)
                token, fact = capture._pending
                self.assertIsNotNone(fact)
                caught.set()
                self.assertTrue(drained.wait(2))
                observed['exact_ack'] = (capture._pending is None
                    and capture._published_token == token and capture._published == fact)
                self.assertTrue(observed['exact_ack'])
                if mode == 'token':
                    exc.budget_sample_token = 'different-token'
                elif mode == 'owner':
                    exc.budget_sample_owner = object()
                elif mode == 'envelope':
                    exc.budget_sample_envelope = fact.enter_handler(30,
                        origin_id='different-origin', sample=original_sample())
                elif mode == 'pending':
                    capture._pending = (token, None)
                elif mode == 'retained_identity':
                    exc.budget_sample_envelope = fact.with_clock_floor(fact.checkpoint)
                elif mode == 'entry':
                    capture._published_entry = True
                elif mode == 'revoked_lease':
                    kernel.cancel(lease)
                elif mode == 'cancelled':
                    active.clear()
                elif mode == 'cause':
                    exc.__cause__ = RuntimeError('cleanup unconfirmed')
                elif mode == 'context':
                    exc.__context__ = RuntimeError('cleanup unconfirmed')
                observed['original_error'] = exc
                raise

        thread = threading.Thread(target=maintenance)
        thread.start()
        result = failure = None
        try:
            with patch.object(supervision, 'sample_clock', side_effect=sample), \
                    patch.object(handler_context, 'time', SimpleNamespace(monotonic=entry_monotonic, sleep=time.sleep)), \
                    patch.object(context, '_sample', side_effect=entry_sample), \
                    patch.object(_KernelBudgetCapture, '__call__', deliver_failure), \
                    patch.object(kernel, '_finish_budget_sample', delayed_finish):
                try:
                    result = context._capture_entry_budget()
                except Exception as exc:
                    failure = exc
        finally:
            caught.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertTrue(observed.get('exact_ack'))
        self.assertEqual(len(samples), 1, 'must consume the original receipt without resampling')
        (root / 'report.json').write_text(json.dumps({'mode': mode,
            'outcome': 'returned' if failure is None else type(failure).__name__,
            'exact_ack': observed['exact_ack'], 'sample_count': len(samples),
            'thread_stopped': not thread.is_alive(), 'errors': errors}, indent=2))
        print('entry_ack_race_evidence=' + str(root), flush=True)
        if mode == 'exact':
            self.assertIsNone(failure)
            self.assertEqual(result.constraints, envelope.constraints)
            self.assertEqual(result.started_at, envelope.started_at)
            self.assertEqual(result.checkpoint, owner._published.checkpoint)
        elif mode in ('cancelled', 'revoked_lease'):
            self.assertIsInstance(failure, StaleFenceError)
        else:
            self.assertIs(failure, observed['original_error'])

    def test_retained_retry_exact_ack_consumes_original_fact(self):
        self.run_race(retained_retry=True)

    def test_retained_retry_keeps_refusal_guards(self):
        for mode in ('token', 'owner', 'envelope', 'pending', 'entry', 'cause', 'context', 'retained_identity', 'cancelled', 'expired', 'revoked_lease', 'work_expired'):
            with self.subTest(mode=mode):
                self.run_race(mode, retained_retry=True)

    def test_exact_concurrent_ack_consumes_one_original_sample(self):
        self.run_race()

    def test_mismatched_or_uncertain_fact_does_not_authorize_entry(self):
        for mode in ('token', 'owner', 'envelope', 'pending', 'entry', 'cause', 'context'):
            with self.subTest(mode=mode):
                self.run_race(mode)

    def test_cancellation_after_ack_still_refuses_entry(self):
        self.run_race('cancelled')

    def test_original_startup_expiry_after_ack_still_refuses_entry(self):
        self.run_race('expired')
