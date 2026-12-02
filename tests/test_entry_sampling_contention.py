"""Entry waits for another exact sampler without stealing or resetting it."""
import os
from pathlib import Path
import json
from contextlib import contextmanager, nullcontext
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import _BudgetSamplingAdmissionTimeout, _ControlAdmissionTimeout
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from tests._acceptance_evidence import retained_directory


_RETAINED = []


class EntrySamplingContentionTests(unittest.TestCase):
    def test_entry_retries_sampling_refusal_wrapped_by_pre_yield_admission(self):
        for cause_type in (_ControlAdmissionTimeout, _BudgetSamplingAdmissionTimeout):
            with self.subTest(cause=cause_type.__name__):
                self.exercise_wrapped_sampling_refusal(cause_type)

    def test_entry_does_not_retry_wrapped_cleanup_or_owned_sampling_refusal(self):
        for variant in ('nested_cleanup', 'owned_token', 'generic_timeout'):
            with self.subTest(variant=variant):
                self.exercise_wrapped_sampling_refusal(_ControlAdmissionTimeout, variant=variant)

    def exercise_wrapped_sampling_refusal(self, cause_type, *, variant=None):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                                        'work', 1, RetryPolicy(), 10, {})
            kernel.submit(command)
            lease = kernel.claim_and_start('owner', execution_id='entry')
            envelope = kernel._prepare_handler_entry(lease)
            context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                budget_envelope=envelope, service_spec={'guard_budget': True,
                    '_entry_startup_deadline': time.monotonic() + (5 if os.name == 'nt' else 2)})
            original = kernel._sample_budget
            calls = []
            def sample(*args, **kwargs):
                calls.append(True)
                if len(calls) == 1:
                    try:
                        cause = (TimeoutError('cleanup failed') if variant == 'generic_timeout'
                                 else cause_type('Kernel control lock admission timed out'))
                        if variant == 'nested_cleanup':
                            cause.__cause__ = RuntimeError('cleanup failed')
                        raise cause
                    except TimeoutError as cause:
                        refusal = BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
                        if variant == 'owned_token':
                            refusal.budget_sample_token = 'unresolved-token'
                        raise refusal from cause
                return original(*args, **kwargs)
            try:
                with patch.object(kernel, '_sample_budget', side_effect=sample):
                    if variant is None:
                        observed = context._capture_entry_budget()
                    else:
                        with self.assertRaises(BudgetClockUnknownError):
                            context._capture_entry_budget()
                self.assertEqual(len(calls), 2 if variant is None else 1)
                if variant is None:
                    self.assertEqual(observed.constraints, envelope.constraints)
                    self.assertIsNone(context._budget_capture._pending)
                self.assertFalse(context._entered)
            finally:
                if variant == 'owned_token':
                    context._budget_capture._pending = None
                context.close()
                kernel.close()

    def test_control_admission_expiry_never_yields_or_retains_lock(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            try:
                with kernel._caller_control_deadline(time.monotonic() - 1):
                    with self.assertRaises(_ControlAdmissionTimeout):
                        with kernel._control_lock(.1):
                            self.fail('expired control scope yielded')
                self.assertFalse(kernel._lock._is_owned())
                with kernel._control_lock(.1):
                    self.assertTrue(kernel._lock._is_owned())
            finally:
                kernel.close()

    def test_lock_exit_timeout_keeps_sampling_refusal_nonretryable(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                                        'work', 1, RetryPolicy(), 10, {})
            kernel.submit(command)
            lease = kernel.claim_and_start('owner', execution_id='entry')
            envelope = kernel._prepare_handler_entry(lease)
            context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                budget_envelope=envelope, service_spec={'guard_budget': True, 'entry_protocol': True,
                    '_entry_startup_deadline': time.monotonic() + (5 if os.name == 'nt' else 2)})
            original_lock = kernel._control_lock
            cleanup_error = TimeoutError('injected lock exit failure')
            entries = []
            @contextmanager
            def lock(*args, **kwargs):
                with original_lock(*args, **kwargs):
                    entries.append(True)
                    try:
                        yield
                    finally:
                        if len(entries) == 2:
                            raise cleanup_error
            refusal = BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
            try:
                with patch.object(kernel, '_control_lock', lock), \
                        patch.object(kernel, '_assert_budget_clock', side_effect=refusal):
                    with self.assertRaises(BudgetClockUnknownError) as caught:
                        context._capture_entry_budget()
                self.assertIs(caught.exception, refusal)
                self.assertIs(caught.exception.__cause__, cleanup_error)
                self.assertEqual(len(entries), 2)
                self.assertFalse(context._entered)
                self.assertIsNone(context._budget_capture._pending)
            finally:
                context.close()
                kernel.close()

    def test_full_runtime_waits_for_live_sampler_before_entry(self):
        self.exercise_runtime_sampling_collision(expire=False)

    def test_full_runtime_preserves_sampling_refusal_at_original_startup_cutoff(self):
        self.exercise_runtime_sampling_collision(expire=True)

    def exercise_runtime_sampling_collision(self, *, expire):
        from tests.test_runtime_delivery_v8_integration import RuntimeDeliveryV8IntegrationTests
        calls, errors, collisions, entry_failures = [], [], [], []
        def handler(payload, context):
            calls.append(True)
            return 'done'
        handler.__execution_kernel_revision__ = 'entry-live-sampler-v1'
        with nullcontext(retained_directory('sdk-runtime-entry-sampler-')) as directory:
            runtime, activation = RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            original = HandlerContext._capture_entry_budget
            sample = runtime.kernel._sample_budget
            collided, release = threading.Event(), threading.Event()
            wait_for_thread_start = runtime._wait_for_thread_start
            early_wait_returns = []
            publishers = []

            def wait_with_early_return(started, deadline):
                original_wait = started.wait

                def wait(timeout):
                    if not early_wait_returns:
                        self.assertTrue(collided.wait(10 if os.name == 'nt' else 3), 'no real sampling collision')
                        self.assertFalse(started.is_set())
                        observed = time.monotonic()
                        self.assertLess(observed, deadline)
                        early_wait_returns.append({'observed': observed, 'deadline': deadline})
                        return False
                    return original_wait(timeout)

                with patch.object(started, 'wait', side_effect=wait):
                    return wait_for_thread_start(started, deadline)

            def observed_sample(*args, **kwargs):
                try:
                    return sample(*args, **kwargs)
                except BudgetClockUnknownError as exc:
                    collisions.append(str(exc))
                    collided.set()
                    raise
            def gated(context):
                owner = _KernelBudgetCapture(runtime.kernel, context.command.execution_id)
                token = runtime.kernel._begin_budget_sample(context.command.execution_id, timeout_seconds=2, _owner=owner)
                fact = context.budget_envelope.recheckpoint(sample=sample_clock())
                def publish():
                    try:
                        if not collided.wait(10 if os.name == 'nt' else 3):
                            raise AssertionError('no real sampling collision')
                        wait = max(0., context._service_spec['_entry_startup_deadline'] - time.monotonic()) + 2
                        if expire and not release.wait(wait):
                            raise AssertionError('entry did not leave its original window')
                        owner._captured(token, fact)
                        owner.finish_pending(fact, timeout_seconds=2)
                    except BaseException as exc:
                        errors.append(type(exc).__name__)
                thread = threading.Thread(target=publish)
                publishers.append(thread)
                thread.start()
                try:
                    return original(context)
                except Exception as exc:
                    from dispatcher_sdk.agents.application import _failure_locations
                    entry_failures.append({'type': type(exc).__name__,
                        'failure_locations': _failure_locations(exc),
                        'sampling_refusal': str(exc) == 'budget_clock_sample_unresolved:sampling',
                        'cause_type': None if exc.__cause__ is None else type(exc.__cause__).__name__,
                        'own_sample_pending': context._budget_capture._pending is not None,
                        'owned_error_token': getattr(exc, 'budget_sample_token', None) is not None,
                        'observed_monotonic': time.monotonic(),
                        'startup_deadline': context._service_spec['_entry_startup_deadline']})
                    raise
                finally:
                    release.set()
                    thread.join(10 if os.name == 'nt' else 3)
            try:
                startup_wait = (patch.object(runtime, '_wait_for_thread_start', side_effect=wait_with_early_return)
                                if expire else nullcontext())
                with startup_wait, patch.object(HandlerContext, '_capture_entry_budget', gated), \
                        patch.object(runtime.kernel, '_sample_budget', side_effect=observed_sample):
                    result = runtime.run_once(execution_id='job')
                evidence = Path(directory) / 'sampling-evidence.json'
                evidence.write_text(json.dumps({'scope': 'local Runtime sampling contention; no model or G05 acceptance',
                    'expire': expire, 'collisions': collisions, 'entry_failures': entry_failures,
                    'early_wait_returns': early_wait_returns,
                    'business_calls': len(calls), 'execution_state': result.state,
                    'publisher_errors': errors}, indent=2), encoding='utf-8')
                print('runtime_entry_sampling_evidence=' + str(evidence), flush=True)
                self.assertTrue(collisions)
                self.assertEqual(set(collisions), {'budget_clock_sample_unresolved:sampling'})
                self.assertFalse(errors)
                self.assertTrue(all(not thread.is_alive() for thread in publishers))
                if expire:
                    self.assertEqual(1, len(early_wait_returns))
                    self.assertEqual([], calls)
                    self.assertNotEqual('succeeded', result.state)
                    self.assertEqual(1, len(entry_failures))
                    self.assertTrue(entry_failures[0]['sampling_refusal'])
                    self.assertGreaterEqual(entry_failures[0]['observed_monotonic'],
                                            entry_failures[0]['startup_deadline'])
                else:
                    self.assertEqual([True], calls)
                    self.assertEqual('succeeded', result.state)
                    self.assertEqual([], entry_failures)
            finally:
                release.set()
                for thread in publishers:
                    thread.join(10 if os.name == 'nt' else 3)
                if any(thread.is_alive() for thread in publishers):
                    _RETAINED.append((runtime, activation, publishers))
                    raise AssertionError('publisher still active; runtime resources retained')
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == 'nt' else 2))

    def test_unresolved_or_owned_or_legacy_sample_never_admits_entry(self):
        for mode in ('foreign_expired', 'own_uncaptured', 'legacy'):
            with self.subTest(mode=mode), TemporaryDirectory() as directory:
                kernel = SQLiteKernel(Path(directory) / 'kernel')
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                                            'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                envelope = kernel._prepare_handler_entry(lease)
                owner = _KernelBudgetCapture(kernel, 'entry')
                token = kernel._begin_budget_sample('entry', timeout_seconds=2, _owner=owner)
                fact = envelope.recheckpoint(sample=sample_clock())
                deadline = time.monotonic() + ((.35 if os.name == 'nt' else .18)
                                               if mode == 'foreign_expired'
                                               else (5 if os.name == 'nt' else 2))
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                    budget_envelope=envelope, service_spec={'guard_budget': True, 'entry_protocol': True,
                        '_entry_startup_deadline': deadline})
                if mode == 'own_uncaptured':
                    context._budget_capture = owner
                options = ({'side_effect': BudgetClockUnknownError(
                    'budget_clock_sample_unresolved:legacy_unprotected')}
                    if mode == 'legacy' else {'wraps': kernel._sample_budget})
                try:
                    with patch.object(kernel, '_sample_budget', **options) as sample:
                        with self.assertRaises(BudgetClockUnknownError):
                            context._capture_entry_budget()
                    self.assertFalse(context._entered)
                    self.assertEqual(owner._pending, (token, None))
                    self.assertEqual(context._service_spec['_entry_startup_deadline'], deadline)
                    if mode == 'foreign_expired':
                        self.assertGreaterEqual(time.monotonic(), deadline)
                    elif mode == 'legacy':
                        self.assertEqual(sample.call_count, 1)
                    else:
                        sample.assert_not_called()
                finally:
                    owner._captured(token, fact)
                    owner.finish_pending(fact, timeout_seconds=2)
                    context.close()
                    kernel.close()

    def test_prearm_collision_waits_for_original_sampler(self):
        with nullcontext(retained_directory('sdk-entry-sampling-contention-')) as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                                        'work', 1, RetryPolicy(), 10, {})
            kernel.submit(command)
            lease = kernel.claim_and_start('owner', execution_id='entry')
            envelope = kernel._prepare_handler_entry(lease)
            context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                budget_envelope=envelope, service_spec={'guard_budget': True, 'entry_protocol': True,
                    '_entry_startup_deadline': time.monotonic() + (5 if os.name == 'nt' else 2)})
            owner = _KernelBudgetCapture(kernel, 'entry')
            token = kernel._begin_budget_sample('entry', timeout_seconds=2, _owner=owner)
            fact = envelope.recheckpoint(sample=sample_clock())
            collided, released = threading.Event(), threading.Event()
            errors = []
            original = kernel._sample_budget

            def sample(*args, **kwargs):
                try:
                    return original(*args, **kwargs)
                except BudgetClockUnknownError:
                    collided.set()
                    raise

            def publish():
                try:
                    if not collided.wait(5 if os.name == 'nt' else 1):
                        raise AssertionError('actual sampling collision not reached')
                    self.assertEqual(owner._pending, (token, None))
                    owner._captured(token, fact)
                    owner.finish_pending(fact, timeout_seconds=2)
                    released.set()
                except BaseException as error:
                    errors.append(error)

            worker = threading.Thread(target=publish)
            worker.start()
            try:
                with patch.object(kernel, '_sample_budget', side_effect=sample):
                    observed = context._capture_entry_budget()
                self.assertTrue(collided.is_set())
                self.assertTrue(released.wait(5 if os.name == 'nt' else 1))
                self.assertIsNone(owner._pending)
                self.assertFalse(context._entered)
                self.assertEqual(observed.constraints, envelope.constraints)
            finally:
                worker.join(5 if os.name == 'nt' else 2)
                if worker.is_alive():
                    _RETAINED.append((kernel, context, owner, worker))
                    raise AssertionError('publisher did not exit; original resources retained')
                if owner._pending is not None:
                    owner._captured(token, fact)
                    owner.finish_pending(fact, timeout_seconds=2)
                context.close()
                kernel.close()
            self.assertFalse(worker.is_alive())
            self.assertEqual(errors, [])


if __name__ == '__main__':
    unittest.main()
