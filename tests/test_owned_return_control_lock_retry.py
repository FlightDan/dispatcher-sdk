"""Owned return control admission retries only failed lock acquisitions."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk._inspection import InspectionBudgetExceeded
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.execution_kernel._sqlite_completion import _RuntimeCompletionOwner


class OwnedReturnControlLockTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-return-lock-')
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.kernel = SQLiteKernel(root / 'kernel')
        self.addCleanup(self.kernel.close)
        command = ExecutionCommandV2('job', 'job', 'run', 'corr', None, 'work', 1, RetryPolicy(), 5, {})
        self.kernel.submit(command)
        self.lease = self.kernel.claim_and_start('worker', execution_id='job', lease_seconds=30, completion_admission_version=1)
        self.kernel._register_completion_intent(self.lease, intent_id='intent', kernel_store_id=self.kernel._completion_clock_store_id, runtime_source_id='source', journal_path=str(root / 'journal'), journal_incarnation_id='incarnation', timeout_seconds=.5)
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(5, origin_id='execution:job')
        envelope = self.kernel.confirm_handler_entry(self.lease, envelope)
        self.context = HandlerContext(command, self.lease, HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=envelope)
        self.addCleanup(self.context.close)
        self.active, self.stopped = threading.Event(), threading.Event()
        self.active.set()
        self.owner = self.kernel._register_handler_completion_owner(self.lease, self.active, self.stopped,
                                                                     owner=_RuntimeCompletionOwner())
        self.addCleanup(self.kernel._release_handler_completion_owner, self.owner)

    def hold_lock(self, duration):
        ready = threading.Event()
        def holder():
            with self.kernel._lock:
                ready.set()
                threading.Event().wait(duration)
        thread = threading.Thread(target=holder)
        thread.start()
        self.addCleanup(thread.join)
        self.assertTrue(ready.wait(1))
        return thread

    def capture(self, deadline):
        return self.kernel._capture_owned_return(self.owner, self.lease, self.context,
            {'kind': 'ok', 'value': 'done'}, _work_deadline=deadline)

    def test_owner_registration_waits_within_original_window(self):
        thread = self.hold_lock(.25)
        owner = _RuntimeCompletionOwner()
        try:
            registered = self.kernel._register_handler_completion_owner(
                self.lease, self.active, self.stopped, owner=owner,
                _retry_until=time.monotonic() + 2)
            self.assertIs(registered, owner)
            self.assertEqual(self.kernel._handler_completion_owners[owner][1], threading.get_ident())
        finally:
            thread.join()
            self.kernel._release_handler_completion_owner(owner)

    def test_owner_registration_original_deadline_does_not_publish(self):
        thread = self.hold_lock(.3)
        owner = _RuntimeCompletionOwner()
        with self.assertRaises(TimeoutError):
            self.kernel._register_handler_completion_owner(
                self.lease, self.active, self.stopped, owner=owner,
                _retry_until=time.monotonic() + .15)
        thread.join()
        self.assertNotIn(owner, self.kernel._handler_completion_owners)

    def test_owner_registration_revocation_does_not_publish(self):
        owner = _RuntimeCompletionOwner()
        revoked = RuntimeError('revoked')
        def check():
            raise revoked
        with self.assertRaises(RuntimeError) as raised:
            self.kernel._register_handler_completion_owner(
                self.lease, self.active, self.stopped, owner=owner,
                _retry_until=time.monotonic() + 2, _retry_check=check)
        self.assertIs(raised.exception, revoked)
        self.assertNotIn(owner, self.kernel._handler_completion_owners)

    def test_owner_registration_preserves_caller_cutoff(self):
        thread = self.hold_lock(.3)
        owner = _RuntimeCompletionOwner()
        with self.kernel._caller_control_deadline(time.monotonic() + .15):
            with self.assertRaises(TimeoutError):
                self.kernel._register_handler_completion_owner(
                    self.lease, self.active, self.stopped, owner=owner,
                    _retry_until=time.monotonic() + 2)
        thread.join()
        self.assertNotIn(owner, self.kernel._handler_completion_owners)

    def test_contention_released_before_deadline(self):
        thread = self.hold_lock(.25)
        from dispatcher_sdk.execution_kernel import completion_clock
        original = completion_clock._capture_serialized_completion_observation
        with patch.object(completion_clock, '_capture_serialized_completion_observation', wraps=original) as sample:
            token, observation = self.capture(time.monotonic() + 2)
        thread.join()
        self.assertIsNotNone(token)
        self.assertIsNotNone(observation.sample)
        self.assertEqual(sample.call_count, 1)
        self.assertEqual(len(self.kernel._handler_completion_owners[self.owner][4]), 1)

    def test_pre_yield_check_expiry_uses_remaining_original_admission(self):
        original = self.kernel._assert_connection_usable
        checks = []
        def delayed_check():
            original()
            checks.append(True)
            if len(checks) == 1:
                time.sleep(.12)
        with patch.object(self.kernel, '_assert_connection_usable', side_effect=delayed_check):
            token, observation = self.capture(time.monotonic() + 2)
        self.assertIsNotNone(token)
        self.assertIsNotNone(observation.sample)
        self.assertEqual(len(self.kernel._handler_completion_owners[self.owner][4]), 1)

    def test_deadline_expiry(self):
        thread = self.hold_lock(.35)
        with self.assertRaises(TimeoutError):
            self.capture(time.monotonic() + .22)
        thread.join()
        self.assertFalse(self.context._owned_return_capture_started)

    def test_stopped_owner(self):
        thread = self.hold_lock(.35)
        timer = threading.Timer(.03, self.stopped.set)
        timer.start()
        self.addCleanup(timer.join)
        started = time.monotonic()
        with self.assertRaises(StorageIsolationError):
            self.capture(time.monotonic() + 2)
        self.assertLess(time.monotonic() - started, .3)
        thread.join()
        self.assertFalse(self.context._owned_return_capture_started)

    def test_inherited_deadline_is_not_extended(self):
        thread = self.hold_lock(.4)
        started = time.monotonic()
        with self.kernel._caller_control_deadline(started + .16):
            with self.assertRaises(TimeoutError):
                self.capture(started + 2)
        self.assertLess(time.monotonic() - started, .3)
        thread.join()

    def test_revoked_owner_stops_waiting(self):
        thread = self.hold_lock(.35)
        timer = threading.Timer(.03, lambda: setattr(self.owner, 'revoked', True))
        timer.start()
        self.addCleanup(timer.join)
        started = time.monotonic()
        with self.assertRaises(StorageIsolationError):
            self.capture(started + 2)
        self.assertLess(time.monotonic() - started, .3)
        thread.join()
        self.assertFalse(self.context._owned_return_capture_started)

    def test_body_timeout_is_not_retried(self):
        original = self.kernel._assert_boundary_return_owner_process
        calls = []
        def fail_on_locked_check(*args):
            calls.append(args)
            if args:
                raise TimeoutError('body timeout')
            return original(*args)
        with patch.object(self.kernel, '_assert_boundary_return_owner_process', side_effect=fail_on_locked_check):
            with self.assertRaisesRegex(TimeoutError, 'body timeout'):
                self.capture(time.monotonic() + 2)
        self.assertEqual(len(calls), 2)

    def test_replaced_owner_registration_cannot_publish(self):
        from dispatcher_sdk.execution_kernel import completion_clock
        original = completion_clock._capture_serialized_completion_observation
        def replace(*args, **kwargs):
            observation = original(*args, **kwargs)
            with self.kernel._control_lock(.1):
                current = self.kernel._handler_completion_owners[self.owner]
                self.kernel._handler_completion_owners[self.owner] = tuple(list(current))
            return observation
        with patch.object(completion_clock, '_capture_serialized_completion_observation', side_effect=replace):
            with self.assertRaises(StorageIsolationError):
                self.capture(time.monotonic() + 2)
        self.assertFalse(self.kernel._handler_completion_owners[self.owner][4])

    def test_post_observation_publication_contention_is_not_replayed(self):
        self.exercise_later_contention('publication')

    def test_initial_acquisition_rechecks_tightened_deadline(self):
        self.exercise_tightened_during_successful_acquire('initial')

    def test_publication_acquisition_rechecks_tightened_deadline(self):
        self.exercise_tightened_during_successful_acquire('publication')

    def exercise_tightened_during_successful_acquire(self, target):
        from dispatcher_sdk.execution_kernel import completion_clock
        original_lock = self.kernel._control_lock
        original_sample = completion_clock._capture_serialized_completion_observation
        tightened = self.context._budget_envelope.derive(
            source='tool', origin_id='late-tightening', timeout_seconds=.08)
        sample_finished = False
        before, after = 0, 0
        second_check, ready = threading.Event(), threading.Event()
        threads = []
        def sample(*args, **kwargs):
            nonlocal sample_finished
            result = original_sample(*args, **kwargs)
            sample_finished = True
            return result
        def hold():
            with self.kernel._lock:
                ready.set()
                if not second_check.wait(2):
                    return
                self.context._budget_envelope = tightened
        def lock(*args, **kwargs):
            nonlocal before, after
            if '_retry_until' in kwargs:
                if sample_finished:
                    after += 1
                else:
                    before += 1
                if ((target == 'initial' and not sample_finished and before == 1)
                        or (target == 'publication' and sample_finished and after == 2)):
                    thread = threading.Thread(target=hold)
                    threads.append(thread)
                    thread.start()
                    self.addCleanup(thread.join)
                    self.assertTrue(ready.wait(1))
                    original_check = kwargs['_retry_check']
                    checks = 0
                    def check():
                        nonlocal checks
                        result = original_check()
                        checks += 1
                        if checks == 2:
                            second_check.set()
                        return result
                    kwargs['_retry_check'] = check
            return original_lock(*args, **kwargs)
        with patch.object(self.kernel, '_control_lock', side_effect=lock), \
                patch.object(completion_clock, '_capture_serialized_completion_observation', side_effect=sample):
            with self.assertRaises((TimeoutError, InspectionBudgetExceeded)):
                self.capture(time.monotonic() + 2)
        self.assertTrue(second_check.is_set())
        self.assertEqual(len(threads), 1)
        self.assertFalse(self.kernel._handler_completion_owners[self.owner][4])
        if target == 'initial':
            self.assertFalse(self.context._owned_return_capture_started)

    def test_post_observation_authority_contention_is_not_replayed(self):
        self.exercise_later_contention('post_observation')

    def test_sampling_authority_contention_is_not_replayed(self):
        self.exercise_later_contention('sampling')

    def test_sampling_authority_respects_tightened_context_deadline(self):
        self.exercise_tightened_deadline('sampling')

    def test_initial_authority_respects_tightened_context_deadline(self):
        self.exercise_tightened_deadline('initial')

    def test_post_observation_respects_tightened_context_deadline(self):
        self.exercise_tightened_deadline('post_observation')

    def test_publication_respects_tightened_context_deadline(self):
        self.exercise_tightened_deadline('publication')

    def exercise_tightened_deadline(self, target):
        from dispatcher_sdk.execution_kernel import completion_clock
        self.context._budget_envelope = self.context._budget_envelope.derive(
            source='tool', origin_id='tightened', timeout_seconds=.3)
        original_lock = self.kernel._control_lock
        original_sample = completion_clock._capture_serialized_completion_observation
        calls_before, calls_after = 0, 0
        sample_finished = False
        holders = []
        def sample(*args, **kwargs):
            nonlocal sample_finished
            result = original_sample(*args, **kwargs)
            sample_finished = True
            return result
        def lock(*args, **kwargs):
            nonlocal calls_before, calls_after
            if '_retry_until' in kwargs:
                if sample_finished:
                    calls_after += 1
                else:
                    calls_before += 1
                if ((target == 'initial' and not sample_finished and calls_before == 1)
                        or (target == 'sampling' and not sample_finished and calls_before == 2)
                        or (target == 'post_observation' and sample_finished and calls_after == 1)
                        or (target == 'publication' and sample_finished and calls_after == 2)):
                    holders.append(self.hold_lock(.8))
            return original_lock(*args, **kwargs)
        started = time.monotonic()
        with patch.object(self.kernel, '_control_lock', side_effect=lock), \
                patch.object(completion_clock, '_capture_serialized_completion_observation', side_effect=sample):
            with self.assertRaises((TimeoutError, InspectionBudgetExceeded)):
                self.capture(started + 2)
        elapsed = time.monotonic() - started
        self.assertEqual(len(holders), 1)
        self.assertLess(elapsed, .55)
        self.assertFalse(self.kernel._handler_completion_owners[self.owner][4])

    def exercise_later_contention(self, target):
        from dispatcher_sdk.execution_kernel import completion_clock
        original_capture = completion_clock._capture_serialized_completion_observation
        original_lock = self.kernel._control_lock
        holders = []
        sample_finished = False
        calls_after_sample = 0
        calls_before_sample = 0
        def capture(*args, **kwargs):
            nonlocal sample_finished
            result = original_capture(*args, **kwargs)
            sample_finished = True
            return result
        def lock(*args, **kwargs):
            nonlocal calls_after_sample, calls_before_sample
            if '_retry_until' in kwargs:
                if sample_finished:
                    calls_after_sample += 1
                    if ((target == 'post_observation' and calls_after_sample == 1)
                            or (target == 'publication' and calls_after_sample == 2)):
                        holders.append(self.hold_lock(.25))
                else:
                    calls_before_sample += 1
                    if target == 'sampling' and calls_before_sample == 2:
                        holders.append(self.hold_lock(.25))
            return original_lock(*args, **kwargs)
        with patch.object(completion_clock, '_capture_serialized_completion_observation', side_effect=capture) as sample, \
                patch.object(self.kernel, '_control_lock', side_effect=lock):
            token, observation = self.capture(time.monotonic() + 2)
        self.assertEqual(len(holders), 1)
        self.assertEqual(sample.call_count, 1)
        registered = self.kernel._handler_completion_owners[self.owner]
        self.assertEqual(list(registered[4]), [token])
        self.assertEqual(list(registered[6]), [token])
        self.assertIsNotNone(observation.sample)
