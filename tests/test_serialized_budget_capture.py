"""A fenced raw sample and its ACK publish in the same SQLite transaction."""
from contextlib import contextmanager, ExitStack
from dataclasses import replace
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StaleFenceError
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.completion_clock import _capture_serialized_completion_observation
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, sample_clock


class SerializedBudgetCaptureTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-serialized-budget-')
        self.addCleanup(directory.cleanup)
        self.wall = [time.time()]
        self.kernel = SQLiteKernel(Path(directory.name) / 'kernel', now=lambda: self.wall[0])
        self.addCleanup(self.kernel.close)
        command = ExecutionCommandV2('job', 'job', 'run', 'corr', None, 'work', 1,
                                     RetryPolicy(), 30, {})
        self.command = command
        self.kernel.submit(command)
        self.lease = self.kernel.claim_and_start('owner', execution_id='job', lease_seconds=60)
        self.envelope = self.kernel.prepare_execution_budget(self.lease, timeout_seconds=2).enter_handler(
            30, origin_id='execution:job')
        self.envelope = self.kernel.confirm_handler_entry(self.lease, self.envelope, timeout_seconds=2)
        self.owner = _KernelBudgetCapture(self.kernel, 'job')
        self.token = self.kernel._begin_budget_sample('job', timeout_seconds=2, _owner=self.owner, _lease=self.lease)
        self.wall[0] += 5

    def capture(self, lease=None):
        with self.owner._lock:
            return self.kernel._finish_budget_sample(self.token, 'job', self.envelope,
                timeout_seconds=2, _owner=self.owner,
                _capture_lease=self.lease if lease is None else lease)

    def test_sample_occurs_under_write_transaction_and_floor_survives_rollback(self):
        observations = []

        def observe():
            observations.append(self.kernel._connection.in_transaction)
            return self.wall[0]

        with patch.object(self.kernel, '_wall_time', side_effect=observe):
            fact = self.capture()
        self.assertEqual([True], observations)
        self.assertGreaterEqual(fact.checkpoint.wall_at, self.wall[0])
        self.assertIsNone(self.owner._pending)
        receipt = self.kernel._connection.execute(
            'SELECT input_json,output_json FROM kernel_budget_sample_receipts WHERE token=?',
            (self.token,)).fetchone()
        self.assertIsNotNone(receipt)
        self.wall[0] -= 10
        with SQLiteKernel(self.kernel.db_path, now=lambda: self.wall[0]) as sibling:
            self.assertGreaterEqual(sibling.current_time(), fact.checkpoint.wall_at)

    def test_interrupted_capture_retains_exact_sample_for_normal_ack_recovery(self):
        original = self.owner._captured

        def interrupt(token, fact):
            original(token, fact)
            raise KeyboardInterrupt('after raw sample, before ACK')

        with patch.object(self.owner, '_captured', side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.capture()
        token, captured = self.owner._pending
        self.assertEqual(self.token, token)
        self.assertIsNotNone(captured)
        self.assertIsNotNone(self.kernel._connection.execute(
            'SELECT token FROM kernel_budget_samples WHERE token=?', (token,)).fetchone())
        self.assertIsNone(self.kernel._connection.execute(
            'SELECT token FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone())
        with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not resample')):
            restored = self.owner.finish_pending(self.envelope, timeout_seconds=2)
        self.assertEqual(captured.checkpoint, restored.checkpoint)

    def test_stale_fence_is_rejected_before_raw_sample(self):
        with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not sample')):
            with self.assertRaises(StaleFenceError):
                self.capture(replace(self.lease, fence=self.lease.fence + 1))
        self.assertEqual((self.token, None), self.owner._pending)
        # The real, still-current owner can complete its admitted observation;
        # do not erase an unresolved marker to make fixture cleanup succeed.
        self.capture()

    def test_new_sample_can_publish_expiry_without_granting_work_time(self):
        self.wall[0] = self.lease.expires_at + 1
        fact = self.capture()
        self.assertEqual(0, fact.view(sample=fact.checkpoint).remaining_work_seconds)
        self.assertGreater(fact.checkpoint.wall_at, self.lease.expires_at)

    def context_after_initial_capture(self):
        self.capture()
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        return context

    def test_context_reuses_original_observation_after_later_watermark(self):
        context = self.context_after_initial_capture()
        observation = _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 2)
        self.wall[0] += 3
        self.kernel.submit(replace(self.command, execution_id='later', idempotency_key='later'))
        with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not resample')):
            replay = _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 2)
        self.assertEqual(observation, replay)
        self.assertLess(replay.completed_at, self.kernel.current_time())

    def test_return_confirms_own_retained_monitor_fact_before_sampling(self):
        context = self.context_after_initial_capture()
        owner = context._budget_capture = _KernelBudgetCapture(self.kernel, 'job')
        token = self.kernel._begin_budget_sample('job', timeout_seconds=2, _owner=owner, _lease=self.lease)
        fact = self.envelope.recheckpoint(sample=sample_clock(wall_time=self.kernel._wall_time()))
        owner._captured(token, fact)
        observed = _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 2)
        self.assertIsNone(owner._pending)
        self.assertEqual(token, owner._published_token)
        self.assertGreaterEqual(observed.completed_at, fact.checkpoint.wall_at)
        self.assertIsNotNone(self.kernel._connection.execute(
            'SELECT token FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone())
        self.assertIsNone(self.kernel._connection.execute(
            'SELECT token FROM kernel_budget_samples LIMIT 1').fetchone())

    def test_return_rejects_inverted_context_lock_order_before_reserving_reader(self):
        context = self.context_after_initial_capture()
        with context._return_capture_lock:
            with self.assertRaisesRegex(StorageIsolationError, 'budget ownership before return ownership'):
                _capture_serialized_completion_observation(context)
        self.assertIsNone(context._return_budget_capture)

    def test_return_rejects_misbound_context_budget_capture(self):
        context = self.context_after_initial_capture()
        context._budget_capture = _KernelBudgetCapture(self.kernel, 'foreign-execution')
        with self.assertRaisesRegex(StorageIsolationError, 'belongs to another execution'):
            _capture_serialized_completion_observation(context)
        self.assertIsNone(context._return_budget_capture)
        context._budget_capture = None

    def test_pending_finish_releases_owner_when_acquire_is_interrupted(self):
        self.capture()
        owner = self.owner
        lock = owner._lock
        class InterruptedAcquire:
            def _is_owned(self):
                return lock._is_owned()
            def acquire(self, *args, **kwargs):
                lock.acquire(*args, **kwargs)
                raise KeyboardInterrupt('after owner acquire')
            def release(self):
                lock.release()
        owner._lock = InterruptedAcquire()
        try:
            with self.assertRaisesRegex(KeyboardInterrupt, 'after owner acquire'):
                owner.finish_pending(self.envelope, timeout_seconds=.1)
            self.assertFalse(lock._is_owned())
        finally:
            owner._lock = lock

    def test_context_recovers_original_fact_after_capture_interrupt_and_later_writer(self):
        context = self.context_after_initial_capture()
        owner = context._return_budget_capture = _KernelBudgetCapture(self.kernel, 'job')
        original = owner._captured

        def interrupt(token, fact):
            original(token, fact)
            raise KeyboardInterrupt('retain original return')

        with patch.object(owner, '_captured', side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt):
                _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 2)
        original_fact, original_sample = owner._serialized_fact, owner._serialized_sample
        self.wall[0] += 3
        self.kernel.submit(replace(self.command, execution_id='later', idempotency_key='later'))
        with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not resample')):
            observation = _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 2)
        self.assertEqual(original_fact, observation.envelope)
        self.assertEqual(original_sample, observation.sample)
        self.assertLess(observation.completed_at, self.kernel.current_time())

    def test_close_before_owner_creation_prevents_sampling_or_marker_creation(self):
        context = self.context_after_initial_capture()
        original = context._reserve_completion_reader_nowait

        def close_after_reservation(owner, budget):
            original(owner, budget)
            report = context.close()
            self.assertEqual('confirmed', report['budget_checkpoint']['state'])

        with patch.object(context, '_reserve_completion_reader_nowait', side_effect=close_after_reservation):
            with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not sample')):
                with self.assertRaisesRegex(BudgetClockUnknownError, 'completion_clock_context_closed'):
                    _capture_serialized_completion_observation(context)
        self.assertIsNone(context._return_budget_capture)
        self.assertFalse(context._completion_readers_pending())
        self.assertEqual([], self.kernel._connection.execute(
            'SELECT token FROM kernel_budget_samples').fetchall())

    def test_prior_unbound_observation_cannot_authorize_new_owned_outcome(self):
        context = self.context_after_initial_capture()
        _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 2)
        active = threading.Event()
        active.set()
        owner = self.kernel._register_handler_completion_owner(self.lease, active, threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner, owner)
        self.wall[0] = self.lease.expires_at + 1
        with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not sample')):
            with self.assertRaisesRegex(StorageIsolationError, 'boundary was already attempted'):
                self.kernel._capture_owned_return(owner, self.lease, context,
                    {'kind': 'ok', 'value': 'different outcome'})
        self.assertEqual({}, self.kernel._handler_completion_owners[owner][4])

    def test_close_retires_only_positively_unsampled_return_guard(self):
        context = self.context_after_initial_capture()
        other = replace(self.command, execution_id='other', idempotency_key='other')
        self.kernel.submit(other)
        lease = self.kernel.claim_and_start('other-owner', execution_id='other', lease_seconds=60)
        envelope = self.kernel.prepare_execution_budget(lease, timeout_seconds=2).enter_handler(30, origin_id='execution:other')
        envelope = self.kernel.confirm_handler_entry(lease, envelope, timeout_seconds=2)
        other_owner = _KernelBudgetCapture(self.kernel, 'other')
        token = self.kernel._begin_budget_sample('other', timeout_seconds=2, _owner=other_owner, _lease=lease)
        try:
            with self.assertRaisesRegex(BudgetClockUnknownError, 'budget_clock_sample_unresolved:sampling'):
                _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 1)
            owner = context._return_budget_capture
            self.assertFalse(owner._serialized_sample_started)
            with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not sample')):
                report = context.close()
            self.assertEqual('confirmed', report['budget_checkpoint']['state'])
            self.assertIsNone(owner._pending)
            self.assertEqual([(token,)], [tuple(row) for row in self.kernel._connection.execute(
                'SELECT token FROM kernel_budget_samples')])
        finally:
            with other_owner._lock:
                self.kernel._finish_budget_sample(token, 'other', envelope,
                    timeout_seconds=2, _owner=other_owner, _capture_lease=lease)

    def test_inner_admission_timeout_retains_observed_foreign_guard(self):
        self.inner_admission_timeout(uncertain=False)

    def test_inner_admission_timeout_preserves_uncertain_marker_evidence(self):
        self.inner_admission_timeout(uncertain=True)

    def test_short_admission_expiry_retries_within_original_work_deadline(self):
        context = self.context_after_initial_capture()
        transaction = self.kernel._transaction
        attempts = []
        @contextmanager
        def expired_first_slice(*args, **kwargs):
            attempts.append(kwargs.get('strict_deadline'))
            if len(attempts) == 1:
                kwargs['strict_deadline'] = time.monotonic() - .001
            with transaction(*args, **kwargs) as handle:
                yield handle
        cutoff = time.monotonic() + 1
        with patch.object(self.kernel, '_transaction', expired_first_slice):
            _capture_serialized_completion_observation(context, _work_deadline=cutoff)
        self.assertGreaterEqual(len(attempts), 2)
        self.assertLess(time.monotonic(), cutoff)
        self.assertIsNotNone(context._return_budget_capture._published)
        self.assertEqual('confirmed', context.close()['budget_checkpoint']['state'])

    def test_short_admission_uncertain_marker_does_not_retry(self):
        from dispatcher_sdk.execution_kernel.errors import _TransactionAdmissionDeadlineExceeded
        context = self.context_after_initial_capture()
        transaction = self.kernel._transaction
        failures = []
        @contextmanager
        def uncertain_admission(*args, **kwargs):
            kwargs['strict_deadline'] = time.monotonic() - .001
            try:
                with transaction(*args, **kwargs) as handle:
                    yield handle
            except _TransactionAdmissionDeadlineExceeded as error:
                error.budget_sample_token = 'unconfirmed-marker'
                failures.append(error)
                raise
        cutoff = time.monotonic() + 1
        with patch.object(self.kernel, '_transaction', uncertain_admission):
            with self.assertRaises(_TransactionAdmissionDeadlineExceeded) as caught:
                _capture_serialized_completion_observation(context, _work_deadline=cutoff)
        self.assertEqual(1, len(failures))
        self.assertIs(caught.exception, failures[0])
        self.assertLess(time.monotonic(), cutoff)
        self.assertIsNone(context._return_budget_capture._published)
        self.assertFalse(context._return_budget_capture._serialized_sample_started)
        context.close()

    def test_transaction_admission_expiry_retains_observed_guard(self):
        self.inner_admission_timeout(uncertain=False, admission=True)

    def test_transaction_admission_expiry_preserves_uncertain_marker(self):
        self.inner_admission_timeout(uncertain=True, admission=True)

    def test_plain_timeout_is_not_reclassified_after_guard(self):
        self.inner_admission_timeout(uncertain=False, admission=True, plain=True)

    def inner_admission_timeout(self, *, uncertain, admission=False, plain=False):
        from dispatcher_sdk.execution_kernel import completion_clock
        from dispatcher_sdk._inspection import InspectionBudgetExceeded

        context = self.context_after_initial_capture()
        other = replace(self.command, execution_id='other', idempotency_key='other')
        self.kernel.submit(other)
        lease = self.kernel.claim_and_start('other-owner', execution_id='other', lease_seconds=60)
        envelope = self.kernel.prepare_execution_budget(lease, timeout_seconds=2).enter_handler(30, origin_id='execution:other')
        envelope = self.kernel.confirm_handler_entry(lease, envelope, timeout_seconds=2)
        other_owner = _KernelBudgetCapture(self.kernel, 'other')
        token = self.kernel._begin_budget_sample('other', timeout_seconds=2, _owner=other_owner, _lease=lease)
        original = completion_clock._read_floor
        attempts = []
        failures = []

        def delay_second_inspection(connection, inspected_lease, budget, **kwargs):
            attempts.append(budget.deadline)
            if len(attempts) == 2:
                # Expire the real inner inspection at its inherited cutoff,
                # after the first attempt observed the still-live guard.
                time.sleep(max(0., budget.deadline - time.monotonic()) + .002)
                while time.monotonic() <= budget.deadline:
                    time.sleep(.002)
            try:
                return original(connection, inspected_lease, budget, **kwargs)
            except InspectionBudgetExceeded as error:
                if uncertain:
                    error.budget_sample_token = 'unconfirmed-marker'
                    error.budget_sample_owner = context._return_budget_capture
                failures.append(error)
                raise

        transaction = self.kernel._transaction
        @contextmanager
        def delay_second_transaction(*args, **kwargs):
            attempts.append(kwargs['strict_deadline'])
            if len(attempts) == 2:
                time.sleep(max(0., kwargs['strict_deadline'] - time.monotonic()) + .002)
                while time.monotonic() <= kwargs['strict_deadline']:
                    time.sleep(.002)
            try:
                if plain and len(attempts) == 2:
                    raise TimeoutError('unrelated timeout')
                with transaction(*args, **kwargs) as handle:
                    yield handle
            except TimeoutError as error:
                if uncertain:
                    error.budget_sample_token = 'unconfirmed-marker'
                    error.budget_sample_owner = context._return_budget_capture
                failures.append(error)
                raise

        try:
            with ExitStack() as stack:
                if admission:
                    stack.enter_context(patch.object(self.kernel, '_transaction', delay_second_transaction))
                else:
                    stack.enter_context(patch.object(completion_clock, '_read_floor', side_effect=delay_second_inspection))
                expected = TimeoutError if plain or (admission and uncertain) else InspectionBudgetExceeded if uncertain else BudgetClockUnknownError
                with self.assertRaises(expected) as caught:
                    _capture_serialized_completion_observation(context)
                if uncertain or plain:
                    self.assertIs(caught.exception, failures[-1])
                if uncertain:
                    self.assertEqual('unconfirmed-marker', caught.exception.budget_sample_token)
                elif not plain:
                    self.assertEqual('budget_clock_sample_unresolved:sampling', str(caught.exception))
            self.assertEqual(2, len(attempts))
            owner = context._return_budget_capture
            self.assertIsNone(owner._pending)
            self.assertFalse(owner._serialized_sample_started)
            self.assertEqual([(token,)], [tuple(row) for row in self.kernel._connection.execute(
                'SELECT token FROM kernel_budget_samples')])
            self.assertEqual('confirmed', context.close()['budget_checkpoint']['state'])
        finally:
            with other_owner._lock:
                # The foreign owner's cleanup has its own storage window.
                self.kernel._finish_budget_sample(token, 'other', envelope,
                    timeout_seconds=2, _owner=other_owner, _capture_lease=lease)


if __name__ == '__main__':
    unittest.main()
