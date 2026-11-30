"""A durable original return remains distinct from later shared clock writes."""
import contextlib
from dataclasses import replace
from pathlib import Path
import tempfile
import sqlite3
import threading
import time
import unittest

from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, ExecutionResultV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture


class SerializedReturnReceiptOrderTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-return-receipt-order-')
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.wall = [time.time()]
        self.kernel = SQLiteKernel(root / 'kernel', now=lambda: self.wall[0])
        self.addCleanup(self.kernel.close)
        self.command = ExecutionCommandV2('job', 'job', 'run', 'corr', None, 'work', 1,
                                          RetryPolicy(), 2, {})
        self.kernel.submit(self.command)
        self.lease = self.kernel.claim_and_start('worker', execution_id='job', lease_seconds=60,
                                                 completion_admission_version=1)
        self.kernel._register_completion_intent(self.lease, intent_id='intent',
            kernel_store_id=self.kernel._completion_clock_store_id, runtime_source_id='source',
            journal_path=str(root / 'journal'), journal_incarnation_id='incarnation', timeout_seconds=.5)
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(2, origin_id='execution:job')
        envelope = self.kernel.confirm_handler_entry(self.lease, envelope)
        self.context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=envelope)
        self.addCleanup(self.context.close)
        active = threading.Event()
        active.set()
        self.owner = self.kernel._register_handler_completion_owner(self.lease, active, threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner, self.owner)

    def returned_result(self):
        deadline = self.context.budget_envelope.deadline_monotonic(sample=self.context._sample())
        capability, observation = self.kernel._capture_owned_return(self.owner, self.lease,
            self.context, {'kind': 'ok', 'value': {'original': True}}, _work_deadline=deadline)
        started = self.kernel.get('job').started_at
        result = ExecutionResultV2('result', 'job', 'succeeded', self.lease.attempt, self.lease.fence,
            [], started, max(started, observation.completed_at), 'corr', None, {'original': True}, None)
        self.wall[0] += 3
        self.kernel.submit(replace(self.command, execution_id='later', idempotency_key='later'))
        return capability, result

    def complete(self, capability, result):
        return self.kernel._complete_owned_handler_result(self.owner, self.lease, result,
            authority_lock=threading.Lock(), captured_return=capability)

    def test_later_sibling_watermark_does_not_move_original_return(self):
        capability, result = self.returned_result()
        self.assertGreater(self.kernel.current_time(), result.completed_at)
        completed = self.complete(capability, result)
        self.assertEqual('succeeded', completed.state)
        self.assertEqual(result.completed_at, completed.result.completed_at)
        self.assertEqual({'original': True}, completed.result.value)

    def test_owned_return_survives_writer_contention_within_original_work_budget(self):
        """Short storage admission must not discard an otherwise timely return."""
        self.capture_with_writer()

    def test_owned_failure_survives_writer_contention(self):
        self.capture_with_writer(failure=ValueError('original failure'))

    def test_stop_interrupts_owned_return_storage_retry(self):
        self.capture_with_writer(stop=True)

    def test_stop_interrupts_owned_failure_storage_retry(self):
        self.capture_with_writer(stop=True, failure=ValueError('original failure'))

    def test_revoked_active_owner_interrupts_storage_retry(self):
        self.capture_with_writer(revoke=True)

    def test_original_deadline_limits_owned_return_storage_retry(self):
        self.capture_with_writer(expire=True)

    def capture_with_writer(self, *, failure=None, stop=False, expire=False, revoke=False):
        deadline = self.context.budget_envelope.deadline_monotonic(
            sample=self.context._sample())
        if expire:
            # A tighter inherited cutoff is never replaced by a new window.
            deadline = min(deadline, time.monotonic() + .2)
        held = threading.Event()
        release = threading.Event()
        errors = []

        def hold_writer():
            try:
                with contextlib.closing(sqlite3.connect(self.kernel.db_path, timeout=.5)) as connection, connection:
                    connection.execute('BEGIN IMMEDIATE')
                    held.set()
                    release.wait(1)
                    connection.rollback()
            except BaseException as error:
                errors.append(error)
                held.set()

        holder = threading.Thread(target=hold_writer)
        holder.start()
        timer = None
        try:
            self.assertTrue(held.wait(1))
            self.assertEqual([], errors)
            # Hold beyond the control-operation window, well within the
            # original two-second execution budget. Never renew that budget.
            registration = self.kernel._handler_completion_owners[self.owner]
            action = registration[3].set if stop else registration[2].clear if revoke else release.set
            timer = threading.Timer(.15 if stop or revoke else .3, action)
            timer.start()
            def capture():
                return self.kernel._capture_owned_return(
                    self.owner, self.lease, self.context,
                    None if failure else {'kind': 'ok', 'value': {'original': True}},
                    failure=failure, _work_deadline=deadline)
            started = time.monotonic()
            if stop or expire or revoke:
                with self.assertRaises(Exception) as caught:
                    capture()
                self.assertLess(time.monotonic() - started, .7)
                if stop or revoke:
                    self.assertIsInstance(caught.exception, StorageIsolationError)
                    self.assertIn('owner unavailable', str(caught.exception))
                self.assertEqual({}, self.kernel._handler_completion_owners[self.owner][4])
                # No capability and no late authoritative completion.
            else:
                captured = capture()
                self.assertIsNotNone(captured[0])
                self.assertEqual(self.lease, captured[1].lease)
                if failure:
                    self.assertEqual('original failure', captured[2]['message'])
        finally:
            release.set()
            if timer is not None:
                timer.cancel()
                timer.join(1)
            holder.join(2)
            self.assertFalse(holder.is_alive())
            self.assertEqual([], errors)

    def test_missing_live_receipt_binding_cannot_bypass_clock_floor(self):
        capability, result = self.returned_result()
        bindings = self.kernel._handler_completion_owners[self.owner][6]
        bindings.pop(capability)
        with self.assertRaisesRegex(StorageIsolationError, 'precedes the committed clock floor'):
            self.complete(capability, result)
        self.assertEqual('running', self.kernel.get('job').state)

    def test_foreign_receipt_token_cannot_authenticate_original_return(self):
        capability, result = self.returned_result()
        bindings = self.kernel._handler_completion_owners[self.owner][6]
        binding = bindings[capability]
        bindings[capability] = (binding[0], 'foreign-token', *binding[2:])
        with self.assertRaisesRegex(StorageIsolationError, 'receipt owner differs'):
            self.complete(capability, result)
        self.assertEqual('running', self.kernel.get('job').state)

    def test_exact_receipt_cannot_override_revoked_handler(self):
        capability, result = self.returned_result()
        self.kernel._handler_completion_owners[self.owner][3].set()
        with self.assertRaisesRegex(StorageIsolationError, 'revoked'):
            self.complete(capability, result)
        self.assertEqual('running', self.kernel.get('job').state)

    def test_exact_receipt_cannot_override_unresolved_sibling_sample(self):
        capability, result = self.returned_result()
        lease = self.kernel.claim_and_start('sibling', execution_id='later', lease_seconds=60)
        envelope = self.kernel.prepare_execution_budget(lease)
        owner = _KernelBudgetCapture(self.kernel, 'later')
        token = self.kernel._begin_budget_sample('later', _owner=owner, _lease=lease)
        try:
            with self.assertRaisesRegex(StorageIsolationError, 'global budget sample is unresolved'):
                self.complete(capability, result)
            self.assertEqual('running', self.kernel.get('job').state)
        finally:
            owner._captured(token, envelope)
            owner.finish_pending(envelope, timeout_seconds=.5)


if __name__ == '__main__':
    unittest.main()
