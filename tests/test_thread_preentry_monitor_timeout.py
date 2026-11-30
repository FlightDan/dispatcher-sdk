"""Thread pre-entry expiry requires an atomic original-cutoff decision."""
from dataclasses import replace
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, ClockCheckpoint
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, ExecutionError, ExecutionResultV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StaleFenceError, StorageIsolationError


class ThreadPreentryMonitorTimeoutTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-thread-preentry-')
        self.addCleanup(directory.cleanup)
        self.kernel = SQLiteKernel(Path(directory.name) / 'kernel')
        self.addCleanup(self.kernel.close)
        duration = 5 if self._testMethodName == 'test_unexpired_original_cutoff_rejected' else .15
        command = ExecutionCommandV2('job', 'job', 'registry', 'corr', None, 'work', 1,
            RetryPolicy(max_attempts=2, retry_timeouts=True), duration, {})
        self.kernel.submit(command)
        self.lease = self.kernel.claim_and_start('owner', execution_id='job', lease_seconds=20)
        pending = self.kernel._prepare_handler_entry(self.lease)
        owner = _KernelBudgetCapture(self.kernel, 'job')
        self.budget = owner.guarded_entry(pending, timeout_seconds=1, entry_lease=self.lease,
            make_entry=lambda envelope: envelope.enter_handler(duration, origin_id='execution:job'))
        self.result = ExecutionResultV2('timeout-result', 'job', 'timed_out', self.lease.attempt,
            self.lease.fence, [], self.lease.expires_at, self.lease.expires_at, 'corr', None, None,
            ExecutionError('execution_deadline_exhausted', 'expired', True, {}))

    def expire(self):
        cutoff = self.budget.constraints[0].work_deadline_at
        wait_until = time.monotonic() + 2
        while True:
            view = self.budget.view()
            self.assertEqual('trusted', view.clock_status, view)
            self.assertIsNotNone(view.observed_at)
            if view.observed_at >= cutoff:
                return
            self.assertLess(time.monotonic(), wait_until, (cutoff, view))
            time.sleep(min(.02, cutoff - view.observed_at))

    def decide(self, *, authority=lambda: None, lease=None, budget=None):
        return self.kernel._complete_monitor_timeout(lease or self.lease, self.result,
            budget_envelope=budget or self.budget, authority_check=authority,
            strict_deadline=time.monotonic() + .1, _thread_preentry=True)

    def assert_running(self):
        current = self.kernel.get('job')
        self.assertEqual('running', current.state)
        self.assertIsNone(current.result)

    def test_original_expired_pending_entry_completes_without_retry_or_fake_cleanup(self):
        self.expire()
        current = self.decide()
        self.assertEqual('timed_out', current.state)
        self.assertEqual('timeout-result', current.result.result_id)
        self.assertFalse(current.result.error.retryable)
        self.assertEqual([], current.result.effect_ids)
        self.assertEqual((self.lease.attempt, self.lease.fence), (current.attempt, current.fence))
        self.assertLess(current.result.completed_at, self.lease.expires_at)
        self.assertGreaterEqual(current.result.completed_at, self.budget.constraints[0].work_deadline_at)
        self.assertEqual(current.result.to_dict(), self.kernel.get('job').result.to_dict())
        self.assertIsNone(self.kernel.claim_and_start('other', execution_id='job'))
        # Read-only inspection proves thread completion invented no native receipt.
        with self.kernel._control_lock(.1):
            self.assertIsNone(self.kernel._connection.execute(
                'SELECT 1 FROM kernel_supervisor_obligations WHERE execution_id=?', ('job',)).fetchone())

    def test_unexpired_original_cutoff_rejected(self):
        with self.assertRaisesRegex(StorageIsolationError, 'cutoff or lease'):
            self.decide()
        self.assert_running()

    def test_confirmed_entry_cannot_be_reclassified(self):
        self.kernel.confirm_handler_entry(self.lease, self.budget)
        self.expire()
        with self.assertRaisesRegex(StorageIsolationError, 'pending admission'):
            self.decide()
        self.assert_running()

    def test_stale_fence_rejected(self):
        self.expire()
        with self.assertRaises(StaleFenceError):
            self.decide(lease=replace(self.lease, fence=self.lease.fence + 1))
        self.assert_running()

    def test_cancel_wins(self):
        self.kernel.cancel('job', self.lease, reason='cancel')
        self.expire()
        with self.assertRaises(StaleFenceError):
            self.decide()
        self.assertEqual('cancelled', self.kernel.get('job').state)

    def test_any_effect_blocks_noninvocation_decision(self):
        self.kernel.prepare_effect(self.lease, effect_id='effect', name='external', request={})
        self.expire()
        with self.assertRaisesRegex(StorageIsolationError, 'cannot have effects'):
            self.decide()
        self.assert_running()
        self.assertEqual('prepared', self.kernel.get_effect('effect').state)

    def test_unknown_global_sample_is_preserved(self):
        self.kernel.submit(ExecutionCommandV2('other', 'other', 'registry', 'corr', None,
            'work', 1, RetryPolicy(), 30, {}))
        other = self.kernel.claim_and_start('other-owner', execution_id='other')
        budget = self.kernel._prepare_handler_entry(other)
        owner = _KernelBudgetCapture(self.kernel, 'other')
        token = self.kernel._begin_budget_sample('other', _owner=owner)
        try:
            self.expire()
            with self.assertRaisesRegex(StorageIsolationError, 'global budget sample'):
                self.decide()
            self.assert_running()
            self.assertEqual((token, None), owner._pending)
        finally:
            # Publish the retained fixture floor via the sampler API; no table writes.
            owner._captured(token, budget)
            owner.finish_pending(budget, timeout_seconds=1)

    def test_replaced_budget_is_rejected(self):
        self.expire()
        wrong = self.budget.derive(source='tool', origin_id='new-limit', timeout_seconds=1)
        with self.assertRaisesRegex(StorageIsolationError, 'original budget differs'):
            self.decide(budget=wrong)
        self.assert_running()

    def test_revocation_before_commit_rolls_back(self):
        self.expire()
        calls = []
        def authority():
            calls.append(True)
            if len(calls) == 3:
                self.assertEqual('timed_out', self.kernel.get('job').state)
                raise RuntimeError('entry gate revoked')
        with self.assertRaisesRegex(RuntimeError, 'entry gate revoked'):
            self.decide(authority=authority)
        self.assertEqual(3, len(calls))
        self.assert_running()

    def test_lease_expiry_before_commit_rolls_back(self):
        self.expire()
        wall = [time.time()]
        calls = []
        def authority():
            calls.append(True)
            if len(calls) == 3:
                wall[0] = self.lease.expires_at + 1
        with patch.object(self.kernel, '_now', side_effect=lambda: wall[0]):
            with self.assertRaises(StaleFenceError):
                self.decide(authority=authority)
        self.assert_running()

    def test_clock_continuity_unknown_rejected(self):
        self.expire()
        unknown = ClockCheckpoint(time.time(), time.monotonic(), None, 'unknown', 'test')
        with patch('dispatcher_sdk.execution_kernel._sqlite_completion.sample_clock', return_value=unknown):
            with self.assertRaisesRegex(StorageIsolationError, 'cutoff or lease'):
                self.decide()
        self.assert_running()

    def test_native_obligation_cannot_be_replaced_by_thread_proof(self):
        self.kernel.register_supervisor_obligation(self.lease)
        self.expire()
        with self.assertRaisesRegex(StorageIsolationError, 'native supervisor'):
            self.decide()
        self.assert_running()
