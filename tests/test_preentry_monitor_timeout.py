"""Live preentry timeout is fenced by durable entry and cleanup authority."""
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, ClockCheckpoint
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.contracts import (ExecutionCommandV2, ExecutionError,
                                                       ExecutionResultV2, RetryPolicy)
from dispatcher_sdk.execution_kernel.errors import StaleFenceError, StorageIsolationError


class PreentryMonitorTimeoutTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.kernel = SQLiteKernel(Path(directory.name) / 'kernel')
        self.addCleanup(self.kernel.close)
        self.duration = 5 if self._testMethodName == 'test_unexpired_cutoff_rejected' else .25
        retry = (RetryPolicy(max_attempts=2, initial_backoff_seconds=0,
                             max_backoff_seconds=0, retry_timeouts=True)
                 if self._testMethodName == 'test_elapsed_cutoff_atomically_completes_and_resolves_exact_obligation'
                 else RetryPolicy())
        self.kernel.submit(ExecutionCommandV2('job', 'job', 'registry', 'corr', None,
                                             'work', 1, retry, self.duration, {}))
        self.lease = self.kernel.claim_and_start('owner', execution_id='job', lease_seconds=20)
        pending = self.kernel._prepare_handler_entry(self.lease)
        self.kernel.register_supervisor_obligation(self.lease)
        capture = _KernelBudgetCapture(self.kernel, 'job')
        self.budget = capture.guarded_entry(pending, timeout_seconds=1, entry_lease=self.lease,
            make_entry=lambda envelope: envelope.enter_handler(self.duration, origin_id='execution:job'))
        self.result = ExecutionResultV2('timeout-result', 'job', 'timed_out', self.lease.attempt,
            self.lease.fence, [], self.lease.expires_at, self.lease.expires_at, 'corr', None, None,
            ExecutionError('execution_deadline_exhausted', 'expired',
                           self._testMethodName == 'test_elapsed_cutoff_atomically_completes_and_resolves_exact_obligation', {}))

    def expire(self):
        delay = self.budget.deadline_monotonic() - time.monotonic()
        if delay > 0:
            time.sleep(delay + .03)

    def decide(self, *, lease=None, authority=lambda: None):
        return self.kernel._complete_preentry_timeout(
            self.lease if lease is None else lease, self.result, authority_check=authority,
            strict_deadline=time.monotonic() + .1)

    def obligation(self):
        with self.kernel._control_lock(1):
            row = self.kernel._connection.execute(
                'SELECT resolution_json FROM kernel_supervisor_obligations '
                'WHERE execution_id=? AND attempt=? AND fence=?',
                ('job', self.lease.attempt, self.lease.fence)).fetchone()
            return None if row[0] is None else json.loads(row[0])

    def assert_running(self):
        current = self.kernel.get('job')
        self.assertEqual('running', current.state)
        self.assertIsNone(current.result)
        self.assertIsNone(self.obligation())

    def test_elapsed_cutoff_atomically_completes_and_resolves_exact_obligation(self):
        self.expire()
        result = self.decide()
        self.assertEqual('timed_out', result.state)
        self.assertEqual('timeout-result', result.result.result_id)
        self.assertFalse(result.result.error.retryable)
        self.assertEqual((self.lease.attempt, self.lease.fence),
                         (result.result.attempt, result.result.fence))
        self.assertEqual([], result.result.effect_ids)
        self.assertGreaterEqual(result.result.completed_at,
            next(c.deadline_at for c in self.budget.constraints if c.origin_id == 'execution:job'))
        self.assertLess(result.result.completed_at, self.lease.expires_at)
        self.assertEqual(result.result.to_dict(), self.kernel.get('job').result.to_dict())
        self.assertEqual({'source': 'sdk_confirmed_supervisor_cleanup',
                          'result_id': 'timeout-result', 'status': 'timed_out'}, self.obligation())
        self.assertEqual('pending', self.kernel.get_execution_limits('job')['entry_state'])
        self.assertIsNone(self.kernel.claim_and_start('other', execution_id='job'))

    def test_unexpired_cutoff_rejected(self):
        with self.assertRaisesRegex(StorageIsolationError, 'cutoff or lease'):
            self.decide()
        self.assert_running()

    def test_confirmed_entry_rejected(self):
        self.kernel.confirm_handler_entry(self.lease, self.budget)
        self.expire()
        with self.assertRaisesRegex(StorageIsolationError, 'pending admission'):
            self.decide()
        self.assert_running()

    def test_unresolved_budget_sample_rejected(self):
        self.expire()
        owner = _KernelBudgetCapture(self.kernel, 'job')
        token = self.kernel._begin_budget_sample('job', _owner=owner)
        try:
            with self.assertRaises(BudgetClockUnknownError):
                self.decide()
            self.assert_running()
            self.assertIs(owner, self.kernel._budget_sample_owners[token])
        finally:
            owner._captured(token, self.budget)
            owner.finish_pending(self.budget, timeout_seconds=1)

    def test_unrelated_unresolved_budget_sample_rejected(self):
        self.kernel.submit(ExecutionCommandV2('other', 'other', 'registry', 'corr', None,
                                             'work', 1, RetryPolicy(), 30, {}))
        other = self.kernel.claim_and_start('other-owner', execution_id='other')
        other_budget = self.kernel._prepare_handler_entry(other)
        owner = _KernelBudgetCapture(self.kernel, 'other')
        token = self.kernel._begin_budget_sample('other', _owner=owner)
        try:
            self.expire()
            with self.assertRaisesRegex(StorageIsolationError, 'global budget sample is unresolved'):
                self.decide()
            self.assert_running()
            self.assertIs(owner, self.kernel._budget_sample_owners[token])
        finally:
            owner._captured(token, other_budget)
            owner.finish_pending(other_budget, timeout_seconds=1)

    def test_revocation_at_precommit_rolls_back_result_and_cleanup(self):
        self.expire()
        calls = []
        def authority():
            calls.append(True)
            if len(calls) == 3:
                self.assertEqual('timed_out', self.kernel.get('job').state)
                self.assertIsNotNone(self.obligation())
                raise RuntimeError('revoked before commit')
        with self.assertRaisesRegex(RuntimeError, 'revoked before commit'):
            self.decide(authority=authority)
        self.assertEqual(3, len(calls))
        self.assert_running()

    def test_control_deadline_interrupts_sql_at_precommit_and_rolls_back(self):
        self.expire()
        calls = []
        def authority():
            calls.append(True)
            if len(calls) == 3:
                self.assertEqual('timed_out', self.kernel.get('job').state)
                self.assertIsNotNone(self.obligation())
                self.kernel._connection.execute(
                    'WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n '
                    'WHERE x<2000000) SELECT sum(x) FROM n').fetchone()
        with self.assertRaisesRegex(sqlite3.OperationalError, 'interrupted'):
            self.decide(authority=authority)
        self.assertEqual(3, len(calls))
        self.assert_running()

    def test_unknown_clock_continuity_rejects_decision(self):
        self.expire()
        unknown = ClockCheckpoint(time.time(), time.monotonic(), None, 'unknown', 'test')
        with patch('dispatcher_sdk.execution_kernel._sqlite_completion.sample_clock', return_value=unknown):
            with self.assertRaisesRegex(StorageIsolationError, 'cutoff or lease'):
                self.decide()
        self.assert_running()

    def test_lease_expiry_at_precommit_rolls_back_result_and_cleanup(self):
        self.expire()
        calls = []
        wall = [time.time()]
        def authority():
            calls.append(True)
            if len(calls) == 3:
                self.assertEqual('timed_out', self.kernel.get('job').state)
                self.assertIsNotNone(self.obligation())
                wall[0] = self.lease.expires_at + 1
        with patch.object(self.kernel, '_now', side_effect=lambda: wall[0]):
            with self.assertRaises(StaleFenceError):
                self.decide(authority=authority)
        self.assertEqual(3, len(calls))
        self.assert_running()

    def test_stale_lease_rejected(self):
        with self.assertRaises(StaleFenceError):
            self.decide(lease=replace(self.lease, fence=self.lease.fence + 1))
        self.assert_running()

    def test_cancelled_lease_rejected(self):
        self.kernel.cancel('job', self.lease, reason='cancel')
        with self.assertRaises(StaleFenceError):
            self.decide()
        self.assertEqual('cancelled', self.kernel.get('job').state)
        self.assertIsNone(self.obligation())

    def test_existing_effect_blocks_preentry_decision(self):
        self.kernel.prepare_effect(self.lease, effect_id='effect', name='external', request={})
        self.expire()
        with self.assertRaisesRegex(StorageIsolationError, 'cannot have effects'):
            self.decide()
        self.assert_running()
        self.assertEqual('prepared', self.kernel.get_effect('effect').state)


if __name__ == '__main__':
    unittest.main()
