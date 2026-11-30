"""Negative authority checks for live monitor effect recovery."""
from dataclasses import replace
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.budget import ClockCheckpoint
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StaleFenceError, StorageIsolationError


class MonitorEffectRecoveryGuardsTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.kernel = SQLiteKernel(Path(directory.name) / 'kernel.sqlite')
        self.addCleanup(self.kernel.close)
        self.duration = 5 if self._testMethodName in (
            'test_unexpired_original_budget_does_not_park',
            'test_caller_only_tightened_cutoff_cannot_prove_expiry',
            'test_merged_clock_floor_after_lease_expiry_is_rejected',
        ) else .25
        self.kernel.submit(ExecutionCommandV2('job', 'job', 'registry', 'corr', None,
                                             'work', 1, RetryPolicy(), self.duration, {}))
        self.lease = self.kernel.claim_and_start('owner', execution_id='job')
        budget = self.kernel.prepare_execution_budget(self.lease).enter_handler(
            self.duration, origin_id='execution:job')
        self.budget = self.kernel.confirm_handler_entry(self.lease, budget)

    def prepare_effect(self):
        self.kernel.prepare_effect(self.lease, effect_id='effect', name='external', request={})

    def expire_budget(self):
        deadline = self.budget.deadline_monotonic()
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(remaining + .03)

    def decide(self, *, lease=None, budget=None, authority=lambda: None, control_seconds=.1):
        return self.kernel._park_expired_monitor_effects(
            self.lease if lease is None else lease, budget_envelope=self.budget if budget is None else budget,
            authority_check=authority, strict_deadline=time.monotonic() + control_seconds)

    def assert_unmodified(self, *, effect=True):
        current = self.kernel.get('job')
        self.assertEqual('running', current.state)
        self.assertIsNone(current.result)
        if effect:
            self.assertEqual('prepared', self.kernel.get_effect('effect').state)

    def test_unexpired_original_budget_does_not_park(self):
        self.prepare_effect()
        with self.assertRaisesRegex(StorageIsolationError, 'deadline or lease'):
            self.decide()
        self.assert_unmodified()

    def test_revocation_at_precommit_rolls_back_park(self):
        self.prepare_effect()
        self.expire_budget()
        checks = []
        def authority():
            checks.append(True)
            if len(checks) == 3:
                self.assertEqual('recovery_required', self.kernel.get('job').state)
                raise RuntimeError('authority revoked')
        with self.assertRaisesRegex(RuntimeError, 'authority revoked'):
            self.decide(authority=authority)
        self.assertEqual(3, len(checks))
        self.assert_unmodified()

    def test_stale_lease_does_not_park(self):
        self.prepare_effect()
        stale = replace(self.lease, fence=self.lease.fence + 1)
        with self.assertRaises(StaleFenceError):
            self.decide(lease=stale)
        self.assert_unmodified()

    def test_unknown_clock_does_not_park_expired_effect(self):
        self.prepare_effect()
        self.expire_budget()
        unknown = ClockCheckpoint(time.time(), time.monotonic(), None, 'unknown', 'test')
        with patch('dispatcher_sdk.execution_kernel._sqlite_completion.sample_clock', return_value=unknown):
            with self.assertRaisesRegex(StorageIsolationError, 'deadline or lease'):
                self.decide()
        self.assert_unmodified()

    def test_caller_only_tightened_cutoff_cannot_prove_expiry(self):
        self.prepare_effect()
        original = self.budget.constraints[0]
        tightened = replace(original, deadline_at=self.budget.checkpoint.wall_at)
        candidate = replace(self.budget, constraints=(tightened,))
        self.assertEqual(0, candidate.view().remaining_work_seconds)
        self.assertGreater(self.budget.view().remaining_work_seconds, 0)
        with self.assertRaisesRegex(StorageIsolationError, 'deadline or lease'):
            self.decide(budget=candidate)
        self.assert_unmodified()

    def test_merged_clock_floor_after_lease_expiry_is_rejected(self):
        self.prepare_effect()
        checkpoint = replace(self.budget.checkpoint, wall_at=self.lease.expires_at + 1)
        candidate = replace(self.budget, checkpoint=checkpoint)
        self.assertLess(time.time(), self.lease.expires_at)
        with self.assertRaisesRegex(StorageIsolationError, 'deadline or lease'):
            self.decide(budget=candidate)
        self.assert_unmodified()

    def test_control_deadline_during_precommit_rolls_back(self):
        self.prepare_effect()
        self.expire_budget()
        original = self.kernel._assert_budget_clock
        checks = []
        def delayed_clock_check(connection, execution_id):
            original(connection, execution_id)
            checks.append(True)
            if len(checks) == 2:
                connection.execute(
                    'WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n '
                    'WHERE x<2000000) SELECT sum(x) FROM n').fetchone()
        with patch.object(self.kernel, '_assert_budget_clock', side_effect=delayed_clock_check):
            with self.assertRaisesRegex(sqlite3.OperationalError, 'interrupted'):
                self.decide(control_seconds=.05)
        self.assertEqual(2, len(checks))
        self.assert_unmodified()

    def test_no_effect_returns_none_without_mutation(self):
        self.expire_budget()
        before = self.kernel.get('job').to_dict()
        with self.kernel._control_lock(1):
            limits = self.kernel._connection.execute(
                'SELECT * FROM kernel_execution_limits WHERE execution_id=?', ('job',)).fetchone()
            clock = self.kernel._connection.execute('SELECT * FROM kernel_clock').fetchone()
            before_limits, before_clock = tuple(limits), tuple(clock)
        self.assertIsNone(self.decide())
        self.assertEqual(before, self.kernel.get('job').to_dict())
        with self.kernel._control_lock(1):
            limits = self.kernel._connection.execute(
                'SELECT * FROM kernel_execution_limits WHERE execution_id=?', ('job',)).fetchone()
            clock = self.kernel._connection.execute('SELECT * FROM kernel_clock').fetchone()
            self.assertEqual(before_limits, tuple(limits))
            self.assertEqual(before_clock, tuple(clock))
        self.assert_unmodified(effect=False)


if __name__ == '__main__':
    unittest.main()
