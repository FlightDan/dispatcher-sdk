"""Exact private budget observations retain their inputs without resampling."""
import contextlib

from contextlib import nullcontext
from dataclasses import FrozenInstanceError
import json
import sqlite3
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint, DeadlineConstraint
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects


class BudgetObservationTests(unittest.TestCase):
    def setUp(self):
        self.local = BudgetEnvelope((DeadlineConstraint('execution:x', 'execution', 200),),
                                    ClockCheckpoint(100, 10, 'clock'))
        self.canonical = BudgetEnvelope(self.local.constraints, ClockCheckpoint(120, 20, 'clock'))
        self.sample = ClockCheckpoint(125, 25, 'clock')
        self.lease = SimpleNamespace(execution_id='x', lease_id='lease', attempt=2, fence=3)
        self.kernel = SimpleNamespace(_lock=threading.Lock(), _control_lock=lambda _: nullcontext(),
                                      _assert_budget_clock=lambda *_: None)
        self.kernel._connection = SimpleNamespace(execute=Mock())
        self.context = HandlerContext(SimpleNamespace(execution_id='x'), self.lease,
                                      HandlerEffects(self.kernel, self.lease, lambda: True),
                                      budget_envelope=self.local)

    def test_committed_observation_preserves_exact_inputs_and_generation(self):
        self.kernel._connection.execute.return_value.fetchone.return_value = (
            json.dumps(self.canonical.to_dict()), 2, 3)
        with patch.object(self.context, '_sample', return_value=self.sample) as sample:
            observed = self.context._monitor_budget_observation()
        sample.assert_called_once_with()
        self.assertEqual((observed.execution_id, observed.lease_id, observed.attempt, observed.fence),
                         ('x', 'lease', 2, 3))
        self.assertEqual(observed.source, 'committed_floor')
        self.assertIsNone(observed.projection_provenance)
        self.assertEqual(observed.envelope, self.local.with_clock_floor(self.canonical.checkpoint))
        self.assertIs(observed.sample, self.sample)
        self.assertEqual(observed.view, observed.envelope.view(sample=observed.sample))
        with self.assertRaises(FrozenInstanceError):
            observed.source = 'changed'

    def test_new_capture_and_legacy_wrapper_sample_once(self):
        self.kernel._connection.execute.return_value.fetchone.return_value = None
        with patch.object(self.context, '_capture_budget', return_value=self.canonical) as capture, \
             patch.object(self.context, '_sample', return_value=self.sample) as sample:
            observed = self.context._monitor_budget_observation()
            self.assertEqual(observed.source, 'new_capture')
            self.assertIs(observed.envelope, self.canonical)
            self.assertEqual(observed.view, self.canonical.view(sample=self.sample))
            self.assertEqual(sample.call_count, 1)
            self.assertEqual(capture.call_count, 1)
            self.assertEqual(self.context._monitor_budget(), observed.view)
            self.assertEqual(sample.call_count, 2)
            self.assertEqual(capture.call_count, 2)

    def test_projection_retains_canonical_floor_without_mutating_context(self):
        self.kernel._connection.execute.return_value.fetchone.return_value = (json.dumps(self.canonical.to_dict()),)
        with patch('dispatcher_sdk.execution_kernel.context.sample_clock', return_value=self.sample) as sample:
            observed = self.context._project_budget_observation()
            sample.assert_called_once_with(wall_time=self.canonical.checkpoint.wall_at)
        self.assertEqual(observed.source, 'projection')
        self.assertEqual(observed.projection_provenance, 'unverified_canonical_row_merged')
        self.assertEqual(observed.envelope, self.local.with_clock_floor(self.canonical.checkpoint))
        self.assertIs(self.context.budget_envelope, self.local)
        self.assertEqual(observed.view, observed.envelope.view(sample=self.sample))
        with patch('dispatcher_sdk.execution_kernel.context.sample_clock', return_value=self.sample):
            self.assertEqual(self.context._project_budget(), observed.view)

    def test_projection_records_unavailable_lock_and_absent_row(self):
        self.kernel._connection.execute.return_value.fetchone.return_value = None
        with self.kernel._lock, patch('dispatcher_sdk.execution_kernel.context.sample_clock', return_value=self.sample):
            unavailable = self.context._project_budget_observation()
        self.kernel._connection.execute.assert_not_called()
        self.assertEqual(unavailable.projection_provenance, 'lock_unavailable')
        self.assertIs(unavailable.envelope, self.local)
        with patch('dispatcher_sdk.execution_kernel.context.sample_clock', return_value=self.sample):
            absent = self.context._project_budget_observation()
        self.assertEqual(absent.projection_provenance, 'canonical_row_absent')
        self.assertIs(absent.envelope, self.local)
        self.assertEqual(absent.view, unavailable.view)

    def test_projection_does_not_verify_canonical_generation(self):
        # The legacy query only reads the limit row; even when the current
        # execution belongs to a newer generation its floor is unverified.
        with contextlib.closing(sqlite3.connect(':memory:')) as connection, connection:
            connection.execute('CREATE TABLE kernel_executions (execution_id TEXT, attempt INTEGER, fence INTEGER)')
            connection.execute('CREATE TABLE kernel_execution_limits (execution_id TEXT, envelope_json TEXT)')
            connection.execute('INSERT INTO kernel_executions VALUES (?, ?, ?)', ('x', 4, 5))
            connection.execute('INSERT INTO kernel_execution_limits VALUES (?, ?)',
                               ('x', json.dumps(self.canonical.to_dict())))
            self.kernel._connection = connection
            with patch('dispatcher_sdk.execution_kernel.context.sample_clock', return_value=self.sample):
                observed = self.context._project_budget_observation()
        self.assertEqual((observed.execution_id, observed.attempt, observed.fence), ('x', 2, 3))
        self.assertEqual(observed.projection_provenance, 'unverified_canonical_row_merged')
        self.assertEqual(observed.envelope, self.local.with_clock_floor(self.canonical.checkpoint))

    def test_projection_with_weaker_row_reports_merge_without_claiming_floor_won(self):
        weaker = BudgetEnvelope(self.local.constraints, ClockCheckpoint(90, 5, 'clock'))
        self.kernel._connection.execute.return_value.fetchone.return_value = (json.dumps(weaker.to_dict()),)
        with patch('dispatcher_sdk.execution_kernel.context.sample_clock', return_value=self.sample):
            observed = self.context._project_budget_observation()
        self.assertEqual(observed.projection_provenance, 'unverified_canonical_row_merged')
        self.assertEqual(observed.envelope.checkpoint, self.local.checkpoint)

    def test_projection_null_row_still_raises_and_releases_lock(self):
        self.kernel._connection.execute.return_value.fetchone.return_value = (None,)
        with patch('dispatcher_sdk.execution_kernel.context.sample_clock') as sample:
            with self.assertRaises(TypeError):
                self.context._project_budget_observation()
        sample.assert_not_called()
        self.assertTrue(self.kernel._lock.acquire(blocking=False))
        self.kernel._lock.release()

    def test_unknown_clock_remains_unknown_in_observation_and_wrapper(self):
        self.kernel._connection.execute.return_value.fetchone.return_value = None
        unknown = ClockCheckpoint(125, 25, 'different-clock')
        with patch('dispatcher_sdk.execution_kernel.context.sample_clock', return_value=unknown):
            observed = self.context._project_budget_observation()
            self.assertEqual(observed.view.clock_status, 'unknown')
            self.assertIsNone(observed.view.remaining_work_seconds)
            self.assertEqual(observed.view, self.context._project_budget())

    def test_capture_and_lock_failures_keep_original_semantics(self):
        self.kernel._connection.execute.return_value.fetchone.return_value = None
        error = RuntimeError('capture failed')
        error.budget_sample_token = 'exact-token'
        with patch.object(self.context, '_capture_budget', side_effect=error):
            with self.assertRaises(RuntimeError) as caught:
                self.context._monitor_budget()
        self.assertIs(caught.exception, error)
        self.assertEqual(caught.exception.budget_sample_token, 'exact-token')
        acquired = threading.Event()
        release = threading.Event()
        def hold():
            with self.context._budget_lock:
                acquired.set()
                release.wait(2)
        owner = threading.Thread(target=hold)
        owner.start()
        try:
            self.assertTrue(acquired.wait(1))
            with self.assertRaisesRegex(TimeoutError, 'budget monitor lock admission elapsed'):
                self.context._monitor_budget(timeout_seconds=.01)
        finally:
            release.set()
            owner.join(2)
        self.assertFalse(owner.is_alive())


if __name__ == '__main__':
    unittest.main()
