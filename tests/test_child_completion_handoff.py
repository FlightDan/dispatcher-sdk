"""A child's exact captured clock remains available at handler return."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import sqlite3
import threading
import time
import unittest
from unittest.mock import Mock, patch

from dispatcher_sdk._inspection import InspectionBudgetExceeded
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel.children import ChildExecutionError
from dispatcher_sdk.execution_kernel.completion_clock import (
    _capture_serialized_completion_observation, capture_completion_time,
)
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionError
from tests import test_child_result_clock_cleanup as fixture


class ChildCompletionHandoffTests(unittest.TestCase):
    setUp = fixture.ChildResultClockCleanupTests.setUp
    tearDown = fixture.ChildResultClockCleanupTests.tearDown
    completed_child = fixture.ChildResultClockCleanupTests.completed_child
    captured_wait = fixture.ChildResultClockCleanupTests.captured_wait
    await_expired = fixture.ChildResultClockCleanupTests.await_expired

    def delivered_capture(self, *, failure=None):
        # Allow child setup to complete on loaded CI workers; the subsequent
        # factual proof still uses its own original, bounded delivery window.
        row, window, result, writer, original, token = self.captured_wait(
            failure=failure, setup_timeout_seconds=2.0)
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.budget)
        context.children = self.children
        self.children._budget_context = context
        if failure is None:
            self.assertEqual(self.await_expired(row, window, original), result.to_dict())
        else:
            with self.assertRaises(ChildExecutionError) as caught:
                self.await_expired(row, window, original)
            self.assertEqual(caught.exception.result, result.to_dict())
            self.assertEqual(caught.exception.code, failure.code)
        return context, window, writer, token

    def assert_completion_handoff(self, *, failure=None):
        context, window, writer, token = self.delivered_capture(failure=failure)
        owner = window._capture
        pending = owner._pending
        watermark = self.kernel._connection.execute('SELECT watermark FROM kernel_clock').fetchone()[0]
        # The child wait fact does not prove that a new parent-return sample
        # precedes another writer's uncommitted observation.
        with self.assertRaises(sqlite3.OperationalError):
            capture_completion_time(context)
        self.assertIs(owner._pending, pending)
        self.assertEqual(self.kernel._connection.execute(
            'SELECT watermark FROM kernel_clock').fetchone()[0], watermark)
        writer.rollback()
        with patch.object(self.kernel, '_sample_budget', side_effect=AssertionError('new budget sample')), \
                patch.object(self.kernel, '_finish_budget_sample', side_effect=AssertionError('early ACK')), \
                patch.object(self.kernel, '_wall_time', wraps=self.kernel._wall_time) as wall:
            completed_at = capture_completion_time(context)
        wall.assert_called_once()
        self.assertGreaterEqual(completed_at, pending[1].checkpoint.wall_at)
        self.assertIs(owner._pending, pending)
        self.assertIs(self.kernel._budget_sample_owners[token], owner)
        self.assertEqual(self.kernel._connection.execute(
            'SELECT token FROM kernel_budget_samples').fetchone()[0], token)
        self.assertEqual(self.kernel._connection.execute(
            'SELECT watermark FROM kernel_clock').fetchone()[0], watermark)
        self.assertEqual(context._budget_envelope.constraints, self.budget.constraints)
        self.evidence['records'].append({'scenario': 'child_to_handler_completion',
            'child_error': None if failure is None else failure.to_dict(), 'token': token,
            'completed_at': completed_at, 'guard_retained': True, 'wall_samples': 1,
            'held_writer_refused': True, 'completion_sample_after_writer_release': True})
        owner.finish_pending(window.envelope, timeout_seconds=.1)
        self.assertIsNone(owner._pending)

    def test_successful_child_retains_exact_fact_for_parent_completion(self):
        self.assert_completion_handoff()

    def test_raw_failed_child_retains_exact_fact_for_parent_completion(self):
        self.assert_completion_handoff(failure=ExecutionError(
            'original_provider_failure', 'raw child failure', False, {'provider': 'local-fixture'}))

    def test_serialized_return_acks_exact_child_wait_capture_before_sampling(self):
        failure = ExecutionError('original_provider_failure', 'raw child failure', False,
                                 {'provider': 'local-fixture'})
        context, window, writer, token = self.delivered_capture(failure=failure)
        owner = window._capture
        pending = owner._pending
        writer.rollback()
        with self.assertRaises(InspectionBudgetExceeded):
            _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() - .01)
        self.assertIs(owner._pending, pending)
        with patch.object(self.kernel, '_wall_time', wraps=self.kernel._wall_time) as wall:
            observed = _capture_serialized_completion_observation(
                context, _work_deadline=time.monotonic() + 1)
        wall.assert_called_once()
        self.assertIsNone(owner._pending)
        self.assertEqual(owner._published_token, token)
        self.assertIs(observed.lease, self.lease)
        self.assertEqual(observed.envelope.constraints, self.budget.constraints)
        self.assertGreaterEqual(observed.completed_at, pending[1].checkpoint.wall_at)
        child_wait_receipt = self.kernel._connection.execute(
            'SELECT input_json FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone()
        self.assertEqual(json.loads(child_wait_receipt[0]), pending[1].to_dict())
        self.assertIsNone(self.kernel._connection.execute('SELECT token FROM kernel_budget_samples').fetchone())

    def test_serialized_return_waits_for_concurrent_ack_across_control_slices(self):
        context, window, writer, token = self.delivered_capture()
        writer.rollback()
        owner = window._capture
        pending = owner._pending
        owner_lock = owner._lock
        held = threading.Event()
        first_refusal = threading.Event()
        observed_lock = Mock(wraps=owner_lock)

        def acquire(*args, **kwargs):
            acquired = owner_lock.acquire(*args, **kwargs)
            if not acquired:
                first_refusal.set()
            return acquired

        observed_lock.acquire.side_effect = acquire
        deadline = time.monotonic() + 1

        def drain_after_refusal():
            with owner_lock:
                held.set()
                self.assertTrue(first_refusal.wait(1))
                self.assertFalse(self.kernel._drain_budget_samples(deadline, execution_ids=('parent',)))
                return time.monotonic()

        with ThreadPoolExecutor(max_workers=1) as executor, patch.object(owner, '_lock', observed_lock):
            drained = executor.submit(drain_after_refusal)
            try:
                self.assertTrue(held.wait(1))
                observed = _capture_serialized_completion_observation(context, _work_deadline=deadline)
                self.assertTrue(first_refusal.is_set())
                self.assertLess(drained.result(timeout=1), deadline)
            finally:
                first_refusal.set()
        self.assertEqual(owner._published_token, token)
        self.assertIsNone(owner._pending)
        self.assertIs(observed.lease, self.lease)
        self.assertEqual(observed.envelope.constraints, self.budget.constraints)
        receipt = self.kernel._connection.execute(
            'SELECT input_json FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone()
        self.assertEqual(json.loads(receipt[0]), pending[1].to_dict())

    def test_contended_child_ack_cannot_extend_direct_or_native_return_deadline(self):
        context, window, writer, token = self.delivered_capture()
        writer.rollback()
        owner = window._capture
        pending = owner._pending
        held = threading.Event()
        release = threading.Event()

        def hold_owner():
            with owner._lock:
                held.set()
                self.assertTrue(release.wait(2))

        with ThreadPoolExecutor(max_workers=1) as executor:
            holder = executor.submit(hold_owner)
            try:
                self.assertTrue(held.wait(1))
                with self.assertRaises(TimeoutError):
                    _capture_serialized_completion_observation(context, timeout_seconds=.04)
                deadline = time.monotonic() + .12
                with self.assertRaises((TimeoutError, InspectionBudgetExceeded)):
                    _capture_serialized_completion_observation(context, timeout_seconds=.04, _work_deadline=deadline)
                self.assertGreaterEqual(time.monotonic(), deadline)
                self.assertIsNone(context._return_budget_capture)
                self.assertIs(owner._pending, pending)
                self.assertIsNone(self.kernel._connection.execute(
                    'SELECT 1 FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone())
            finally:
                release.set()
            holder.result(timeout=1)

    def test_pending_child_capture_blocks_return_after_parent_cutoff(self):
        self.assert_child_floor_exhausts_parent_return(acknowledged=False)

    def test_acknowledged_child_capture_blocks_return_after_parent_cutoff(self):
        self.assert_child_floor_exhausts_parent_return(acknowledged=True)

    def assert_child_floor_exhausts_parent_return(self, *, acknowledged):
        completed_child = self.completed_child

        def complete_before_wall_advance(*args, **kwargs):
            completed = completed_child(*args, **kwargs)
            self.wall[0] += 7
            return completed

        with patch.object(self, 'completed_child', side_effect=complete_before_wall_advance):
            context, window, writer, token = self.delivered_capture()
        writer.rollback()
        self.wall[0] -= 7
        owner = window._capture
        pending = owner._pending
        if acknowledged:
            owner.finish_pending(window.envelope, timeout_seconds=.5)
            self.assertEqual(owner._published_token, token)

        with patch.object(self.kernel, '_wall_time', wraps=self.kernel._wall_time) as wall, \
                patch.object(owner, 'finish_pending', wraps=owner.finish_pending) as finish:
            with self.assertRaises(InspectionBudgetExceeded):
                _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 1)
        wall.assert_not_called()
        finish.assert_not_called()
        self.assertIsNone(context._return_budget_capture)
        self.assertIs(owner._pending, None if acknowledged else pending)

    def test_replaced_acknowledged_fact_cannot_supply_child_floor(self):
        context, window, writer, token = self.delivered_capture()
        writer.rollback()
        owner = window._capture
        _, captured = owner._pending
        owner.finish_pending(window.envelope, timeout_seconds=.5)
        changed_floor = replace(captured.checkpoint, wall_at=captured.checkpoint.wall_at + 7)
        replacement = captured.with_clock_floor(changed_floor)

        with patch.object(self.children, '_completion_capture', (owner, (token, replacement))):
            observed = _capture_serialized_completion_observation(context, _work_deadline=time.monotonic() + 1)
        self.assertIs(observed.lease, self.lease)
        self.assertLess(observed.completed_at, changed_floor.wall_at)

    def test_foreign_context_command_and_lease_cannot_borrow_retained_child_fact(self):
        context, _, writer, _ = self.delivered_capture()
        writer.rollback()
        for name, value in (('_budget_context', object()),
                            ('command', replace(self.command)),
                            ('parent_lease', replace(self.lease)), ('kernel', object())):
            with self.subTest(binding=name), patch.object(self.children, name, value):
                self.assert_unresolved_return(context)

    def test_replaced_pending_tuple_and_registration_cannot_borrow_old_proof(self):
        context, window, writer, token = self.delivered_capture()
        writer.rollback()
        owner = window._capture
        pending = owner._pending
        with patch.object(owner, '_pending', (pending[0], pending[1])):
            self.assert_unresolved_return(context)
        with patch.dict(self.kernel._budget_sample_owners, {token: object()}):
            self.assert_unresolved_return(context)
        with patch.object(owner, '_pending', (pending[0], None)):
            self.assert_unresolved_return(context)

    def assert_unresolved_return(self, context):
        token = context.children._completion_capture[1][0]
        for capture in (capture_completion_time, _capture_serialized_completion_observation):
            with self.assertRaisesRegex(BudgetClockUnknownError, 'sample_unresolved:sampling'):
                capture(context)
        self.assertIsNotNone(self.kernel._connection.execute(
            'SELECT 1 FROM kernel_budget_samples WHERE token=?', (token,)).fetchone())
        self.assertIsNone(self.kernel._connection.execute(
            'SELECT 1 FROM kernel_budget_sample_receipts WHERE token=?', (token,)).fetchone())


if __name__ == '__main__':
    unittest.main()
