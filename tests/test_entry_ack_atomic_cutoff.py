"""An entry budget ACK publishes its cutoff atomically, without confirming entry."""
from dataclasses import replace
from pathlib import Path
import json
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, BudgetEnvelope, DeadlineConstraint
from dispatcher_sdk.execution_kernel.budget_capture import _EntryPublicationSamplingBlocked, _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StaleFenceError
import dispatcher_sdk.execution_kernel.supervision as supervision


class EntryAckAtomicCutoffTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.kernel = SQLiteKernel(Path(directory.name) / 'kernel.sqlite')
        self.expect_unresolved_cleanup = False
        self.addCleanup(self.close_kernel)
        self.kernel.submit(ExecutionCommandV2('job', 'job', 'registry', 'corr', None,
                                             'work', 1, RetryPolicy(), 30, {}))
        self.lease = self.kernel.claim_and_start('owner', execution_id='job')
        self.pending = self.kernel._prepare_handler_entry(self.lease)
        self.capture = _KernelBudgetCapture(self.kernel, 'job')

    def enter(self, *, lease=None, duration=30):
        return self.capture.guarded_entry(
            self.pending, timeout_seconds=1, entry_lease=self.lease if lease is None else lease,
            make_entry=lambda envelope: envelope.enter_handler(duration, origin_id='execution:job'))

    def close_kernel(self):
        if self.expect_unresolved_cleanup:
            with self.assertRaisesRegex(BudgetClockUnknownError, 'budget_clock_cleanup_pending'):
                self.kernel.close()
            self.kernel._connection.close()
        else:
            self.kernel.close()

    def records(self):
        with self.kernel._control_lock(1):
            connection = self.kernel._connection
            row = connection.execute('SELECT envelope_json,entry_state,entry_attempt,entry_fence '
                                     'FROM kernel_execution_limits WHERE execution_id=?', ('job',)).fetchone()
            receipts = connection.execute('SELECT token,input_json,output_json FROM '
                                          'kernel_budget_sample_receipts WHERE execution_id=?', ('job',)).fetchall()
            markers = connection.execute('SELECT token,reason FROM kernel_budget_samples '
                                         'WHERE execution_id=?', ('job',)).fetchall()
            return (BudgetEnvelope.from_dict(json.loads(row[0])), tuple(row[1:]),
                    [tuple(value) for value in receipts], [tuple(value) for value in markers])

    def assert_unpublished(self, before):
        current, admission, receipts, markers = self.records()
        self.assertEqual(before, current)
        self.assertEqual(('pending', self.lease.attempt, self.lease.fence), admission)
        self.assertEqual([], receipts)
        self.assertEqual(1, len(markers))
        self.assertEqual('sampling', markers[0][1])
        self.assertEqual(markers[0][0], self.capture._pending[0])
        self.assertIs(self.capture, self.kernel._budget_sample_owners[markers[0][0]])

    def test_ack_publishes_original_cutoff_but_entry_confirmation_is_separate(self):
        acknowledged = self.enter()
        current, admission, receipts, markers = self.records()
        self.assertEqual(('pending', self.lease.attempt, self.lease.fence), admission)
        self.assertEqual([], markers)
        self.assertEqual(1, len(receipts))
        self.assertEqual(self.capture._published_token, receipts[0][0])
        self.assertEqual(acknowledged, BudgetEnvelope.from_dict(json.loads(receipts[0][2])))
        cutoff = next(item for item in current.constraints if item.origin_id == 'execution:job')
        self.assertEqual('execution', cutoff.source)
        self.assertAlmostEqual(current.started_at + 30, cutoff.deadline_at, places=6)
        self.assertEqual(acknowledged.started_at, current.started_at)
        self.assertEqual(acknowledged.checkpoint, current.checkpoint)
        self.assertIsNone(self.kernel.get('job').result)
        confirmed = self.kernel.confirm_handler_entry(self.lease, acknowledged)
        again = self.kernel.confirm_handler_entry(self.lease, confirmed)
        self.assertEqual(confirmed.constraints, again.constraints)
        self.assertEqual(confirmed.started_at, again.started_at)
        self.assertEqual('confirmed', self.records()[1][0])

    def test_stale_lease_cannot_publish_cutoff_or_receipt(self):
        self.expect_unresolved_cleanup = True
        before = self.records()[0]
        with self.assertRaises(StaleFenceError):
            self.enter(lease=replace(self.lease, fence=self.lease.fence + 1))
        self.assert_unpublished(before)
        self.assertEqual('running', self.kernel.get('job').state)

    def test_cancelled_lease_cannot_publish_cutoff_or_receipt(self):
        self.expect_unresolved_cleanup = True
        before = self.records()[0]
        self.kernel.cancel('job', self.lease, reason='test cancellation')
        with self.assertRaises(StaleFenceError):
            self.enter()
        self.assert_unpublished(before)
        self.assertEqual('cancelled', self.kernel.get('job').state)

    def test_wrong_original_duration_cannot_publish_cutoff_or_receipt(self):
        self.expect_unresolved_cleanup = True
        before = self.records()[0]
        with self.assertRaisesRegex(ValueError, 'cutoff.*actual entry timeout'):
            self.enter(duration=29)
        self.assert_unpublished(before)
        self.assertIsNone(self.kernel.get('job').result)

    def test_failure_after_receipt_insert_rolls_back_both_and_retains_guard(self):
        before = self.records()[0]
        original = supervision._encode_budget_receipt
        calls = []
        def encode(value, deadline):
            calls.append(value)
            if len(calls) == 3:
                with self.kernel._control_lock(1):
                    self.assertEqual(1, self.kernel._connection.execute(
                        'SELECT count(*) FROM kernel_budget_sample_receipts WHERE execution_id=?',
                        ('job',)).fetchone()[0])
                raise ValueError('injected canonical publication failure')
            return original(value, deadline)
        with patch.object(supervision, '_encode_budget_receipt', side_effect=encode):
            with self.assertRaisesRegex(ValueError, 'injected canonical publication failure'):
                self.enter()
        self.assertEqual(3, len(calls))
        self.assert_unpublished(before)
        self.assertIsNone(self.kernel.get('job').result)

    def test_retry_with_preentry_input_publishes_original_entry_fact_once(self):
        before = self.records()[0]
        original = supervision._encode_budget_receipt
        calls = []
        def fail_publication(value, deadline):
            calls.append(value)
            if len(calls) == 3:
                raise ValueError('injected publication failure')
            return original(value, deadline)
        with patch.object(supervision, '_encode_budget_receipt', side_effect=fail_publication):
            with self.assertRaisesRegex(ValueError, 'injected publication failure'):
                self.enter()
        self.assert_unpublished(before)
        token, captured = self.capture._pending
        self.assertEqual(self.lease, self.capture._entry_publication_lease)
        self.assertNotEqual(self.pending.constraints, captured.constraints)
        with patch.object(self.kernel, '_begin_budget_sample',
                          side_effect=AssertionError('retry started a new sample')):
            result = self.capture.finish_pending(self.pending, timeout_seconds=1)
            replay = self.capture.finish_pending(self.pending, timeout_seconds=1)
        current, admission, receipts, markers = self.records()
        self.assertEqual(('pending', self.lease.attempt, self.lease.fence), admission)
        self.assertEqual([], markers)
        self.assertEqual(1, len(receipts))
        self.assertEqual(token, receipts[0][0])
        self.assertEqual(captured, BudgetEnvelope.from_dict(json.loads(receipts[0][1])))
        self.assertEqual(captured.constraints, current.constraints)
        self.assertEqual(captured.started_at, current.started_at)
        self.assertEqual(captured.constraints, result.constraints)
        self.assertEqual(captured.started_at, result.started_at)
        self.assertEqual(result, replay)
        self.assertIsNone(self.capture._pending)
        self.assertNotIn(token, self.kernel._budget_sample_owners)
        self.assertIsNone(self.kernel.get('job').result)

    def test_replay_rejects_caller_only_and_tightened_constraints(self):
        published = self.enter()
        before = self.records()
        original = published.constraints[0]
        tightened = replace(original, deadline_at=original.deadline_at - 1)
        extra = DeadlineConstraint('caller:extra', 'tool', original.deadline_at - 1)
        inputs = (replace(published, constraints=(tightened,)),
                  replace(published, constraints=(*published.constraints, extra)))
        with patch.object(self.kernel, '_begin_budget_sample',
                          side_effect=AssertionError('replay started a new sample')):
            for envelope in inputs:
                with self.subTest(constraints=envelope.constraints):
                    with self.assertRaisesRegex(BudgetClockUnknownError, 'input lineage differs'):
                        self.capture.finish_pending(envelope, timeout_seconds=1)
                    self.assertEqual(before, self.records())
                    self.assertEqual(published, self.capture._published)
                    self.assertIsNone(self.capture._pending)

    def test_replay_of_weaker_input_preserves_published_cutoff(self):
        published = self.enter()
        before = self.records()
        cutoff = published.constraints[0]
        weaker = replace(published, constraints=(replace(
            cutoff, deadline_at=cutoff.deadline_at + 10),))
        with patch.object(self.kernel, '_begin_budget_sample',
                          side_effect=AssertionError('replay started a new sample')):
            result = self.capture.finish_pending(weaker, timeout_seconds=1)
        self.assertEqual(published, result)
        self.assertEqual(before, self.records())


class ChildEntryAckAtomicCutoffTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.kernel = SQLiteKernel(Path(directory.name) / 'kernel.sqlite')
        self.close_unresolved = False
        self.addCleanup(self.close_kernel)
        self.kernel.submit(ExecutionCommandV2('parent', 'parent', 'registry', 'corr', None,
                                             'work', 1, RetryPolicy(), 30, {}))
        self.parent_lease = self.kernel.claim_and_start('parent-owner', execution_id='parent')
        parent = self.kernel.prepare_execution_budget(self.parent_lease).enter_handler(
            30, origin_id='execution:parent')
        self.parent_budget = self.kernel.confirm_handler_entry(self.parent_lease, parent)
        self.kernel.submit_child(ExecutionCommandV2('child', 'child', 'registry', 'corr', 'parent',
                                 'work', 1, RetryPolicy(), 30, {}), self.parent_lease, self.parent_budget)
        self.child_lease = self.kernel.claim_and_start('child-owner', execution_id='child')
        self.pending = self.kernel._prepare_handler_entry(self.child_lease)
        self.capture = _KernelBudgetCapture(self.kernel, 'child')

    def close_kernel(self):
        if self.close_unresolved:
            with self.assertRaises(BudgetClockUnknownError):
                self.kernel.close()
            self.kernel._connection.close()
        else:
            self.kernel.close()

    def enter(self, before_entry=lambda: None):
        def make_entry(envelope):
            before_entry()
            return envelope.enter_handler(30, origin_id='execution:child')
        return self.capture.guarded_entry(self.pending, timeout_seconds=1, entry_lease=self.child_lease,
                                          make_entry=make_entry)

    def child_records(self):
        with self.kernel._control_lock(1):
            connection = self.kernel._connection
            row = connection.execute('SELECT envelope_json,entry_state FROM kernel_execution_limits '
                                     'WHERE execution_id=?', ('child',)).fetchone()
            markers = connection.execute('SELECT token FROM kernel_budget_samples WHERE execution_id=?',
                                         ('child',)).fetchall()
            receipts = connection.execute('SELECT token FROM kernel_budget_sample_receipts '
                                          'WHERE execution_id=?', ('child',)).fetchall()
            return BudgetEnvelope.from_dict(json.loads(row[0])), row[1], [r[0] for r in markers], [r[0] for r in receipts]

    def test_child_entry_ack_publishes_cutoff_before_separate_confirmation(self):
        result = self.enter()
        envelope, state, markers, receipts = self.child_records()
        self.assertEqual('pending', state)
        self.assertEqual([], markers)
        self.assertEqual([self.capture._published_token], receipts)
        self.assertEqual(result.constraints, envelope.constraints)
        self.assertEqual(result.started_at, envelope.started_at)
        self.assertTrue(any(item.origin_id == 'execution:child' for item in envelope.constraints))
        self.kernel.confirm_handler_entry(self.child_lease, result)
        self.assertEqual('confirmed', self.child_records()[1])

    def test_cancelled_parent_rolls_back_child_ack_and_preserves_guard(self):
        self.close_unresolved = True
        before = self.child_records()[0]
        def cancel_parent():
            self.kernel.cancel('parent', self.parent_lease, reason='test parent cancellation')
        with self.assertRaises(StaleFenceError):
            self.enter(cancel_parent)
        envelope, state, markers, receipts = self.child_records()
        self.assertEqual(before, envelope)
        self.assertEqual('pending', state)
        self.assertEqual([], receipts)
        self.assertEqual([self.capture._pending[0]], markers)
        self.assertEqual('cancelled', self.kernel.get('parent').state)

    def test_ancestor_sample_fences_child_ack_and_rolls_back(self):
        before = self.child_records()[0]
        owner = _KernelBudgetCapture(self.kernel, 'parent')
        token = []
        refusals = []
        finish = self.kernel._finish_budget_sample

        def arm_parent():
            import time as _time
            tick_deadline = _time.monotonic() + 0.05
            while _time.time() == self.pending.started_at and _time.monotonic() < tick_deadline:
                _time.sleep(0.001)
            token.append(self.kernel._begin_budget_sample('parent', _owner=owner))
            owner._captured(token[0], self.parent_budget)

        def inspect_rolled_back_publication(sample_token, execution_id, fact, **kwargs):
            try:
                return finish(sample_token, execution_id, fact, **kwargs)
            except _EntryPublicationSamplingBlocked as error:
                if execution_id != 'child':
                    raise
                self.assertTrue(error.rollback_confirmed)
                self.assertEqual(sample_token, error.token)
                self.assertIs(self.capture, error.owner)
                self.assertIs(self.child_lease, error.lease)
                self.assertEqual(token[0], owner._pending[0])
                envelope, state, markers, receipts = self.child_records()
                self.assertEqual(before, envelope)
                self.assertEqual('pending', state)
                self.assertEqual([], receipts)
                self.assertEqual([sample_token], markers)
                self.assertEqual(sample_token, self.capture._pending[0])
                self.assertIs(fact, self.capture._pending[1])
                refusals.append((sample_token, fact))
                # Let the ancestor publish while the original child budget
                # is live, so the child can retry the exact captured fact.
                owner.finish_pending(self.parent_budget, timeout_seconds=1)
                raise

        try:
            with patch.object(self.kernel, '_finish_budget_sample', side_effect=inspect_rolled_back_publication):
                result = self.enter(arm_parent)
        finally:
            if token and owner._pending is not None:
                owner.finish_pending(self.parent_budget, timeout_seconds=1)
        self.assertEqual(1, len(refusals))
        sample_token, captured = refusals[0]
        self.assertNotEqual(self.pending.started_at, captured.started_at)
        replay = self.capture.finish_pending(self.pending, timeout_seconds=1)
        self.assertEqual(captured.started_at, result.started_at)
        self.assertEqual(result, replay)
        self.assertTrue(any(item.origin_id == 'execution:child' for item in result.constraints))
        envelope, state, markers, receipts = self.child_records()
        self.assertEqual('pending', state)
        self.assertEqual([], markers)
        self.assertEqual([sample_token], receipts)
        self.assertEqual(sample_token, self.capture._published_token)
        self.assertEqual(result.constraints, envelope.constraints)
        self.assertEqual(result.started_at, envelope.started_at)
        unrelated = replace(self.pending, started_at=self.pending.started_at + 1)
        with self.assertRaisesRegex(BudgetClockUnknownError, 'input lineage differs'):
            self.capture.finish_pending(unrelated, timeout_seconds=1)
        self.assertEqual((envelope, state, markers, receipts), self.child_records())


if __name__ == '__main__':
    unittest.main()
