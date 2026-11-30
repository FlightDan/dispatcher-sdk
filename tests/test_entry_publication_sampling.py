"""An ancestor sampler can fence a child's already captured entry fact."""
from pathlib import Path
from contextlib import nullcontext
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from tests._acceptance_evidence import retained_directory


class EntryPublicationSamplingTests(unittest.TestCase):
    def test_entry_republishes_same_fact_after_ancestor_sampling_finishes(self):
        self.exercise_publication()

    def test_unresolved_ancestor_retains_exact_entry_fact_at_original_cutoff(self):
        self.exercise_publication(expire=True)

    def test_cleanup_failure_does_not_certify_entry_publication_retry(self):
        self.exercise_publication(cleanup_failure=True)

    def exercise_publication(self, *, expire=False, cleanup_failure=False):
        root = retained_directory('sdk-entry-publication-sampling-')
        kernel = SQLiteKernel(Path(root) / 'kernel')
        def command(name):
            return ExecutionCommandV2(name, name, 'run', 'run', None,
                                      'work', 1, RetryPolicy(), 10, {})
        parent = command('parent')
        kernel.submit(parent)
        parent_lease = kernel.claim_and_start('owner', execution_id='parent')
        envelope = kernel._prepare_handler_entry(parent_lease)
        context = HandlerContext(parent, parent_lease,
            HandlerEffects(kernel, parent_lease, lambda: True), budget_envelope=envelope,
            service_spec={'guard_budget': True, 'entry_protocol': True,
                          '_entry_startup_deadline': time.monotonic() + 3})
        context._enter_handler()
        kernel.confirm_handler_entry(parent_lease, context.budget_envelope)
        child = command('child')
        kernel.submit_child(child, parent_lease, context.budget_envelope)
        lease = kernel.claim_and_start('owner', execution_id='child')
        envelope = kernel._prepare_handler_entry(lease)
        capture = _KernelBudgetCapture(kernel, 'child')
        ancestor = _KernelBudgetCapture(kernel, 'parent')
        pending, attempts, errors = [], [], []
        collided = threading.Event()
        finish = kernel._finish_budget_sample
        acknowledge_clock = kernel._ack_completion_clock

        def uncertain_cleanup(*args, **kwargs):
            if capture._ack_token is not None and ancestor._pending is not None:
                raise TimeoutError('clock cleanup was not acknowledged')
            return acknowledge_clock(*args, **kwargs)

        def make_entry(current):
            token = kernel._begin_budget_sample('parent', _owner=ancestor)
            fact = context.budget_envelope.recheckpoint()
            ancestor._captured(token, fact)
            pending.append((token, fact))
            return current.enter_handler(10, origin_id='execution:child')

        def observe(token, execution_id, fact, **kwargs):
            if execution_id == 'child':
                attempts.append((token, fact))
            try:
                return finish(token, execution_id, fact, **kwargs)
            except BudgetClockUnknownError:
                if execution_id == 'child':
                    collided.set()
                raise

        def publish():
            try:
                if not collided.wait(2):
                    raise AssertionError('child did not encounter ancestor marker')
                ancestor.finish_pending(pending[0][1], timeout_seconds=1)
            except BaseException as error:
                errors.append(error)

        worker = threading.Thread(target=publish)
        if not expire and not cleanup_failure:
            worker.start()
        try:
            with patch.object(kernel, '_finish_budget_sample', side_effect=observe), (
                    patch.object(kernel, '_ack_completion_clock', side_effect=uncertain_cleanup)
                    if cleanup_failure else nullcontext()):
                def enter():
                    return capture.guarded_entry(envelope, timeout_seconds=.1,
                        make_entry=make_entry, entry_lease=lease,
                        startup_deadline=time.monotonic() + (.2 if expire else 3))
                if expire or cleanup_failure:
                    with self.assertRaises(BudgetClockUnknownError) as raised:
                        enter()
                    if cleanup_failure:
                        self.assertIsInstance(raised.exception.__cause__, TimeoutError)
                        self.assertFalse(raised.exception.rollback_confirmed)
                    self.assertIsNotNone(ancestor._pending)
                    self.assertEqual(capture._pending[0], attempts[0][0])
                    self.assertIs(capture._pending[1], attempts[0][1])
                else:
                    result = enter()
            self.assertTrue(collided.is_set())
            self.assertGreaterEqual(len(attempts), 1 if cleanup_failure else 2)
            if cleanup_failure:
                self.assertEqual(len(attempts), 1)
            self.assertTrue(all(token == attempts[0][0] and fact is attempts[0][1]
                                for token, fact in attempts))
            if not expire and not cleanup_failure:
                self.assertIsNone(capture._pending)
                self.assertEqual(result.constraints, attempts[0][1].constraints)
        finally:
            if not expire and not cleanup_failure:
                worker.join(3)
            if worker.is_alive():
                raise AssertionError('publisher still owns retained resources')
            if ancestor._pending is not None:
                ancestor.finish_pending(pending[0][1], timeout_seconds=1)
            if capture._pending is not None:
                capture.finish_pending(capture._pending[1], timeout_seconds=1)
            context.close()
            kernel.close()
        self.assertEqual(errors, [])
