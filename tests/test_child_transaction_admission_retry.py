"""Child retries distinguish an untouched transaction from unknown effects."""
import tempfile
import time
import unittest
from unittest.mock import patch
from pathlib import Path
from types import SimpleNamespace

from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
from dispatcher_sdk.execution_kernel.children import _RetryWindow, _retry
from dispatcher_sdk.execution_kernel.errors import _TransactionAdmissionDeadlineExceeded
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class ChildTransactionAdmissionRetryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-child-transaction-admission-')
        self.addCleanup(directory.cleanup)
        self.kernel = SQLiteKernel(Path(directory.name) / 'kernel')
        self.addCleanup(self.kernel.close)

    def window(self, seconds):
        envelope = BudgetEnvelope((), sample_clock()).derive(
            source='tool', origin_id='original-child-wait', timeout_seconds=seconds)
        return _RetryWindow(envelope, SimpleNamespace(_wall_time=time.time))

    def test_actual_pre_body_expiry_retries_without_repeating_business(self):
        window = self.window(1)
        deadline, constraints = window.deadline, window.envelope.constraints
        attempts, entered = [], []
        def operation():
            attempts.append(True)
            cutoff = time.monotonic() + (.1 if len(attempts) > 1 else -1)
            try:
                with self.kernel._transaction(strict_deadline=cutoff):
                    entered.append(True)
                    return 'done'
            except _TransactionAdmissionDeadlineExceeded as error:
                error.execution_context = {'execution_assignment': 'execution_unassigned', 'phase': 'claim'}
                raise
        self.assertEqual(_retry(window, operation, kernel=self.kernel), 'done')
        self.assertEqual(len(attempts), 2)
        self.assertEqual(entered, [True])
        self.assertLessEqual(window.deadline, deadline)
        self.assertEqual(window.envelope.constraints, constraints)

    def test_actual_pre_body_expiry_stops_at_original_cutoff(self):
        window = self.window(.04)
        deadline = window.deadline
        attempts, entered, errors = [], [], []
        def operation():
            attempts.append(True)
            try:
                with self.kernel._transaction(strict_deadline=time.monotonic() - 1):
                    entered.append(True)
            except _TransactionAdmissionDeadlineExceeded as error:
                errors.append(error)
                error.execution_context = {'execution_assignment': 'execution_unassigned', 'phase': 'claim'}
                raise
        with self.assertRaises(_TransactionAdmissionDeadlineExceeded) as caught:
            _retry(window, operation, kernel=self.kernel)
        self.assertIs(caught.exception, errors[-1])
        self.assertGreaterEqual(len(attempts), 2)
        self.assertEqual(entered, [])
        self.assertLessEqual(window.deadline, deadline)

    def test_cleanup_cause_and_generic_body_timeout_are_not_retried(self):
        cleanup = _TransactionAdmissionDeadlineExceeded('pre-body with cleanup uncertainty')
        cleanup.__cause__ = RuntimeError('cleanup failed')
        tagged = _TransactionAdmissionDeadlineExceeded('uncertain sampling obligation')
        tagged.budget_sample_token = 'original-token'
        for error in (cleanup, tagged, TimeoutError('Kernel transaction control deadline elapsed')):
            with self.subTest(type=type(error).__name__):
                attempts = []
                def operation():
                    attempts.append(True)
                    raise error
                with self.assertRaises(type(error)) as caught:
                    _retry(self.window(1), operation, kernel=self.kernel)
                self.assertIs(caught.exception, error)
                self.assertEqual(attempts, [True])

    def test_missing_or_claimed_execution_context_is_not_retried(self):
        for context in (None, {}, {'execution_id': 'job', 'attempt': 1, 'fence': 1, 'phase': 'settlement'},
                {'execution_assignment': 'execution_unassigned', 'phase': 'invocation'},
                {'execution_assignment': 'execution_unassigned', 'phase': 'claim', 'execution_id': 'job'}):
            with self.subTest(context=context):
                error = _TransactionAdmissionDeadlineExceeded('untouched nested transaction')
                if context is not None:
                    error.execution_context = context
                attempts = []
                def operation():
                    attempts.append(True)
                    raise error
                with self.assertRaises(_TransactionAdmissionDeadlineExceeded) as caught:
                    _retry(self.window(1), operation)
                self.assertIs(caught.exception, error)
                self.assertEqual(attempts, [True])

    def test_actual_runtime_preclaim_context_retries_then_invokes_once(self):
        from dispatcher_sdk.execution_kernel.runtime import Runtime
        invoked, attempts, errors = [], [], []
        def handler(payload, context):
            invoked.append(True)
            return 'done'
        runtime = Runtime(str(self.root_for_runtime()), {'job': handler}, isolation_mode='thread', allow_children=False)
        self.addCleanup(runtime.close)
        runtime.submit(runtime.command('job', execution_id='job', idempotency_key='job', correlation_id='run', payload={}, timeout_seconds=5))
        original = runtime.kernel.claim_and_start
        def claim(*args, **kwargs):
            attempts.append(True)
            if len(attempts) == 1:
                with runtime.kernel._transaction(strict_deadline=time.monotonic() - 1):
                    self.fail('expired preclaim transaction entered')
            return original(*args, **kwargs)
        def operation():
            try:
                return runtime.run_once(execution_id='job')
            except _TransactionAdmissionDeadlineExceeded as error:
                errors.append(error)
                raise
        with patch.object(runtime.kernel, 'claim_and_start', side_effect=claim):
            result = _retry(self.window(3), operation)
        self.assertEqual(result.state, 'succeeded')
        self.assertEqual(invoked, [True])
        self.assertEqual(len(attempts), 2)
        self.assertEqual(errors[0].execution_context['execution_assignment'], 'execution_unassigned')
        self.assertEqual(errors[0].execution_context['phase'], 'claim')

    def root_for_runtime(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-child-admission-runtime-')
        self.addCleanup(directory.cleanup)
        return Path(directory.name) / 'runtime'

    def test_actual_runtime_claimed_context_refuses_whole_call_retry(self):
        from dispatcher_sdk.execution_kernel.runtime import Runtime
        invoked, attempts, errors = [], [], []
        def handler(payload, context):
            invoked.append(True)
            return 'done'
        runtime = Runtime(str(self.root_for_runtime()), {'job': handler}, isolation_mode='thread', allow_children=False)
        self.addCleanup(runtime.close)
        runtime.submit(runtime.command('job', execution_id='job', idempotency_key='job',
                                       correlation_id='run', payload={}, timeout_seconds=5))
        original = runtime._diagnostic_note
        def note(lease, event, details, **kwargs):
            if event == 'execution_claimed':
                with runtime.kernel._transaction(strict_deadline=time.monotonic() - 1):
                    self.fail('expired postclaim transaction entered')
            return original(lease, event, details, **kwargs)
        def operation():
            attempts.append(True)
            try:
                return runtime.run_once(execution_id='job')
            except _TransactionAdmissionDeadlineExceeded as error:
                errors.append(error)
                raise
        with patch.object(runtime, '_diagnostic_note', side_effect=note):
            with self.assertRaises(_TransactionAdmissionDeadlineExceeded) as caught:
                _retry(self.window(3), operation)
        self.assertEqual(attempts, [True])
        self.assertEqual(invoked, [])
        self.assertIs(caught.exception, errors[0])
        context = caught.exception.execution_context
        self.assertEqual(context['execution_id'], 'job')
        self.assertEqual(context['attempt'], 1)
        self.assertEqual(context['fence'], 1)
        self.assertEqual(context['phase'], 'claimed_setup')
