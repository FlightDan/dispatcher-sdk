"""Sampling refusal proof identifies only a real clean BEGIN refusal."""
import contextlib
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel, ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel.budget_capture import _CleanBudgetBeginRefusal, _KernelBudgetCapture


class CleanBudgetBeginRefusalTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='sdk-clean-budget-begin-')
        self.addCleanup(self.directory.cleanup)
        self.kernel = SQLiteKernel(Path(self.directory.name) / 'kernel.sqlite3')
        def close_kernel():
            if getattr(self, 'expect_unresolved_cleanup', False):
                with self.assertRaisesRegex(BudgetClockUnknownError, '^budget_clock_cleanup_pending$'):
                    self.kernel.close()
            else:
                self.kernel.close()
        self.addCleanup(close_kernel)
        command = ExecutionCommandV2('entry', 'entry', 'fixture', 'run', None,
                                     'fixture', 1, RetryPolicy(), 30, {})
        self.kernel.submit(command)
        lease = self.kernel.claim_and_start('worker')
        self.envelope = self.kernel.prepare_execution_budget(lease)
        self.owner = _KernelBudgetCapture(self.kernel, 'entry')

    def test_real_busy_begin_returns_identity_bound_proof(self):
        with contextlib.closing(sqlite3.connect(self.kernel.db_path, timeout=.1)) as writer, writer:
            writer.execute('BEGIN IMMEDIATE')
            try:
                with self.assertRaises(sqlite3.OperationalError) as raised:
                    self.owner(self.envelope, timeout_seconds=.05)
            finally:
                writer.rollback()
        error = raised.exception
        proof = error._sdk_clean_budget_begin_refusal
        self.assertIs(type(proof), _CleanBudgetBeginRefusal)
        self.assertIs(proof.error, error)
        self.assertIs(proof.kernel, self.kernel)
        self.assertIs(proof.owner, self.owner)
        self.assertIs(proof.connection, self.kernel._connection)
        self.assertEqual(proof.execution_id, 'entry')
        self.assertIsNone(self.owner._pending)

    def test_real_outer_control_refusal_has_exact_pre_yield_proof(self):
        held, release = threading.Event(), threading.Event()
        def hold_control():
            with self.kernel._control_lock(None):
                held.set()
                release.wait(2)
        thread = threading.Thread(target=hold_control)
        thread.start()
        try:
            self.assertTrue(held.wait(1))
            with self.assertRaises(TimeoutError) as raised:
                self.owner(self.envelope, timeout_seconds=.05)
            error = raised.exception
            proof = error._sdk_clean_budget_begin_refusal
            self.assertIs(proof.error, error)
            self.assertIs(proof.owner, self.owner)
            self.assertIs(proof.kernel, self.kernel)
            self.assertIs(proof.connection, self.kernel._connection)
            self.assertIsNone(self.owner._pending)
        finally:
            release.set()
            thread.join(2)
        self.assertFalse(thread.is_alive())

    def test_unproven_body_error_does_not_gain_proof(self):
        error = sqlite3.OperationalError('database is locked')
        with patch.object(self.kernel, '_begin_budget_sample', side_effect=error):
            with self.assertRaises(sqlite3.OperationalError) as raised:
                self.owner(self.envelope, timeout_seconds=.05)
        self.assertIs(raised.exception, error)
        self.assertFalse(hasattr(error, '_sdk_clean_budget_begin_refusal'))

    def test_real_transaction_body_busy_does_not_gain_begin_proof(self):
        error = sqlite3.OperationalError('database is locked')
        with patch.object(self.kernel, '_get_row', side_effect=error):
            with self.assertRaises(sqlite3.OperationalError) as raised:
                self.owner(self.envelope, timeout_seconds=.05)
        self.assertIs(raised.exception, error)
        self.assertFalse(hasattr(error, '_sdk_clean_budget_begin_refusal'))
        self.assertIsNone(self.owner._pending)
        self.assertFalse(self.kernel._connection.in_transaction)

    def test_failure_after_real_marker_commit_remains_unconfirmed(self):
        error = sqlite3.OperationalError('database is locked')
        def failed_sample():
            raise error
        owner = _KernelBudgetCapture(self.kernel, 'entry', sample=failed_sample)
        with self.assertRaises(sqlite3.OperationalError) as raised:
            owner(self.envelope, timeout_seconds=.05)
        self.assertIs(raised.exception, error)
        self.assertFalse(hasattr(error, '_sdk_clean_budget_begin_refusal'))
        self.assertIsNotNone(owner._pending)
        self.assertIsNone(owner._pending[1])
        self.assertIs(error.budget_sample_owner, owner)
        self.assertEqual(error.budget_sample_token, owner._pending[0])
        self.expect_unresolved_cleanup = True

    def test_cleanup_error_cannot_inherit_begin_refusal(self):
        refusal = sqlite3.OperationalError('database is locked')
        cleanup = RuntimeError('cleanup failed')

        def masked(*args, _begin_failure, **kwargs):
            _begin_failure.append((refusal, self.kernel._connection))
            raise cleanup from refusal

        with patch.object(self.kernel, '_begin_budget_sample', side_effect=masked):
            with self.assertRaises(RuntimeError) as raised:
                self.owner(self.envelope, timeout_seconds=.05)
        self.assertIs(raised.exception, cleanup)
        self.assertFalse(hasattr(refusal, '_sdk_clean_budget_begin_refusal'))
        self.assertFalse(hasattr(cleanup, '_sdk_clean_budget_begin_refusal'))
