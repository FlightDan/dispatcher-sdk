"""Transactions retain the physical connection that began them."""
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_base import _UNKNOWN_KERNEL_TRANSACTIONS
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from tests.test_copied_legacy_terminal_readback import make_result
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy


class TransactionConnectionOwnershipTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'kernel'
        self.kernel = SQLiteKernel(self.path)
        self.addCleanup(self.kernel.close)
        self.other = SQLiteKernel(self.path)
        self.addCleanup(self.other.close)

    def test_read_snapshot_swap_rejects_and_rolls_back_original_handle(self):
        kernel, physical = self.kernel, self.kernel._connection
        try:
            with self.assertRaisesRegex(StorageIsolationError, 'snapshot connection changed'):
                with kernel._control_lock(1):
                    with kernel._read_snapshot() as connection:
                        connection.execute('SELECT watermark FROM kernel_clock').fetchone()
                        kernel._connection = self.other._connection
        finally:
            kernel._connection = physical
        self.assertFalse(physical.in_transaction)
        self.assertIsNone(kernel._transaction_cleanup_unknown)
        with kernel._control_lock(1):
            with kernel._read_snapshot() as connection:
                self.assertIsNotNone(connection.execute('SELECT watermark FROM kernel_clock').fetchone())

    def test_read_snapshot_rollback_failure_retains_original_handle(self):
        kernel, physical = self.kernel, self.kernel._connection
        class BrokenRollback:
            def __getattr__(self, name): return getattr(physical, name)
            def rollback(self): raise RuntimeError('injected snapshot rollback failure')
        proxy = BrokenRollback()
        kernel._connection = proxy
        try:
            with self.assertRaises(StorageIsolationError):
                with kernel._control_lock(1):
                    with kernel._read_snapshot():
                        kernel._connection = self.other._connection
            self.assertIs(kernel._unknown_transaction_connection, proxy)
            self.assertIsNotNone(kernel._transaction_cleanup_unknown)
            self.assertTrue(physical.in_transaction)
            with self.assertRaises(StorageIsolationError):
                kernel.current_time()
        finally:
            physical.rollback()
            kernel._connection = physical
            kernel._transaction_cleanup_unknown = None
            _UNKNOWN_KERNEL_TRANSACTIONS.pop(id(kernel), None)

    def test_read_snapshot_preserves_interrupt_while_cleaning_original(self):
        kernel, physical = self.kernel, self.kernel._connection
        try:
            with self.assertRaisesRegex(KeyboardInterrupt, 'original interrupt'):
                with kernel._control_lock(1):
                    with kernel._read_snapshot():
                        kernel._connection = self.other._connection
                        raise KeyboardInterrupt('original interrupt')
        finally:
            kernel._connection = physical
        self.assertFalse(physical.in_transaction)

    def test_swap_during_transaction_rolls_back_original_and_restores_timeout(self):
        kernel = self.kernel
        physical = kernel._connection
        with kernel._busy_timeout_access(physical):
            before = physical.execute('PRAGMA busy_timeout').fetchone()[0]
        try:
            with self.assertRaisesRegex(StorageIsolationError, 'connection changed'):
                with kernel._transaction(timeout_seconds=1) as (connection, _):
                    connection.execute('UPDATE kernel_clock SET watermark=watermark+1')
                    kernel._connection = self.other._connection
        finally:
            kernel._connection = physical
        self.assertFalse(physical.in_transaction)
        with kernel._busy_timeout_access(physical):
            self.assertEqual(physical.execute('PRAGMA busy_timeout').fetchone()[0], before)
        self.assertIsNone(kernel._transaction_cleanup_unknown)
        with kernel._transaction(timeout_seconds=1):
            pass

    def test_failed_cleanup_retains_exact_swapped_out_connection(self):
        kernel = self.kernel
        physical = kernel._connection
        class BrokenCleanup:
            def __getattr__(self, name): return getattr(physical, name)
            def commit(self): raise RuntimeError('injected cleanup commit failure')
            def rollback(self): raise RuntimeError('injected cleanup rollback failure')
        proxy = BrokenCleanup()
        kernel._connection = proxy
        try:
            with self.assertRaises(RuntimeError):
                with kernel._transaction(timeout_seconds=1):
                    kernel._connection = self.other._connection
            self.assertIs(kernel._unknown_transaction_connection, proxy)
            self.assertIsNotNone(kernel._transaction_cleanup_unknown)
            self.assertTrue(physical.in_transaction)
            with self.assertRaises(StorageIsolationError):
                kernel.current_time()
        finally:
            # This fixture knows the physical handle and explicitly resolves it.
            physical.rollback()
            kernel._connection = physical
            kernel._transaction_cleanup_unknown = None
            _UNKNOWN_KERNEL_TRANSACTIONS.pop(id(kernel), None)

    def test_copied_witness_swap_rolls_back_exact_result_and_witness(self):
        kernel = self.kernel
        kernel.submit(ExecutionCommandV2('job','key','registry','corr',None,'work',1,RetryPolicy(),30,{}))
        lease = kernel.claim_and_start('owner', execution_id='job')
        result = make_result(kernel, lease)
        physical = kernel._connection
        original = kernel._write_copied_legacy_witness
        from unittest.mock import patch
        def swap(*args):
            value = original(*args)
            kernel._connection = self.other._connection
            return value
        try:
            with patch.object(kernel, '_write_copied_legacy_witness', side_effect=swap):
                with self.assertRaises(StorageIsolationError):
                    kernel._complete_copied_legacy_result(lease, result, budget_envelope=None, timeout_seconds=2)
        finally:
            kernel._connection = physical
        self.assertFalse(physical.in_transaction)
        self.assertEqual(self.other.get('job').state, 'running')
        self.assertIsNone(kernel._read_copied_legacy_witness(lease, result, budget_envelope=None, timeout_seconds=2))
        self.assertEqual(kernel._complete_copied_legacy_result(lease, result, budget_envelope=None,
                                                              timeout_seconds=2).state, 'succeeded')
