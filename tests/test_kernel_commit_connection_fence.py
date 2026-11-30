import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_base import _UNKNOWN_KERNEL_TRANSACTIONS
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError


class CommitConnectionFenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.kernel = SQLiteKernel(Path(self.tmp.name) / 'first')
        self.other = SQLiteKernel(Path(self.tmp.name) / 'second')
        self.physical = self.kernel._connection
        self.addCleanup(self.cleanup_handles)

    def cleanup_handles(self):
        if self.physical.in_transaction:
            self.physical.rollback()
        self.kernel._connection = self.physical
        self.kernel._commit_connection_unknown = None
        _UNKNOWN_KERNEL_TRANSACTIONS.pop(id(self.kernel), None)
        self.kernel.close()
        self.other.close()

    def proxy(self, interrupt=False):
        kernel, physical, other = self.kernel, self.physical, self.other
        class CommitSwap:
            def __getattr__(self, name): return getattr(physical, name)
            def commit(self):
                physical.commit()
                kernel._connection = other._connection
                if interrupt:
                    raise KeyboardInterrupt('commit interrupted')
        proxy = CommitSwap()
        kernel._connection = proxy
        return proxy

    def assert_fenced(self, proxy):
        self.assertIs(self.kernel._commit_connection_unknown[0], proxy)
        self.assertIs(self.kernel._commit_connection_unknown[-1], self.other._connection)
        self.assertFalse(self.physical.in_transaction)
        self.assertIsNone(self.kernel._transaction_cleanup_unknown)
        with self.assertRaises(StorageIsolationError): self.kernel.current_time()
        with self.assertRaises(StorageIsolationError): self.kernel.close()
        self.kernel._connection = self.physical
        with self.assertRaises(StorageIsolationError): self.kernel.close()

    def test_normal_commit_swap_is_committed_but_fenced(self):
        proxy = self.proxy()
        with self.assertRaisesRegex(StorageIsolationError, 'outcome may be committed'):
            with self.kernel._transaction(timeout_seconds=1) as (connection, _):
                connection.execute('UPDATE kernel_clock SET watermark=watermark+1')
        self.assert_fenced(proxy)

    def test_cleanup_clock_commit_swap_preserves_original_exception(self):
        proxy = self.proxy()
        with self.assertRaisesRegex(ValueError, 'original operation'):
            with self.kernel._transaction(timeout_seconds=1):
                raise ValueError('original operation')
        self.assert_fenced(proxy)

    def test_interrupted_commit_preserves_interrupt_and_fences(self):
        proxy = self.proxy(interrupt=True)
        with self.assertRaisesRegex(KeyboardInterrupt, 'commit interrupted'):
            with self.kernel._transaction(timeout_seconds=1):
                pass
        self.assert_fenced(proxy)

    def test_cleanup_commit_preserves_original_interrupt(self):
        proxy = self.proxy(interrupt=True)
        with self.assertRaisesRegex(KeyboardInterrupt, 'original interrupt'):
            with self.kernel._transaction(timeout_seconds=1):
                raise KeyboardInterrupt('original interrupt')
        self.assert_fenced(proxy)
