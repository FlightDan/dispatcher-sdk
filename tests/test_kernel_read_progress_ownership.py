import time
import unittest

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from tests.test_copied_legacy_terminal_readback import CopiedLegacyTerminalReadbackTests, make_result


class ReadProgressOwnershipTests(unittest.TestCase):
    def test_witness_swap_clears_handler_on_original_connection(self):
        fixture = CopiedLegacyTerminalReadbackTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel = fixture.kernel
        lease = fixture.claim('progress-owner')
        result = make_result(kernel, lease)
        fixture.complete(lease, result)
        other = SQLiteKernel(fixture.path)
        self.addCleanup(other.close)
        physical = kernel._connection

        class Proxy:
            def __getattr__(self, name):
                return getattr(physical, name)

            def execute(self, sql, *args):
                value = physical.execute(sql, *args)
                if sql.startswith('SELECT store_id,lease_json,result_json,budget_json,decision_json'):
                    kernel._connection = other._connection
                return value

        proxy = Proxy()
        kernel._connection = kernel._delivery_connection_owner = proxy
        try:
            with self.assertRaises(StorageIsolationError):
                kernel._read_copied_legacy_witness(lease, result, budget_envelope=None, timeout_seconds=.1)
            kernel._connection = proxy
            time.sleep(.15)
            for _ in range(100):
                physical.execute('SELECT watermark FROM kernel_clock').fetchone()
            self.assertFalse(physical.in_transaction)
        finally:
            physical.set_progress_handler(None, 0)
            kernel._connection = kernel._delivery_connection_owner = physical

    def test_swap_during_handler_setup_cannot_read_replacement(self):
        fixture = CopiedLegacyTerminalReadbackTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel = fixture.kernel
        lease = fixture.claim('progress-setup')
        result = make_result(kernel, lease)
        fixture.complete(lease, result)
        other = SQLiteKernel(fixture.path)
        self.addCleanup(other.close)
        physical = kernel._connection
        queries = []

        class Replacement:
            def __getattr__(self, name):
                return getattr(other._connection, name)

            def execute(self, sql, *args):
                queries.append(sql)
                return other._connection.execute(sql, *args)

        replacement = Replacement()

        class Proxy:
            def __getattr__(self, name):
                return getattr(physical, name)

            def set_progress_handler(self, callback, count):
                physical.set_progress_handler(callback, count)
                if callback is not None:
                    kernel._connection = replacement

        proxy = Proxy()
        kernel._connection = kernel._delivery_connection_owner = proxy
        try:
            with self.assertRaises(StorageIsolationError):
                kernel._read_copied_legacy_witness(lease, result, budget_envelope=None, timeout_seconds=.1)
            self.assertFalse(any('kernel_copied_legacy_witness' in query for query in queries))
            kernel._connection = proxy
            time.sleep(.15)
            for _ in range(100):
                physical.execute('SELECT watermark FROM kernel_clock').fetchone()
        finally:
            physical.set_progress_handler(None, 0)
            kernel._connection = kernel._delivery_connection_owner = physical

    def test_interrupted_install_removes_handler_and_preserves_interrupt(self):
        fixture = CopiedLegacyTerminalReadbackTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel = fixture.kernel
        lease = fixture.claim('install-interrupt')
        result = make_result(kernel, lease)
        fixture.complete(lease, result)
        physical = kernel._connection

        class Proxy:
            def __getattr__(self, name): return getattr(physical, name)
            def set_progress_handler(self, callback, count):
                physical.set_progress_handler(callback, count)
                if callback is not None:
                    raise KeyboardInterrupt('installed then interrupted')

        kernel._connection = kernel._delivery_connection_owner = Proxy()
        try:
            with self.assertRaisesRegex(KeyboardInterrupt, 'installed then interrupted'):
                kernel._read_copied_legacy_witness(lease, result, budget_envelope=None, timeout_seconds=.1)
            time.sleep(.15)
            for _ in range(100):
                physical.execute('SELECT watermark FROM kernel_clock').fetchone()
            self.assertIsNone(kernel._transaction_cleanup_unknown)
        finally:
            physical.set_progress_handler(None, 0)
            kernel._connection = kernel._delivery_connection_owner = physical

    def test_unconfirmed_clear_retains_handle_and_fences_kernel(self):
        from dispatcher_sdk.execution_kernel._sqlite_base import _UNKNOWN_KERNEL_TRANSACTIONS
        fixture = CopiedLegacyTerminalReadbackTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel = fixture.kernel
        lease = fixture.claim('clear-failure')
        result = make_result(kernel, lease)
        fixture.complete(lease, result)
        physical = kernel._connection

        class Proxy:
            def __getattr__(self, name): return getattr(physical, name)
            def set_progress_handler(self, callback, count):
                if callback is None:
                    raise RuntimeError('clear failed')
                physical.set_progress_handler(callback, count)

        proxy = Proxy()
        kernel._connection = kernel._delivery_connection_owner = proxy
        try:
            with self.assertRaisesRegex(RuntimeError, 'clear failed'):
                kernel._read_copied_legacy_witness(lease, result, budget_envelope=None, timeout_seconds=.1)
            self.assertIs(kernel._unknown_transaction_connection, proxy)
            self.assertIsNotNone(kernel._transaction_cleanup_unknown)
            with self.assertRaises(StorageIsolationError): kernel.current_time()
            with self.assertRaises(StorageIsolationError): kernel.close()
        finally:
            physical.set_progress_handler(None, 0)
            kernel._connection = kernel._delivery_connection_owner = physical
            kernel._transaction_cleanup_unknown = None
            _UNKNOWN_KERNEL_TRANSACTIONS.pop(id(kernel), None)

    def test_install_interrupt_and_clear_failure_preserves_interrupt_and_fences(self):
        from dispatcher_sdk.execution_kernel._sqlite_base import _UNKNOWN_KERNEL_TRANSACTIONS
        fixture = CopiedLegacyTerminalReadbackTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel = fixture.kernel
        lease = fixture.claim('install-and-clear-failure')
        result = make_result(kernel, lease)
        fixture.complete(lease, result)
        physical = kernel._connection

        class Proxy:
            def __getattr__(self, name): return getattr(physical, name)
            def set_progress_handler(self, callback, count):
                if callback is None:
                    raise RuntimeError('clear failed')
                physical.set_progress_handler(callback, count)
                raise KeyboardInterrupt('install interrupted')

        proxy = Proxy()
        kernel._connection = kernel._delivery_connection_owner = proxy
        try:
            with self.assertRaisesRegex(KeyboardInterrupt, 'install interrupted') as caught:
                kernel._read_copied_legacy_witness(lease, result, budget_envelope=None, timeout_seconds=.1)
            self.assertIsInstance(caught.exception.__cause__, RuntimeError)
            self.assertIs(kernel._unknown_transaction_connection, proxy)
            with self.assertRaises(StorageIsolationError): kernel.close()
        finally:
            physical.set_progress_handler(None, 0)
            kernel._connection = kernel._delivery_connection_owner = physical
            kernel._transaction_cleanup_unknown = None
            _UNKNOWN_KERNEL_TRANSACTIONS.pop(id(kernel), None)

    def test_clear_swap_fences_both_connections_and_does_not_return_result(self):
        from dispatcher_sdk.execution_kernel._sqlite_base import _UNKNOWN_KERNEL_TRANSACTIONS
        fixture = CopiedLegacyTerminalReadbackTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        kernel = fixture.kernel
        other = SQLiteKernel(fixture.path)
        self.addCleanup(other.close)
        physical = kernel._connection

        class Proxy:
            def __getattr__(self, name): return getattr(physical, name)
            def set_progress_handler(self, callback, count):
                physical.set_progress_handler(callback, count)
                if callback is None:
                    kernel._connection = other._connection

        proxy = Proxy()
        kernel._connection = proxy
        try:
            with self.assertRaisesRegex(StorageIsolationError, 'result unknown'):
                kernel._list_completion_intents(timeout_seconds=1)
            self.assertEqual(kernel._unknown_progress_connections, (proxy, proxy, other._connection))
            kernel._connection = physical
            with self.assertRaises(StorageIsolationError): kernel.current_time()
            with self.assertRaises(StorageIsolationError): kernel.close()
        finally:
            kernel._connection = physical
            kernel._transaction_cleanup_unknown = None
            _UNKNOWN_KERNEL_TRANSACTIONS.pop(id(kernel), None)
