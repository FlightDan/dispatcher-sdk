"""Writer reservation is non-mutating and retains uncertain physical ownership."""
import contextlib
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk import storage_connection
from dispatcher_sdk.execution_kernel import completion_clock
from dispatcher_sdk.execution_kernel.completion_clock import capture_completion_time
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class CompletionReservationLifetimeTests(unittest.TestCase):
    def test_no_create_and_mutation_denied_after_reservation(self):
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / 'absent.sqlite3'
            with self.assertRaises(sqlite3.OperationalError):
                storage_connection._connect_reservation(missing)
            self.assertFalse(missing.exists())
            path = Path(directory) / 'present.sqlite3'
            with contextlib.closing(sqlite3.connect(path)) as connection, connection:
                connection.execute('CREATE TABLE example(value)')
            connection = storage_connection._connect_reservation(path)
            try:
                connection.execute('BEGIN IMMEDIATE')
                connection.execute('PRAGMA query_only=ON')
                with self.assertRaises(sqlite3.OperationalError):
                    connection.execute('INSERT INTO example VALUES (1)')
                connection.rollback()
                self.assertEqual(0, connection.execute('SELECT count(*) FROM example').fetchone()[0])
            finally:
                connection.close()

    def test_interrupted_close_retains_actual_writer_lock_until_reader_drained(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel.sqlite3'
            kernel = SQLiteKernel(path)
            command = ExecutionCommandV2('original', 'original', 'run', 'run',
                None, 'work', 1, RetryPolicy(), 10, {})
            context = None
            readers = []
            physical_close = storage_connection._ParticipatingConnection.close
            factory = completion_clock._connect_reservation
            try:
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                def opened(*args, **kwargs):
                    connection = factory(*args, **kwargs)
                    readers.append(connection)
                    return connection
                def failed_close(connection):
                    if connection in readers:
                        raise OSError('injected physical close failure')
                    return physical_close(connection)
                with patch.object(completion_clock, '_connect_reservation', side_effect=opened), \
                        patch.object(storage_connection._ParticipatingConnection, 'close', failed_close):
                    with self.assertRaisesRegex(OSError, 'injected physical close failure'):
                        capture_completion_time(context)
                    self.assertEqual(1, len(readers))
                    self.assertTrue(context._completion_readers_pending())
                    self.assertTrue(readers[0].in_transaction)
                    with contextlib.closing(sqlite3.connect(path, timeout=0, isolation_level=None)) as competitor, competitor:
                        with self.assertRaises(sqlite3.OperationalError):
                            competitor.execute('BEGIN IMMEDIATE')
                context._drain_completion_readers(time.monotonic() + 1)
                self.assertFalse(context._completion_readers_pending())
                with contextlib.closing(sqlite3.connect(path, timeout=0, isolation_level=None)) as competitor, competitor:
                    competitor.execute('BEGIN IMMEDIATE')
                    competitor.rollback()
            finally:
                if context is not None:
                    context.close()
                kernel.close()
