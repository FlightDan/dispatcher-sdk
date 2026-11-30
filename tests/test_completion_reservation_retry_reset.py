"""A rolled-back reservation must be reusable within its original window."""
import contextlib

from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel import completion_clock
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class CompletionReservationRetryResetTests(unittest.TestCase):
    def test_interrupt_during_query_only_reset_preserves_interrupt_and_closes(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3')
            context = None
            physical = []
            interrupt = KeyboardInterrupt('interrupted query_only reset')
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                factory = completion_clock._connect_reservation

                class ResetInterrupt:
                    def __init__(self, connection):
                        self.connection = connection

                    def __getattr__(self, name):
                        return getattr(self.connection, name)

                    def execute(self, sql, *args, **kwargs):
                        if sql == 'PRAGMA query_only=OFF':
                            raise interrupt
                        return self.connection.execute(sql, *args, **kwargs)

                def open_wrapped(*args, **kwargs):
                    connection = factory(*args, **kwargs)
                    physical.append(connection)
                    return ResetInterrupt(connection)

                def refuse(*_args, **_kwargs):
                    raise BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')

                with patch.object(completion_clock, '_connect_reservation', side_effect=open_wrapped), \
                        patch.object(completion_clock, '_read_floor', side_effect=refuse):
                    try:
                        completion_clock.capture_completion_time(context, timeout_seconds=.1)
                    except BaseException as error:
                        caught = error
                    else:
                        self.fail('reset interruption did not propagate')
                self.assertEqual(1, len(physical))
                self.assertFalse(context._completion_readers_pending())
                with self.assertRaises(sqlite3.ProgrammingError):
                    physical[0].execute('SELECT 1')
                with contextlib.closing(sqlite3.connect(kernel.db_path, timeout=0, isolation_level=None)) as competitor, competitor:
                    competitor.execute('BEGIN IMMEDIATE')
                    competitor.rollback()
                self.assertIs(caught, interrupt)
            finally:
                if context is not None:
                    context.close()
                kernel.close()

    def test_retry_after_external_rollback_resets_query_only(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3')
            context = None
            try:
                command = ExecutionCommandV2('original', 'original', 'run', 'run',
                    None, 'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='original')
                envelope = kernel.prepare_execution_budget(lease).enter_handler(
                    10, origin_id='execution:original')
                envelope = kernel.confirm_handler_entry(lease, envelope)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                         budget_envelope=envelope)
                read_floor = completion_clock._read_floor
                sample_clock = completion_clock.sample_clock
                events = []
                samples = []

                def observe_sample(*args, **kwargs):
                    sample = sample_clock(*args, **kwargs)
                    samples.append(sample)
                    return sample

                def read_after_rollback(connection, *args, **kwargs):
                    events.append((connection.in_transaction,
                                   connection.execute('PRAGMA query_only').fetchone()[0]))
                    if len(events) == 1:
                        connection.rollback()
                        self.assertFalse(connection.in_transaction)
                        self.assertEqual(1, connection.execute('PRAGMA query_only').fetchone()[0])
                        raise BudgetClockUnknownError('budget_clock_sample_unresolved:sampling')
                    return read_floor(connection, *args, **kwargs)

                began = time.monotonic()
                with patch.object(completion_clock, '_read_floor', side_effect=read_after_rollback), \
                        patch.object(completion_clock, 'sample_clock', side_effect=observe_sample):
                    try:
                        completed = completion_clock.capture_completion_time(context, timeout_seconds=.1)
                    except sqlite3.OperationalError as error:
                        self.assertEqual(sqlite3.SQLITE_READONLY, error.sqlite_errorcode)
                        self.fail(f'retry left query_only enabled: {error}')
                self.assertLess(time.monotonic() - began, .3)
                self.assertEqual([(True, 1), (True, 1)], events)
                self.assertEqual(1, len(samples), 'the original return sample must not be replaced')
                self.assertGreaterEqual(completed, samples[0].wall_at)
            finally:
                if context is not None:
                    context.close()
                kernel.close()


if __name__ == '__main__':
    unittest.main()
