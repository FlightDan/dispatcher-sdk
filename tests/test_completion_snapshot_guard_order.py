"""A reader snapshot does not order later guarded budget observations."""

import os
from pathlib import Path
import threading
import sqlite3
import unittest
from unittest.mock import patch

from dispatcher_sdk._inspection import InspectionBudgetExceeded
from dispatcher_sdk.execution_kernel import completion_clock
from dispatcher_sdk.execution_kernel.budget import sample_clock
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import _TransactionAdmissionDeadlineExceeded
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from tests._acceptance_evidence import retained_directory
from types import SimpleNamespace


_RETAINED = []


class CompletionSnapshotGuardOrderTests(unittest.TestCase):
    def test_snapshot_cannot_observe_guard_committed_after_its_first_read(self):
        for run_attempt in range(3):
            root = retained_directory('sdk-completion-snapshot-order-')
            state = {'root': root, 'errors': [], 'token': None,
                     'kernel_construction_attempted': False, 'reader_start_attempted': False,
                     'guard_attempted': False}
            _RETAINED.append(state)
            snapshot_ready, release, entered = threading.Event(), threading.Event(), threading.Event()
            command = ExecutionCommandV2('snapshot-order', 'snapshot-order', 'clock-order',
                                         'clock-order', None, 'work', 1, RetryPolicy(), 10, {})
            kernel = reader = None
            actual_read_floor = completion_clock._read_floor
            outcomes = []

            def read_floor(connection, actual_lease, budget, **options):
                # This real read fixes SQLite's snapshot before another connection
                # commits a sampling guard.  No SDK tables are modified here.
                connection.execute('SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()
                snapshot_ready.set()
                if not release.wait(.08):
                    raise TimeoutError('snapshot observation gate timed out')
                return actual_read_floor(connection, actual_lease, budget, **options)

            def read_completion():
                entered.set()
                try:
                    outcomes.append(completion_clock._capture_completion_observation(context))
                except BaseException as error:
                    state['errors'].append(error)

            primary = None
            try:
                state['kernel_construction_attempted'] = True
                kernel = SQLiteKernel(Path(root) / 'kernel.sqlite3')
                state['kernel'] = kernel
                kernel.submit(command)
                lease = kernel.claim_and_start('snapshot-owner', execution_id=command.execution_id)
                envelope = kernel.prepare_execution_budget(lease, timeout_seconds=2).enter_handler(
                    10, origin_id='execution:snapshot-order')
                envelope = kernel.confirm_handler_entry(lease, envelope, timeout_seconds=2)
                context = SimpleNamespace(_kernel=kernel, lease=lease, _budget_envelope=envelope)
                reader = threading.Thread(target=read_completion, name='snapshot-order-reader', daemon=True)
                state['reader'] = reader
                with patch.object(completion_clock, '_read_floor', new=read_floor):
                    state['reader_start_attempted'] = True
                    reader.start()
                    self.assertTrue(snapshot_ready.wait(5 if os.name == 'nt' else 1))
                    # The completion reader now fences writers with BEGIN IMMEDIATE.
                    # A later sampler must be refused while this snapshot is held.
                    try:
                        with self.assertRaises(sqlite3.OperationalError):
                            kernel._begin_budget_sample(command.execution_id, timeout_seconds=.03)
                    except _TransactionAdmissionDeadlineExceeded:
                        if run_attempt < 2:
                            continue
                        raise
                    self.assertEqual([], kernel._connection.execute(
                        'SELECT token FROM kernel_budget_samples WHERE execution_id=?',
                        (command.execution_id,)).fetchall())
                    # Controlled forward wall value demonstrates a possible later
                    # observation, not a second independently committed sample.
                    advanced = envelope.recheckpoint(sample=sample_clock(
                        wall_time=envelope.checkpoint.wall_at + 100))
                    state['advanced'] = advanced
                    release.set()
                    reader.join(5 if os.name == 'nt' else 1)
                    self.assertFalse(reader.is_alive())
                    if (run_attempt < 2 and len(state['errors']) == 1
                            and isinstance(state['errors'][0], InspectionBudgetExceeded)):
                        continue
                    self.assertEqual(state['errors'], [])
                    self.assertEqual(len(outcomes), 1)
                    self.assertLess(outcomes[0].completed_at, advanced.checkpoint.wall_at)
                    state['guard_attempted'] = True
                    token = kernel._begin_budget_sample(command.execution_id, timeout_seconds=2)
                    state['token'] = token
                    self.assertEqual(kernel._connection.execute(
                        'SELECT token FROM kernel_budget_samples WHERE execution_id=?',
                        (command.execution_id,)).fetchone()[0], token)
                    return
            except BaseException as error:
                primary = error
                state['primary'] = error
                raise
            finally:
                cleanup_errors = state['cleanup_errors'] = []
                def attempt(operation):
                    try:
                        return operation()
                    except BaseException as error:
                        cleanup_errors.append(error)
                        return None
                attempt(release.set)
                ident = attempt(lambda: reader.ident) if reader is not None else None
                if ident is not None:
                    attempt(lambda: reader.join(5 if os.name == 'nt' else 1))
                alive = attempt(reader.is_alive) if ident is not None else None
                reader_confirmed = (not state['reader_start_attempted'] or
                                    entered.is_set() and ident is not None and alive is False)
                if state['token'] is not None and reader_confirmed:
                    # A guard lacking a captured fact is deliberately retained;
                    # never invent a sample simply to clear it during cleanup.
                    if 'advanced' in state:
                        result = attempt(lambda: kernel._finish_budget_sample(
                            state['token'], command.execution_id, state['advanced'], timeout_seconds=2))
                        if result is not None:
                            state['token'] = None
                            state['guard_attempted'] = False
                if kernel is not None and reader_confirmed and not state['guard_attempted']:
                    attempt(kernel.close)
                interrupts = [error for error in cleanup_errors if not isinstance(error, Exception)]
                if interrupts and (primary is None or isinstance(primary, Exception)):
                    selected = interrupts[0]
                    state['interrupt_context'], state['interrupt_cause'] = selected.__context__, selected.__cause__
                    raise selected.with_traceback(selected.__traceback__)
                if primary is None and cleanup_errors:
                    raise cleanup_errors[0].with_traceback(cleanup_errors[0].__traceback__)
                if primary is None and (not reader_confirmed or state['guard_attempted']):
                    self.fail('snapshot reader or guard remains unconfirmed; owner retained')


if __name__ == '__main__':
    unittest.main()
