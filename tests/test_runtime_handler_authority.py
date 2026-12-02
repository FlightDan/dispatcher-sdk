"""Managed-delivery worker receipts and Kernel cancellation ordering.

Ownership-specific fixtures explicitly enable delivery; legacy close is covered
by test_runtime_observation_cleanup without this opt-in.
"""
import contextlib

import json
import gc
import os
import weakref
from contextlib import nullcontext
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel, SQLiteKernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel import _sqlite_base as sqlite_base
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.maintenance import maintenance_lease, MaintenanceBusyError

_RETAINED = []


def handler(payload, context):
    return payload


class HandlerAuthorityTests(unittest.TestCase):
    def test_failed_commit_and_rollback_do_not_attest_uncommitted_rows(self):
        root = tempfile.mkdtemp(prefix='sdk-handler-authority-uncommitted-')
        path = Path(root) / 'kernel.db'
        runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
        connection = runtime.kernel._connection
        complete = runtime.kernel._complete_owned_handler_result
        commit, rollback = connection.commit, connection.rollback
        observations = []
        def failed_commit(*args, **kwargs):
            # Managed delivery reads from this connection too. Only the
            # handler's own completion transaction receives the faults.
            completion_thread = threading.current_thread()
            commit_error = OSError('injected commit failure')
            rollback_error = OSError('injected rollback failure')
            def broken_commit():
                if threading.current_thread() is completion_thread:
                    raise commit_error
                return commit()
            def broken_rollback():
                if threading.current_thread() is completion_thread:
                    raise rollback_error
                return rollback()
            with patch.object(connection, 'commit', new=broken_commit), \
                    patch.object(connection, 'rollback', new=broken_rollback):
                try:
                    complete(*args, **kwargs)
                except OSError as error:
                    self.assertIs(error, commit_error)
                    self.assertIs(error.__cause__, rollback_error)
                    lease, result = args[1:3]
                    visible_on_owner = connection.in_transaction
                    with self.assertRaises(StorageIsolationError):
                        runtime.kernel._owned_handler_result_committed(lease, result)
                    with self.assertRaises(StorageIsolationError):
                        runtime.kernel.pending_recoveries()
                    with self.assertRaises(StorageIsolationError):
                        runtime.kernel.close()
                    self.assertIs(sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(runtime.kernel)], runtime.kernel)
                    attested = False
                    with contextlib.closing(sqlite3.connect(path)) as independent, independent:
                        outside = independent.execute(
                            'SELECT execution_id FROM kernel_completion_authority').fetchall()
                    observations.append((visible_on_owner, attested, outside))
                else:
                    observations.append(('unexpected_commit',))
            # The test controls the connection and confirms rollback before
            # removing its retained owner; production does not auto-retry it.
            connection.rollback()
            self.assertFalse(connection.in_transaction)
            runtime.kernel._transaction_cleanup_unknown = None
            del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(runtime.kernel)]
            raise OSError('original commit acknowledgement failed')
        try:
            command = runtime.command('work', execution_id='x', idempotency_key='x',
                correlation_id='x', timeout_seconds=5, payload={'actual': 'result'})
            runtime.submit(command)
            with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=failed_commit):
                runtime.run_once(execution_id='x')
            self.assertEqual(observations, [(True, False, [])])
        finally:
            runtime.close()

    def test_setup_rollback_failure_retains_connection_and_fences_reads(self):
        with tempfile.TemporaryDirectory() as root:
            kernel = SQLiteKernel(Path(root) / 'kernel.db')
            connection = kernel._connection
            execute = connection.execute
            setup_error = OSError('setup failed')
            rollback_error = OSError('rollback failed')
            def fail_savepoint(sql, *args):
                if sql == 'SAVEPOINT kernel_operation':
                    raise setup_error
                return execute(sql, *args)
            try:
                with patch.object(connection, 'execute', side_effect=fail_savepoint), \
                     patch.object(connection, 'rollback', side_effect=rollback_error):
                    with self.assertRaises(OSError) as caught:
                        with kernel._transaction():
                            self.fail('setup unexpectedly succeeded')
                    self.assertIs(caught.exception, setup_error)
                    self.assertIs(caught.exception.__cause__, rollback_error)
                    self.assertIs(sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)], kernel)
                    with self.assertRaises(StorageIsolationError):
                        kernel.events_since(0)
                    with self.assertRaises(StorageIsolationError):
                        kernel.close()
                connection.rollback()
                self.assertFalse(connection.in_transaction)
                kernel._transaction_cleanup_unknown = None
                del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)]
            finally:
                if kernel._transaction_cleanup_unknown is None:
                    kernel.close()

    def test_nested_transaction_rejection_preserves_outer_atomicity(self):
        with tempfile.TemporaryDirectory() as root:
            kernel = SQLiteKernel(Path(root) / 'kernel.db')
            try:
                with kernel._transaction() as (connection, _):
                    connection.execute('UPDATE kernel_clock SET watermark=watermark+1 WHERE singleton=1')
                    expected = connection.execute('SELECT watermark FROM kernel_clock').fetchone()[0]
                    with self.assertRaises(StorageIsolationError):
                        with kernel._transaction():
                            self.fail('nested transaction admitted')
                    self.assertTrue(connection.in_transaction)
                self.assertEqual(kernel._connection.execute('SELECT watermark FROM kernel_clock').fetchone()[0], expected)
            finally:
                kernel.close()

    def test_failed_snapshot_rollback_fences_stale_reader(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'kernel.db'
            kernel = SQLiteKernel(path)
            connection = kernel._connection
            kernel.register_run_control('run', max_claims=2, deadline_at=9999999999)
            failure = OSError('injected read rollback failure')
            try:
                with patch.object(connection, 'rollback', side_effect=failure):
                    with self.assertRaises(OSError) as caught:
                        kernel.get_run_control('run')
                    self.assertIs(caught.exception, failure)
                    with contextlib.closing(sqlite3.connect(path)) as independent, independent:
                        independent.execute("UPDATE kernel_run_controls SET max_claims=3 WHERE run_id='run'")
                    self.assertEqual(connection.execute("SELECT max_claims FROM kernel_run_controls WHERE run_id='run'").fetchone()[0], 2)
                    with self.assertRaises(StorageIsolationError):
                        kernel.get_run_control('run')
                    with self.assertRaises(StorageIsolationError):
                        kernel.close()
                    self.assertIs(sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)], kernel)
                connection.rollback()
                self.assertFalse(connection.in_transaction)
                kernel._transaction_cleanup_unknown = None
                del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)]
                self.assertEqual(kernel.get_run_control('run')['max_claims'], 3)
            finally:
                if kernel._transaction_cleanup_unknown is None:
                    kernel.close()

    def test_snapshot_cleanup_interrupt_retains_body_failure(self):
        with tempfile.TemporaryDirectory() as root:
            kernel = SQLiteKernel(Path(root) / 'kernel.db')
            connection = kernel._connection
            body_error = OSError('snapshot body failed')
            interrupt = KeyboardInterrupt('rollback interrupted')
            try:
                with patch.object(kernel, '_run_control_snapshot', side_effect=body_error), \
                     patch.object(connection, 'rollback', side_effect=interrupt):
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        kernel.get_run_control('run')
                    self.assertIs(caught.exception, interrupt)
                    self.assertIs(caught.exception.__cause__, body_error)
                    self.assertIs(sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)], kernel)
                connection.rollback()
                kernel._transaction_cleanup_unknown = None
                del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)]
            finally:
                if kernel._transaction_cleanup_unknown is None:
                    kernel.close()

    def test_interrupted_savepoint_cleanup_outranks_both_ordinary_errors(self):
        with tempfile.TemporaryDirectory() as root:
            kernel = SQLiteKernel(Path(root) / 'kernel.db')
            connection = kernel._connection
            execute = connection.execute
            original, interrupt, rollback = OSError('body'), KeyboardInterrupt('cleanup'), OSError('rollback')
            cleanup_started = [False]
            def fail_cleanup(sql, *args):
                if cleanup_started[0] and sql.startswith('SELECT watermark FROM kernel_clock'):
                    raise interrupt
                return execute(sql, *args)
            try:
                with patch.object(connection, 'execute', side_effect=fail_cleanup), \
                     patch.object(connection, 'rollback', side_effect=rollback):
                    with self.assertRaises(KeyboardInterrupt) as caught:
                        with kernel._transaction():
                            cleanup_started[0] = True
                            raise original
                    self.assertIs(caught.exception, interrupt)
                    self.assertIs(caught.exception.__cause__, original)
                    self.assertEqual(kernel._transaction_cleanup_unknown, (original, interrupt, rollback))
                connection.rollback()
                kernel._transaction_cleanup_unknown = None
                del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)]
            finally:
                if kernel._transaction_cleanup_unknown is None:
                    kernel.close()

    def test_unknown_transaction_survives_gc_and_blocks_maintenance(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'kernel.db'
            kernel = SQLiteKernel(path)
            connection = kernel._connection
            with patch.object(connection, 'commit', side_effect=OSError('commit')), \
                 patch.object(connection, 'rollback', side_effect=OSError('rollback')):
                with self.assertRaises(OSError):
                    with kernel._transaction():
                        pass
            key = id(kernel)
            ref = weakref.ref(kernel)
            del connection, kernel
            gc.collect()
            self.assertIs(ref(), sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[key])
            with self.assertRaises(MaintenanceBusyError):
                with maintenance_lease(path, 'test', 'exclusive'):
                    self.fail('uncertain participant was released')
            retained = sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[key]
            retained._connection.rollback()
            retained._transaction_cleanup_unknown = None
            del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[key]
            retained.close()
            with maintenance_lease(path, 'test', 'exclusive'):
                pass

    def test_close_rechecks_taint_after_waiting_for_lock(self):
        with tempfile.TemporaryDirectory() as root:
            kernel = SQLiteKernel(Path(root) / 'kernel.db')
            started, errors = threading.Event(), []
            def close():
                try:
                    kernel.close()
                except BaseException as error:
                    errors.append(error)
            def drained(_deadline):
                started.set()
                return False
            with patch.object(kernel, '_drain_budget_samples', side_effect=drained):
                with kernel._lock:
                    worker = threading.Thread(target=close)
                    worker.start()
                    self.assertTrue(started.wait(1))
                    kernel._retain_transaction_cleanup(OSError('uncertain'))
                worker.join(2)
                self.assertFalse(worker.is_alive())
                self.assertEqual(len(errors), 1)
                self.assertIsInstance(errors[0], StorageIsolationError)
                self.assertFalse(kernel._connection_closed)
            kernel._transaction_cleanup_unknown = None
            del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)]
            kernel.close()

    def test_snapshot_does_not_cleanup_a_nested_unknown_owner(self):
        with tempfile.TemporaryDirectory() as root:
            kernel = SQLiteKernel(Path(root) / 'kernel.db')
            connection = kernel._connection
            try:
                with self.assertRaises(StorageIsolationError):
                    with kernel._read_lock():
                        with kernel._read_snapshot():
                            kernel._retain_transaction_cleanup(OSError('inner cleanup unknown'))
                self.assertTrue(connection.in_transaction)
                self.assertIs(sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)], kernel)
                with self.assertRaises(StorageIsolationError):
                    kernel.events_since(0)
                connection.rollback()
                kernel._transaction_cleanup_unknown = None
                del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)]
            finally:
                if kernel._transaction_cleanup_unknown is None:
                    kernel.close()

    def test_snapshot_taint_preserves_active_interrupt(self):
        with tempfile.TemporaryDirectory() as root:
            kernel = SQLiteKernel(Path(root) / 'kernel.db')
            interrupt = KeyboardInterrupt('original interruption')
            try:
                with self.assertRaises(KeyboardInterrupt) as caught:
                    with kernel._read_lock():
                        with kernel._read_snapshot():
                            kernel._retain_transaction_cleanup(OSError('inner unknown'))
                            raise interrupt
                self.assertIs(caught.exception, interrupt)
                self.assertIs(sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)], kernel)
                self.assertTrue(kernel._connection.in_transaction)
                kernel._connection.rollback()
                kernel._transaction_cleanup_unknown = None
                del sqlite_base._UNKNOWN_KERNEL_TRANSACTIONS[id(kernel)]
            finally:
                if kernel._transaction_cleanup_unknown is None:
                    kernel.close()

    def test_ambiguous_commit_ack_is_resolved_from_exact_kernel_receipt(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'kernel.db'
            runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
            complete = runtime.kernel._complete_owned_handler_result
            calls = []
            def lost_ack(*args, **kwargs):
                completed = complete(*args, **kwargs)
                calls.append(completed.result.to_dict())
                raise OSError('injected lost commit acknowledgement')
            try:
                command = runtime.command('work', execution_id='x', idempotency_key='x',
                    correlation_id='x', timeout_seconds=5, payload={'actual': 'result'})
                runtime.submit(command)
                with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=lost_ack):
                    result = runtime.run_once(execution_id='x')
                self.assertEqual(len(calls), 1)
                self.assertEqual(result.result.to_dict(), calls[0])
                receipts = runtime._settlement_journal.inspect('x', timeout_seconds=2.0 if os.name == 'nt' else .5)
                self.assertEqual(len(receipts), 1)
                self.assertEqual(receipts[0]['result'], calls[0])
            finally:
                runtime.close()

    def test_committed_result_not_replaced_while_future_publication_is_held(self):
        root = tempfile.mkdtemp(prefix='sdk-handler-authority-publication-')
        path = Path(root) / 'kernel.db'
        runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
        entered, release = threading.Event(), threading.Event()
        results, errors = [], []
        work_timeout = 3.5 if os.name == 'nt' else 2
        release_wait = 12 if os.name == 'nt' else 6
        entered_wait = 10 if os.name == 'nt' else 5
        join_wait = 8 if os.name == 'nt' else 5
        command = runtime.command('work', execution_id='x', idempotency_key='x',
            correlation_id='x', timeout_seconds=work_timeout, payload={'actual': 'result'})
        runtime.submit(command)
        publish = runtime_module.Future.set_result
        def gated(future, outcome):
            if isinstance(outcome, dict) and '_sdk_kernel_committed_result' in outcome:
                entered.set()
                if not release.wait(release_wait):
                    raise TimeoutError('test did not release publication')
            return publish(future, outcome)
        def drive():
            try:
                results.append(runtime.run_once(execution_id='x'))
            except BaseException as error:
                errors.append(error)
        worker = threading.Thread(target=drive)
        _RETAINED.append({'root': root, 'runtime': runtime, 'worker': worker,
                          'release': release, 'errors': errors, 'results': results})
        try:
            with patch.object(runtime_module.Future, 'set_result', new=gated):
                worker.start()
                self.assertTrue(entered.wait(entered_wait))
                self.assertEqual(runtime.kernel.get('x').state, 'succeeded')
                worker.join(join_wait)
                self.assertFalse(worker.is_alive(), 'monitor did not finish after its deadline')
                self.assertEqual(errors, [])
                self.assertEqual(results[0].state, 'succeeded')
                receipts = runtime._settlement_journal.inspect('x', timeout_seconds=2.0 if os.name == 'nt' else .5)
                self.assertFalse(any(row['result'] and row['result']['status'] == 'timed_out'
                                     for row in receipts))
                release.set()
            self.assertEqual(runtime.kernel.get('x').result.value, {'actual': 'result'})
        finally:
            release.set()
            if worker.ident is not None:
                worker.join(join_wait)
            if not worker.is_alive():
                runtime.close()

    def test_stop_waits_for_legacy_completion_lifecycle(self):
        root = tempfile.mkdtemp(prefix='sdk-handler-authority-stop-commit-')
        contexts, results, errors = [], [], []
        def capture_handler(payload, context):
            contexts.append(context)
            return payload
        runtime = Kernel.open_sqlite(Path(root) / 'kernel.db', {'work': capture_handler},
                                     isolation_mode='thread')
        entered, release, stop_entered = threading.Event(), threading.Event(), threading.Event()
        command = runtime.command('work', execution_id='x', idempotency_key='x',
            correlation_id='x', timeout_seconds=5, payload={'actual': 'result'})
        runtime.submit(command)
        complete = runtime.kernel._complete_result
        def gated(*args, **kwargs):
            if args[1].status == 'succeeded':
                entered.set()
                if not release.wait(4):
                    raise TimeoutError('test did not release completion')
            return complete(*args, **kwargs)
        def drive():
            try:
                results.append(runtime.run_once(execution_id='x'))
            except BaseException as error:
                errors.append(error)
        def stop():
            stop_entered.set()
            try:
                runtime.request_stop()
            except BaseException as error:
                errors.append(error)
        worker, stopper = threading.Thread(target=drive), threading.Thread(target=stop)
        _RETAINED.append({'root': root, 'runtime': runtime, 'worker': worker,
                          'stopper': stopper, 'release': release, 'errors': errors})
        try:
            with patch.object(runtime.kernel, '_complete_result', side_effect=gated):
                worker.start()
                self.assertTrue(entered.wait(3))
                stopper.start()
                self.assertTrue(stop_entered.wait(1))
                self.assertTrue(runtime._stop_requested.wait(1))
                self.assertFalse(contexts[0].effects.is_active())
                self.assertTrue(stopper.is_alive())
                release.set()
                stopper.join(4)
                worker.join(4)
                self.assertFalse(stopper.is_alive())
                self.assertFalse(worker.is_alive())
                self.assertEqual([], errors)
                self.assertEqual('succeeded', runtime.kernel.get('x').state)
        finally:
            release.set()
            if worker.ident is not None:
                worker.join(4)
            if stopper.ident is not None:
                stopper.join(4)
            if not worker.is_alive() and not stopper.is_alive():
                runtime.close()

    def test_stop_during_completion_gate_is_reported_and_revokes_worker(self):
        root = tempfile.mkdtemp(prefix='sdk-handler-authority-stop-')
        path = Path(root) / 'kernel.db'
        runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
        entered, release = threading.Event(), threading.Event()
        results, errors = [], []
        command = runtime.command('work', execution_id='x', idempotency_key='x',
            correlation_id='x', timeout_seconds=5, payload={'actual': 'result'})
        runtime.submit(command)
        complete = runtime._complete_live_owned_candidate
        def gated(*args, **kwargs):
            entered.set()
            if not release.wait(4):
                raise TimeoutError('test did not release completion')
            return complete(*args, **kwargs)
        def drive():
            try:
                results.append(runtime.run_once(execution_id='x'))
            except BaseException as error:
                errors.append(error)
        worker = threading.Thread(target=drive)
        _RETAINED.append({'root': root, 'runtime': runtime, 'worker': worker,
                          'release': release, 'errors': errors, 'results': results})
        try:
            with patch.object(runtime, '_complete_live_owned_candidate', side_effect=gated):
                worker.start()
                self.assertTrue(entered.wait(3))
                with self.assertRaises(runtime_module._ThreadCompletionHandoffPendingError):
                    runtime.request_stop()
                release.set()
                worker.join(4)
                self.assertFalse(worker.is_alive())
                self.assertEqual(errors, [])
                self.assertNotEqual(runtime.kernel.get('x').state, 'succeeded')
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    self.assertEqual(db.execute('SELECT execution_id FROM kernel_completion_authority').fetchall(), [])
        finally:
            release.set()
            if worker.ident is not None:
                worker.join(4)
            if not worker.is_alive():
                runtime.close()

    def test_return_receipt_and_terminal_result_survive_reopen(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'kernel.db'
            runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
            try:
                command = runtime.command('work', execution_id='x', idempotency_key='x',
                    correlation_id='x', timeout_seconds=5, payload={'actual': 'result'})
                runtime.submit(command)
                result = runtime.run_once(execution_id='x')
                self.assertEqual(result.state, 'succeeded')
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    row = db.execute('SELECT lease_json,fact_json,decision_json,budget_json,clock_json,state '
                        'FROM kernel_completion_authority WHERE execution_id=?', ('x',)).fetchone()
                self.assertIsNotNone(row)
                lease, fact, decision, budget, clock = map(json.loads, row[:5])
                self.assertEqual(row[5], 'authorized')
                self.assertEqual(fact, result.result.to_dict())
                self.assertEqual(decision, fact)
                self.assertEqual((lease['execution_id'], lease['attempt'], lease['fence']),
                                 ('x', result.attempt, result.fence))
                self.assertTrue(any(x['origin_id'] == 'execution:x' for x in budget['constraints']))
                self.assertGreaterEqual(clock['wall_at'], fact['completed_at'])
            finally:
                runtime.close()
            with SQLiteKernel(path) as kernel:
                self.assertEqual(kernel.get('x').result.to_dict(), fact)

    def test_cancel_wins_before_worker_authority_transaction(self):
        with nullcontext(tempfile.mkdtemp(prefix='sdk-handler-authority-cancel-')) as root:
            path = Path(root) / 'kernel.db'
            runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
            entered, release = threading.Event(), threading.Event()
            errors, results = [], []
            command = runtime.command('work', execution_id='x', idempotency_key='x',
                correlation_id='x', timeout_seconds=5, payload={'actual': 'result'})
            runtime.submit(command)
            complete = runtime.kernel._complete_owned_handler_result
            def gated(*args, **kwargs):
                entered.set()
                if not release.wait(3):
                    raise TimeoutError('test did not release completion')
                return complete(*args, **kwargs)
            def drive():
                try:
                    results.append(runtime.run_once(execution_id='x'))
                except BaseException as error:
                    errors.append(error)
            worker = threading.Thread(target=drive)
            _RETAINED.append({'root': root, 'runtime': runtime, 'worker': worker,
                              'release': release, 'errors': errors, 'results': results})
            try:
                with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=gated):
                    worker.start()
                    self.assertTrue(entered.wait(3))
                    revision = runtime.kernel.get('x').revision
                    cancelled = runtime.kernel.cancel('x', reason='test', expected_revision=revision)
                    self.assertEqual(cancelled.state, 'cancelled')
                    release.set()
                    worker.join(4)
                    self.assertFalse(worker.is_alive())
                self.assertEqual(errors, [])
                self.assertEqual(runtime.kernel.get('x').state, 'cancelled')
                with contextlib.closing(sqlite3.connect(path)) as db, db:
                    self.assertEqual(db.execute('SELECT execution_id FROM kernel_completion_authority').fetchall(), [])
            finally:
                release.set()
                if worker.ident is not None:
                    worker.join(4)
                if not worker.is_alive():
                    runtime.close()


if __name__ == '__main__':
    unittest.main()
