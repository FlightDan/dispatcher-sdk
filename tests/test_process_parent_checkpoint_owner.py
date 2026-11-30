"""A real contained worker return can lose its parent checkpoint at the owner lock."""
import json
from contextlib import nullcontext
import multiprocessing
import os
from pathlib import Path
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import _process_runtime as process_runtime
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, sample_clock
from dispatcher_sdk.observability import inspect_execution
from tests._acceptance_evidence import retained_directory


def record_worker_return(payload, context):
    return {'execution_id': context.lease.execution_id, 'worker_pid': os.getpid()}


record_worker_return.__execution_kernel_revision__ = 'process-parent-checkpoint-fixture-v1'


def crash_after_parent_handoff(root, connection):
    try:
        test = ProcessParentCheckpointOwnerTests()
        record, checkpoint = test.run_parent_handoff(release_after_first=False,
            retain_sample=True, root=Path(root), leave_pending=True)
        connection.send((record, checkpoint))
    finally:
        connection.close()
    os._exit(0)


def crash_after_late_parent_fact(root, connection):
    try:
        test = ProcessParentCheckpointOwnerTests()
        record, checkpoint = test.run_parent_handoff(release_after_first=False,
            late_sample=True, root=Path(root), crash_after_retention=True)
        connection.send((record, checkpoint))
    finally:
        connection.close()
    os._exit(0)


@unittest.skipUnless(os.name == 'posix', 'requires POSIX process containment')
class ProcessParentCheckpointOwnerTests(unittest.TestCase):
    def test_released_owner_can_finish_the_original_return(self):
        self.run_parent_handoff(release_after_first=True)

    def test_unobserved_owner_does_not_authorize_completion(self):
        self.run_parent_handoff(release_after_first=False)

    def test_released_owner_recovers_after_foreground_handoff(self):
        self.run_parent_handoff(release_after_first=False, retain_sample=True)

    def test_live_owner_hands_off_its_prearmed_sample_after_foreground(self):
        self.run_parent_handoff(release_after_first=False, late_sample=True)

    def test_graceful_close_retains_late_parent_fact_for_reopen(self):
        self.run_parent_handoff(release_after_first=False, late_sample=True, close_after_handoff=True)

    def test_late_fact_survives_crash_after_receipt_before_ack(self):
        root = retained_directory('sdk-process-parent-late-fact-reopen-')
        context = multiprocessing.get_context('spawn')
        reader, writer = context.Pipe(duplex=False)
        process = context.Process(target=crash_after_late_parent_fact, args=(root, writer))
        process.start()
        writer.close()
        try:
            self.assertTrue(reader.poll(25), f'late parent fact evidence: {root}')
            record, checkpoint = reader.recv()
        finally:
            reader.close()
            process.join(5)
            if process.is_alive():
                process.kill()
                process.join(5)
        self.assertEqual(process.exitcode, 0)
        self.assertIsNotNone(checkpoint['captured_envelope'])
        runtime = Kernel.open_sqlite(root / 'kernel.sqlite3', {'handler': record_worker_return},
                                     isolation_mode='process')
        self.addCleanup(runtime.close)
        self.recover_original(runtime, 'parent-owner')
        self.assertEqual(runtime.kernel.get('parent-owner').result.to_dict(), record['result'])
        obligation, = runtime.kernel.inspect_supervisor_obligations('parent-owner')['obligations']
        self.assertEqual(obligation['state'], 'resolved')

    def test_reopen_recovers_parent_checkpoint_and_exact_result(self):
        root = retained_directory('sdk-process-parent-checkpoint-reopen-')
        context = multiprocessing.get_context('spawn')
        reader, writer = context.Pipe(duplex=False)
        process = context.Process(target=crash_after_parent_handoff, args=(root, writer))
        process.start()
        writer.close()
        try:
            self.assertTrue(reader.poll(25), f'parent handoff evidence: {root}')
            record, checkpoint = reader.recv()
        finally:
            reader.close()
            process.join(5)
            if process.is_alive():
                process.kill()
                process.join(5)
        self.assertEqual(process.exitcode, 0)
        self.assertEqual(record['state'], 'pending')
        self.assertEqual(record['evidence']['budget_checkpoint']['parent']['token'], checkpoint['token'])

        runtime = Kernel.open_sqlite(root / 'kernel.sqlite3', {'handler': record_worker_return},
                                     isolation_mode='process')
        self.addCleanup(runtime.close)
        self.recover_original(runtime, 'parent-owner')
        self.assertEqual(runtime.kernel.get('parent-owner').result.to_dict(), record['result'])
        obligation, = runtime.kernel.inspect_supervisor_obligations('parent-owner')['obligations']
        self.assertEqual(obligation['state'], 'resolved')

    def recover_original(self, runtime, execution_id):
        deadline = time.monotonic() + 2
        reports = []
        with patch.object(runtime.kernel, '_sample_budget', side_effect=AssertionError('resampled')):
            while (remaining := deadline - time.monotonic()) > 0:
                reports.extend(runtime.recover_completions(timeout_seconds=remaining))
                receipt, = runtime._settlement_journal.inspect(execution_id, timeout_seconds=1)
                if receipt['state'] == 'recorded':
                    return reports
                time.sleep(.005)
        self.fail(f'original result did not settle: {reports}')

    def run_parent_handoff(self, *, release_after_first, retain_sample=False, late_sample=False,
                           root=None, leave_pending=False, crash_after_retention=False,
                           close_after_handoff=False):
        if root is None:
            root = retained_directory('sdk-process-parent-checkpoint-')
        kernel_path = root / 'kernel.sqlite3'
        runtime = Kernel.open_sqlite(kernel_path, {'handler': record_worker_return},
                                     isolation_mode='process')
        self.addCleanup(runtime.close)
        execution_id = 'parent-owner'
        runtime.submit(runtime.command('handler', execution_id=execution_id,
                                       idempotency_key=execution_id, correlation_id=execution_id,
                                       timeout_seconds=20, payload={}))
        original_finish = process_runtime._finish_budget_capture
        original_capture_until = process_runtime._capture_budget_until
        held, release = threading.Event(), threading.Event()
        captured = []

        injection_errors = []

        def hold_owner(owner, envelope):
            with owner._lock:
                try:
                    if (retain_sample or late_sample) and owner._pending is None:
                        deadline = time.monotonic() + 1
                        while True:
                            try:
                                token = owner.kernel._begin_budget_sample(execution_id,
                                    timeout_seconds=max(0., deadline-time.monotonic()), _owner=owner)
                                break
                            except BudgetClockUnknownError as error:
                                if (str(error) != 'budget_clock_sample_unresolved:sampling'
                                        or time.monotonic() >= deadline):
                                    raise
                                time.sleep(.005)
                        sampled = envelope.recheckpoint(sample=sample_clock())
                        if not late_sample:
                            owner._captured(token, sampled)
                    elif not retain_sample and not release_after_first:
                        owner._captured_fact = None
                except Exception as error:
                    injection_errors.append(error)
                held.set()
                release.wait(5)
                if late_sample and not injection_errors:
                    owner._captured(token, sampled)

        holder = None

        def finish_monitor_capture(*args, **kwargs):
            # Isolate the post-containment owner fault from a coincident
            # pre-containment sample that can outlive the supervisor packet.
            kwargs['stop_retry'] = None
            return original_capture_until(*args, **kwargs)

        def gate_parent(owner, envelope, *, timeout_seconds=.1):
            nonlocal holder
            if holder is None:
                holder = threading.Thread(target=hold_owner, args=(owner, envelope))
                holder.start()
                self.assertTrue(held.wait(2), 'failed to establish owner contention')
                if injection_errors:
                    raise injection_errors[0]
            result = original_finish(owner, envelope, timeout_seconds=timeout_seconds)
            captured.append(result[1])
            if release_after_first:
                release.set()
            return result

        try:
            with (patch.object(process_runtime, '_capture_budget_until', side_effect=finish_monitor_capture)
                  if retain_sample or late_sample else nullcontext()), \
                 patch.object(process_runtime, '_finish_budget_capture', side_effect=gate_parent):
                runtime.run_once(execution_id=execution_id)
            if retain_sample or late_sample:
                pending, = runtime._settlement_journal.pending(limit=1)
                checkpoint = pending['evidence']['budget_checkpoint']['parent']
                self.assertEqual(checkpoint['reason'], 'owner_admission_busy')
                if late_sample:
                    self.assertIsNone(checkpoint['captured_envelope'])
                    self.assertIsNotNone(checkpoint['token'])
                else:
                    self.assertIsNotNone(checkpoint['captured_envelope'])
                self.assertEqual(runtime.kernel.get(execution_id).state, 'running')
                busy_recovery = runtime.recover_completions(timeout_seconds=2)
                self.assertTrue(any(row.get('state') == 'pending' for row in busy_recovery), busy_recovery)
                if leave_pending:
                    return pending, checkpoint
                if close_after_handoff:
                    runtime._stop_event.set()
        finally:
            release.set()
            if holder is not None:
                holder.join(2)
                self.assertFalse(holder.is_alive(), 'owner lock stayed held')

        self.assertEqual(captured[0]['state'], 'unknown')
        self.assertEqual(captured[0]['error']['error'], 'budget capture owner admission timed out')
        if close_after_handoff:
            runtime.close()
            runtime = Kernel.open_sqlite(kernel_path, {'handler': record_worker_return},
                                         isolation_mode='process')
            self.addCleanup(runtime.close)
            retained, = runtime._settlement_journal.inspect(execution_id, timeout_seconds=1)
            self.assertIsNotNone(retained['evidence']['budget_checkpoint']['parent']['captured_envelope'])
            self.recover_original(runtime, execution_id)
            self.assertEqual(runtime.kernel.get(execution_id).result.to_dict(), retained['result'])
            return
        if crash_after_retention:
            with patch.object(runtime.kernel, '_finish_received_budget_sample',
                              side_effect=TimeoutError('injected ACK delay')):
                runtime.recover_completions(timeout_seconds=2)
            pending, = runtime._settlement_journal.pending(limit=1, timeout_seconds=1)
            checkpoint = pending['evidence']['budget_checkpoint']['parent']
            self.assertIsNotNone(checkpoint['captured_envelope'])
            self.assertEqual(runtime.kernel.get(execution_id).state, 'running')
            return pending, checkpoint
        if retain_sample or late_sample:
            recovery = self.recover_original(runtime, execution_id)
        else:
            recovery = runtime.recover_completions(timeout_seconds=2)
        actual = runtime.kernel.get(execution_id)
        obligation, = runtime.kernel.inspect_supervisor_obligations(execution_id)['obligations']
        storage = runtime.observation_storage
        report = inspect_execution(storage['path'], execution_id, kernel_path=kernel_path,
                                   source_id=storage['source_id'], attempt=1, fence=1, timeout=1)
        retained, = report['settlement_obligations']
        self.assertTrue(retained['evidence']['completion_time_known'])
        self.assertEqual(retained['result']['value']['execution_id'], execution_id)
        (root / 'report.json').write_text(json.dumps({'execution_id': execution_id,
            'parent_checkpoints': captured, 'recovery': recovery,
            'retained_result': retained, 'supervisor_handoff': report['supervisor_handoff']},
            indent=2))
        print(f'parent_checkpoint_evidence={root}', flush=True)
        if release_after_first or retain_sample or late_sample:
            self.assertEqual(captured[-1]['state'], 'confirmed' if release_after_first else 'unknown')
            self.assertEqual(actual.state, 'succeeded')
            self.assertEqual(actual.result.to_dict(), retained['result'])
            self.assertEqual(obligation['state'], 'resolved')
            self.assertEqual(retained['state'], 'recorded')
        else:
            self.assertTrue(any(row.get('execution_id') == execution_id
                                and row['state'] == 'pending'
                                and row['error'] == 'budget checkpoint has no captured sample'
                                for row in recovery), recovery)
            self.assertEqual(actual.state, 'running')
            self.assertEqual(obligation['state'], 'unresolved')
            self.assertEqual(retained['state'], 'pending')
            self.assertEqual(retained['evidence']['budget_checkpoint']['parent'], captured[-1])
