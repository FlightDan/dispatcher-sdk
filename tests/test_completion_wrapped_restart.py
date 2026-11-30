"""Original completion proofs survive wrapper publication and process restart."""
from dataclasses import replace
import multiprocessing
from pathlib import Path
import sys
import traceback
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
from dispatcher_sdk.execution_kernel.contracts import ExecutionLease
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from tests._acceptance_evidence import retained_directory


_RETAINED = []


def handler(payload, context):
    with Path(payload['calls']).open('a') as output:
        output.write(context.command.execution_id + '\n')
    return {'real': 'handler result'}


handler.__execution_kernel_revision__ = 'wrapped-restart-v1'


def producer(directory, connection):
    runtime = None
    guard = None
    try:
        path = Path(directory)
        runtime = Kernel.open_sqlite(path / 'kernel.sqlite3', {'work': handler}, isolation_mode='thread')
        command = runtime.command('work', execution_id='original', idempotency_key='original',
            correlation_id='original', timeout_seconds=30, payload={'calls': str(path / 'calls')})
        runtime.submit(command)
        original = runtime_module._capture_completion_time
        facts = {}

        def capture(outcome, context):
            nonlocal guard
            guard = runtime.kernel._begin_budget_sample(context.lease.execution_id)
            facts.update(token=guard, lease=context.lease.to_dict(),
                envelope=context.budget_envelope.to_dict())
            original(outcome, context)
            facts['raw'] = dict(outcome)
            sample = context._sample

            def unknown_sample():
                return replace(sample(), domain_id=None, domain_scope='unknown',
                    unknown_reason='test_injected_unknown_domain')

            context._sample = unknown_sample

        with patch.object(runtime_module, '_capture_completion_time', capture):
            runtime.run_once(execution_id='original')
        records = runtime._settlement_journal.inspect('original', timeout_seconds=.5)
        facts['records'] = records
        runtime.close()
        connection.send(('ok', facts))
        # The test controller retains the exact guard token and clears it after
        # reopening the real Kernel; no storage rows are modified directly.
        guard = None
        runtime = None
    except BaseException:
        try:
            connection.send(('error', traceback.format_exc()))
        except BaseException:
            pass
        raise
    finally:
        primary = sys.exc_info()[1]
        failures = []
        if runtime is not None and guard is not None:
            try:
                runtime.kernel._finish_budget_sample(guard, 'original',
                    BudgetEnvelope.from_dict(facts['envelope']))
            except BaseException as error:
                failures.append(error)
                _RETAINED.append((runtime, guard, facts))
        if runtime is not None and (guard is None or not failures):
            try:
                runtime.close()
            except BaseException as error:
                failures.append(error)
                _RETAINED.append((runtime, guard))
        try:
            connection.close()
        except BaseException as error:
            failures.append(error)
        if failures:
            errors = ([] if primary is None else [primary]) + failures
            selected = next((error for error in errors if not isinstance(error, Exception)), errors[0])
            selected._test_cleanup_peer_errors = tuple(error for error in errors if error is not selected)
            if selected is not primary:
                raise selected.with_traceback(selected.__traceback__)


class WrappedCompletionRestartTests(unittest.TestCase):
    def run_case(self, cancel):
        directory = retained_directory('sdk-wrapped-completion-restart-')
        receiver, sender = multiprocessing.get_context('spawn').Pipe(duplex=False)
        process = multiprocessing.get_context('spawn').Process(target=producer, args=(str(directory), sender))
        retained = {'directory': directory, 'process': process, 'receiver': receiver, 'sender': sender}
        _RETAINED.append(retained)

        def cleanup_guard():
            facts = retained.get('facts')
            if facts is None or retained.get('guard_released') or retained.get('guard_attempted'):
                return
            if not retained.get('producer_exit_confirmed'):
                raise AssertionError('producer exit unconfirmed; guard owner and token retained')
            runtime = retained.get('runtime')
            opened = runtime is None
            if opened:
                runtime = Kernel.open_sqlite(directory / 'kernel.sqlite3', {'work': handler}, isolation_mode='thread')
                retained['cleanup_runtime'] = runtime
            retained['guard_attempted'] = True
            runtime.kernel._finish_budget_sample(facts['token'], 'original',
                BudgetEnvelope.from_dict(facts['envelope']))
            retained['guard_released'] = True
            if opened:
                runtime.close()
                retained.pop('cleanup_runtime', None)
            else:
                runtime.close()
                retained.pop('runtime', None)

        self.addCleanup(cleanup_guard)

        def cleanup_process():
            if not retained.get('start_confirmed'):
                # start() may have launched despite raising. Preserve the exact
                # Process and pipes when no start acknowledgement was observed.
                return
            process.join(5)
            if process.is_alive():
                raise AssertionError('producer remains alive; process and directory retained')
            retained['producer_exit_confirmed'] = True
            process.close()
            receiver.close()
            sender.close()

        self.addCleanup(cleanup_process)
        try:
            process.start()
            retained['start_confirmed'] = True
            sender.close()
            self.assertTrue(receiver.poll(15), 'producer did not report within original bound')
            status, facts = receiver.recv()
            if status == 'ok':
                retained['facts'] = facts
            process.join(5)
            self.assertFalse(process.is_alive())
            self.assertEqual(0, process.exitcode, facts)
            self.assertEqual('ok', status, facts)
            lease = facts['lease']
            self.assertFalse(facts['raw']['completion_time_known'])
            self.assertIn('completion_clock_proof', facts['raw'])
            self.assertEqual(1, len(facts['records']))
            record = facts['records'][0]
            self.assertEqual({'execution_id': 'original', 'attempt': lease['attempt'], 'fence': lease['fence']}, record['identity'])
            self.assertEqual(lease, record['lease'])
            wrapped = record['deferred']['outcome']
            self.assertEqual('budget_clock_unknown', wrapped['code'])
            self.assertEqual('completion_time_unknown', record['deferred']['kind'])
            self.assertEqual(facts['raw']['completion_clock_proof'], wrapped['completion_clock_proof'])
            self.assertEqual(lease, wrapped['completion_clock_proof']['lease'])
            self.assertEqual({'real': 'handler result'}, wrapped['details']['business_outcome']['value'])

            runtime = Kernel.open_sqlite(directory / 'kernel.sqlite3', {'work': handler}, isolation_mode='thread')
            retained['runtime'] = runtime

            def cleanup_runtime():
                # Preserve the exact runtime whenever its guard ACK is pending
                # or ambiguous; cleanup_guard owns the former case.
                if retained.get('guard_released'):
                    runtime.close()
                    retained.pop('runtime', None)

            self.addCleanup(cleanup_runtime)
            try:
                current = runtime.kernel.get('original')
                self.assertEqual((lease['attempt'], lease['fence']), (current.attempt, current.fence))
                verified = runtime.kernel._verify_active_lease_readonly(ExecutionLease.from_dict(lease))
                self.assertEqual(current.to_dict(), verified.to_dict())
                if cancel:
                    winner = runtime.cancel('original', expected_revision=current.revision)
                    self.assertEqual('cancelled', winner.state)
                    winner = winner.to_dict()
                retained['guard_attempted'] = True
                runtime.kernel._finish_budget_sample(facts['token'], 'original',
                    BudgetEnvelope.from_dict(facts['envelope']))
                retained['guard_released'] = True
                reports = runtime.recover_completions(timeout_seconds=.5)
                after = runtime.kernel.get('original')
                self.assertEqual((lease['attempt'], lease['fence']), (after.attempt, after.fence))
                receipt = runtime._settlement_journal.inspect('original', timeout_seconds=.5)[0]
                self.assertEqual(lease, receipt['lease'])
                self.assertEqual(wrapped['completion_clock_proof'], receipt['deferred']['outcome']['completion_clock_proof'])
                if cancel:
                    self.assertEqual(winner, after.to_dict())
                    self.assertEqual('superseded', receipt['state'], reports)
                else:
                    # A retained clock proof is factual input, not an
                    # authenticated handler return or supervisor decision.
                    self.assertEqual(current.to_dict(), after.to_dict())
                    self.assertEqual('running', after.state)
                    self.assertIsNone(after.result)
                    expected = ({'execution_id': 'original', 'attempt': lease['attempt'],
                                 'fence': lease['fence'], 'state': 'unknown',
                                 'error': 'original completion authority is unconfirmed'},)
                    self.assertEqual(expected, reports)
                    self.assertEqual(record['state'], receipt['state'])
                    self.assertEqual(record['deferred'], receipt['deferred'])
                    again = runtime.recover_completions(timeout_seconds=.5)
                    self.assertEqual(expected, again)
                    self.assertEqual(current.to_dict(), runtime.kernel.get('original').to_dict())
                    self.assertEqual(receipt, runtime._settlement_journal.inspect(
                        'original', timeout_seconds=.5)[0])
                self.assertEqual(['original'], (directory / 'calls').read_text().splitlines())
            finally:
                pass
        finally:
            # Process cleanup is registered independently so it cannot mask
            # the active test failure or discard an uncertain owner.
            pass

    def test_wrapped_clock_proof_does_not_authorize_result_after_process_restart(self):
        self.run_case(False)

    def test_cancellation_wins_before_recovery_after_process_restart(self):
        self.run_case(True)
