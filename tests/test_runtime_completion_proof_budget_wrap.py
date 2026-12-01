"""A real completion-clock proof survives a later budget wrapper."""
import os
import tempfile
import inspect
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.budget import ClockCheckpoint
from dispatcher_sdk.execution_kernel.context import HandlerContext
from tests.test_runtime_settlement import settlement_gated_success

_RETAINED = []


class CompletionProofBudgetWrapTests(unittest.TestCase):
    def test_guarded_completion_proof_survives_unknown_budget_wrap(self):
        root = Path(tempfile.mkdtemp(prefix='sdk-completion-proof-wrap-'))
        owner = {'root': root, 'errors': [], 'threads': []}
        _RETAINED.append(owner)
        runtime = Kernel.open_sqlite(root / 'kernel.sqlite3', {'work': settlement_gated_success}, isolation_mode='thread')
        owner['runtime'] = runtime
        name = 'completion-proof-wrap'
        ready, release, calls = (root / item for item in ('ready', 'release', 'calls'))
        monitored, proceed, published = threading.Event(), threading.Event(), threading.Event()
        recovery_worker_entered, release_recovery_worker = threading.Event(), threading.Event()
        captured, published_outcomes, results = [], [], []
        original_capture = runtime_module._capture_completion_time
        original_sample = HandlerContext._sample
        original_monitor = HandlerContext._monitor_budget
        original_publish = runtime_module.Future.set_result
        unknown_worker = set()
        original_settlement_loop = runtime._settlement_loop

        def gate_settlement_loop():
            recovery_worker_entered.set()
            if not release_recovery_worker.wait(15 if os.name == 'nt' else 8):
                raise TimeoutError('settlement worker gate')
            return original_settlement_loop()

        def capture(outcome, context):
            if context.command.execution_id != name:
                return original_capture(outcome, context)
            token = context._kernel._begin_budget_sample(name)
            owner['guard'] = (context, token)
            try:
                original_capture(outcome, context)
                captured.append((dict(outcome), context.lease))
            finally:
                context._kernel._finish_budget_sample(token, name, context.budget_envelope)
                owner['guard_finished'] = True
            unknown_worker.add(threading.get_ident())

        def sample(context):
            value = original_sample(context)
            if context.command.execution_id == name and threading.get_ident() in unknown_worker:
                return ClockCheckpoint(value.wall_at, value.elapsed_at, 'test-unrelated-clock')
            return value

        def monitor(context, *args, **kwargs):
            if context.command.execution_id == name and ready.exists() and not monitored.is_set():
                caller = inspect.currentframe().f_back
                if (caller.f_code is not runtime._invoke_thread_owned.__func__.__code__
                        or caller.f_locals.get('self') is not runtime
                        or caller.f_locals.get('context') is not context):
                    raise AssertionError('unexpected completion owner')
                owner['completion_future'] = caller.f_locals['completion']
                monitored.set()
                if not proceed.wait(10 if os.name == 'nt' else 4):
                    raise TimeoutError('monitor gate')
            return original_monitor(context, *args, **kwargs)

        def publish(future, outcome):
            original_publish(future, outcome)
            if future is owner.get('completion_future') and isinstance(outcome, dict) and outcome.get('completion_time_known') is False:
                published_outcomes.append(outcome)
                published.set()

        def drive():
            try:
                results.append(runtime.run_once(execution_id=name))
            except BaseException as error:
                owner['errors'].append(error)

        driver = threading.Thread(target=drive, daemon=True)
        owner['threads'].append(driver)
        primary = None
        driver_start_attempted = False
        try:
            runtime.submit(runtime.command('work', execution_id=name, idempotency_key=name,
                correlation_id=name, timeout_seconds=10 if os.name == 'nt' else 5,
                payload={'ready': str(ready), 'release': str(release), 'call_log': str(calls)}))
            with patch.object(runtime_module, '_capture_completion_time', new=capture), \
                 patch.object(HandlerContext, '_sample', new=sample), \
                 patch.object(HandlerContext, '_monitor_budget', new=monitor), \
                 patch.object(runtime, '_settlement_loop', new=gate_settlement_loop), \
                 patch.object(runtime_module.Future, 'set_result', new=publish):
                driver_start_attempted = True
                driver.start()
                wait_limit = 8 if os.name == 'nt' else 3
                self.assertTrue(recovery_worker_entered.wait(wait_limit))
                end = time.monotonic() + wait_limit
                while not ready.exists() and time.monotonic() < end:
                    threading.Event().wait(.005)
                self.assertTrue(ready.exists())
                self.assertTrue(monitored.wait(wait_limit))
                release.touch()
                self.assertTrue(published.wait(wait_limit))
                self.assertEqual(len(captured), 1)
                raw, lease = captured[0]
                self.assertFalse(raw['completion_time_known'])
                proof = raw['completion_clock_proof']
                self.assertEqual(proof['lease'], lease.to_dict())
                self.assertEqual(lease.execution_id, name)
                self.assertEqual(calls.read_text().splitlines(), [name])
                self.assertEqual(len(published_outcomes), 1)
                outcome = published_outcomes[0]
                self.assertEqual(outcome['code'], 'budget_clock_unknown')
                self.assertEqual(outcome['details']['business_outcome']['value'],
                    {'message': 'actual handler returned while lifecycle was held'})
                self.assertEqual(outcome['completion_clock_proof'], proof)
                proceed.set()
                driver.join(8 if os.name == 'nt' else 4)
                self.assertFalse(driver.is_alive())
                self.assertEqual(owner['errors'], [])
                flush_deadline = time.monotonic() + 2
                while runtime._pending_settlements.entries(1) and time.monotonic() < flush_deadline:
                    runtime._persist_pending_settlements(flush_deadline)
                records = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
                self.assertEqual(len(records), 1)
                self.assertEqual(records[0]['identity'], {'execution_id': name, 'attempt': lease.attempt, 'fence': lease.fence})
                self.assertEqual(records[0]['lease'], lease.to_dict())
                self.assertEqual(records[0]['deferred']['kind'], 'completion_time_unknown')
                self.assertEqual(records[0]['deferred']['outcome']['completion_clock_proof'], proof)
                self.assertTrue(owner['guard_finished'])
                before = runtime.kernel.get(name)
                self.assertEqual(before.state, 'running')
                self.assertEqual(before.lease, lease)
                deadline = time.monotonic() + 2
                reports = []
                while time.monotonic() < deadline:
                    reports.extend(runtime.recover_completions(timeout_seconds=min(.5, deadline - time.monotonic())))
                    records = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
                    if records[0]['state'] == 'recorded':
                        break
                self.assertEqual(records[0]['state'], 'recorded', reports)
                self.assertEqual(records[0]['deferred']['outcome']['completion_clock_proof'], proof)
                resolved = records[0]['evidence']['resolved_result']
                current = runtime.kernel.get(name)
                self.assertEqual(current.state, 'failed')
                self.assertEqual((current.attempt, current.fence), (lease.attempt, lease.fence))
                self.assertEqual(current.result.result_id, resolved['result_id'])
                self.assertEqual(current.result.to_dict(), resolved)
                self.assertEqual(resolved['error']['code'], 'budget_clock_unknown')
                self.assertIs(resolved['error']['retryable'], False)
                self.assertEqual(resolved['error']['details']['business_outcome']['value'],
                    {'message': 'actual handler returned while lifecycle was held'})
                self.assertEqual(calls.read_text().splitlines(), [name])
        except BaseException as error:
            primary = error
            owner['primary'] = error
            raise
        finally:
            cleanup_errors = owner['cleanup_errors'] = []
            def attempt(action):
                try:
                    return action()
                except BaseException as error:
                    cleanup_errors.append(error)
                    return None
            attempt(release.touch)
            attempt(proceed.set)
            attempt(release_recovery_worker.set)
            ident = attempt(lambda: driver.ident)
            if ident is not None:
                attempt(lambda: driver.join(4))
            alive = attempt(driver.is_alive) if ident is not None else None
            if not driver_start_attempted or (ident is not None and alive is False):
                def close():
                    try:
                        runtime.close()
                        owner['closed'] = True
                    except BaseException as error:
                        cleanup_errors.append(error)
                closer = attempt(lambda: threading.Thread(target=close, daemon=True))
                if closer is not None:
                    owner['threads'].append(closer)
                    attempt(closer.start)
                    if attempt(lambda: closer.ident) is not None:
                        attempt(lambda: closer.join(4))
            states = [attempt(thread.is_alive) for thread in owner['threads']]
            errors = list(owner['errors']) + cleanup_errors
            interrupts = [error for error in errors if not isinstance(error, Exception)]
            if interrupts and (primary is None or isinstance(primary, Exception)):
                selected = interrupts[0]
                owner['selected_interrupt_context'] = selected.__context__
                owner['selected_interrupt_cause'] = selected.__cause__
                raise selected.with_traceback(selected.__traceback__)
            if primary is None and errors:
                raise errors[0].with_traceback(errors[0].__traceback__)
            if primary is None and (not owner.get('closed') or any(state is not False for state in states)):
                self.fail('fixture cleanup remains unconfirmed; owners retained')
