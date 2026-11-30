"""A published handler outcome remains factual when a monitor times out."""

import inspect
import math
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.context import HandlerContext
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope
from tests._acceptance_evidence import retained_directory
from tests.test_runtime_settlement import settlement_gated_success


_RETAINED = []


class PublishedOutcomeMonitorRaceTests(unittest.TestCase):
    def test_original_outcome_is_retained_when_monitor_finishes_after_deadline(self):
        directory = retained_directory('sdk-published-monitor-race-')
        fixture = {'directory': directory, 'threads': [], 'errors': []}
        _RETAINED.append(fixture)
        monitor_entered, release_monitor, published, driver_done = (threading.Event() for _ in range(4))
        captured, monitor_views, results, entry_deadlines, publication_times = [], [], [], [], []
        name = 'published-monitor-race'
        value = {'message': 'actual handler returned while lifecycle was held'}
        ready, release, calls = (directory / x for x in ('ready', 'release', 'calls'))
        runtime = Kernel.open_sqlite(directory / 'kernel.sqlite3', {'work': settlement_gated_success}, isolation_mode='thread')
        fixture['runtime'] = runtime
        original_monitor = HandlerContext._monitor_budget
        original_capture = runtime_module._capture_completion_time
        original_publish = runtime_module.Future.set_result
        original_deadline = BudgetEnvelope.deadline_monotonic
        invoke_code = None
        entered_code = None
        armed = threading.Event()

        def capture_deadline(envelope, *args, **kwargs):
            deadline = original_deadline(envelope, *args, **kwargs)
            caller = inspect.currentframe().f_back
            context = caller.f_locals.get('ctx') if caller.f_code is entered_code else None
            if isinstance(context, HandlerContext) and context.command.execution_id == name:
                entry_deadlines.append((deadline, context.lease))
            return deadline

        def monitor(context, *args, **kwargs):
            if context.command.execution_id == name and armed.is_set() and not monitor_entered.is_set():
                caller = inspect.currentframe().f_back
                if (caller.f_code is not invoke_code or caller.f_locals.get('self') is not runtime
                        or caller.f_locals.get('context') is not context):
                    raise AssertionError('monitor caller identity differs')
                fixture['completion_future'] = caller.f_locals['completion']
                monitor_entered.set()
                if not release_monitor.wait(7):
                    raise TimeoutError('monitor gate was not released')
                view = original_monitor(context, *args, **kwargs)
                monitor_views.append(view)
                return view
            return original_monitor(context, *args, **kwargs)

        def capture(outcome, context, **kwargs):
            original_capture(outcome, context, **kwargs)
            if context.command.execution_id == name:
                captured.append((outcome, time.monotonic(), context.lease))

        def publish(future, outcome):
            original_publish(future, outcome)
            if (captured and future is fixture.get('completion_future')
                    and outcome is captured[0][0]):
                publication_times.append(time.monotonic())
                published.set()

        def drive():
            try:
                results.append(runtime.run_once(execution_id=name))
            except BaseException as error:
                fixture['errors'].append(error)
            finally:
                driver_done.set()

        driver = threading.Thread(target=drive, name='test-monitor-race-driver', daemon=True)
        fixture['threads'].append(driver)
        primary = None
        driver_start_attempted = False
        try:
            invoke_code = runtime._invoke_thread_owned.__func__.__code__
            entered_code = next(item for item in invoke_code.co_consts
                                if inspect.iscode(item) and item.co_name == 'on_entered')
            command = runtime.command('work', execution_id=name, idempotency_key=name,
                                      correlation_id=name, timeout_seconds=5,
                                      payload={'ready': str(ready), 'release': str(release), 'call_log': str(calls)})
            runtime.submit(command)
            with patch.object(HandlerContext, '_monitor_budget', new=monitor), \
                    patch.object(BudgetEnvelope, 'deadline_monotonic', new=capture_deadline), \
                    patch.object(runtime_module, '_capture_completion_time', new=capture), \
                    patch.object(runtime_module.Future, 'set_result', new=publish):
                driver_start_attempted = True
                driver.start()
                wait_end = time.monotonic() + runtime._handler_start_timeout()
                while not ready.exists() and time.monotonic() < wait_end:
                    if driver_done.wait(.005):
                        break
                self.assertTrue(ready.exists(), {'errors': fixture['errors'], 'entry_deadlines': entry_deadlines,
                    'results': [result.to_dict() for result in results],
                    'diagnostic': runtime._diagnostic_errors.get(name)})
                self.assertEqual(len(entry_deadlines), 1)
                fixture['deadline'], entry_lease = entry_deadlines[0]
                self.assertTrue(math.isfinite(fixture['deadline']))
                armed.set()
                self.assertTrue(monitor_entered.wait(3), 'coordinator did not enter monitor gate')
                release.touch()
                self.assertTrue(published.wait(3), 'exact handler outcome was not published')
                self.assertEqual(len(captured), 1)
                actual, captured_at, lease = captured[0]
                self.assertEqual(lease, entry_lease)
                self.assertEqual(entry_lease.execution_id, name)
                self.assertEqual(actual['kind'], 'ok')
                self.assertEqual(actual['value'], value)
                self.assertTrue(actual['completion_time_known'], actual)
                self.assertLess(captured_at, fixture['deadline'])
                self.assertEqual(len(publication_times), 1)
                self.assertLess(publication_times[0], fixture['deadline'])
                self.assertLessEqual(actual['completed_at'], lease.expires_at)
                remaining = fixture['deadline'] - time.monotonic()
                if remaining > 0:
                    threading.Event().wait(remaining + .05)
                release_monitor.set()
                driver.join(4)
                self.assertFalse(driver.is_alive(), 'driver did not return')
                self.assertEqual(fixture['errors'], [])
                self.assertEqual(len(monitor_views), 1)
                self.assertLessEqual(monitor_views[0].remaining_work_seconds, 0)
                self.assertEqual(len(results), 1)
                records = runtime._settlement_journal.inspect(name, timeout_seconds=.5)
                self.assertEqual(len(records), 1)
                receipt = records[0]
                self.assertEqual(receipt['identity'], {'execution_id': name, 'attempt': lease.attempt, 'fence': lease.fence})
                self.assertIn(receipt['state'], ('pending', 'recorded', 'superseded', 'recovery_required', 'error'))
                self.assertEqual((receipt['result']['execution_id'], receipt['result']['attempt'], receipt['result']['fence']),
                                 (name, lease.attempt, lease.fence))
                self.assertEqual(calls.read_text().splitlines(), [name])
                current = runtime.kernel.get(name)
                self.assertEqual(current.command.execution_id, name)
                self.assertEqual(results[0].command.execution_id, name)
                self.assertEqual((current.attempt, current.fence), (lease.attempt, lease.fence))
                self.assertEqual((results[0].attempt, results[0].fence), (lease.attempt, lease.fence))
                self.assertEqual(results[0].state, current.state)
                if current.result is not None:
                    self.assertEqual((current.result.execution_id, current.result.attempt, current.result.fence),
                                     (name, lease.attempt, lease.fence))
                    if receipt['state'] == 'recorded':
                        self.assertEqual(current.result.result_id, receipt['result']['result_id'])
                self.assertEqual(receipt['result']['status'], 'succeeded',
                                 'published original handler outcome was replaced in the receipt')
                self.assertEqual(receipt['result']['value'], value)
                self.assertEqual(receipt['result']['completed_at'], actual['completed_at'])
                # Kernel authority is independent of the factual receipt.
                self.assertIn(results[0].state, ('succeeded', 'timed_out', 'running'))
        except BaseException as error:
            primary = error
            fixture['primary'] = error
            raise
        finally:
            cleanup_errors = fixture['cleanup_errors'] = []
            def attempt(operation):
                try:
                    return operation()
                except BaseException as error:
                    cleanup_errors.append(error)
                    return None
            attempt(release.touch)
            attempt(release_monitor.set)
            driver_ident = attempt(lambda: driver.ident)
            if driver_ident is not None:
                attempt(lambda: driver.join(4))
            driver_alive = attempt(driver.is_alive) if driver_ident is not None else None
            if not driver_start_attempted or (driver_ident is not None and driver_alive is False):
                def close():
                    try:
                        runtime.close()
                        fixture['closed'] = True
                    except BaseException as error:
                        cleanup_errors.append(error)
                closer = attempt(lambda: threading.Thread(target=close, name='test-monitor-race-close', daemon=True))
                if closer is not None:
                    fixture['threads'].append(closer)
                    attempt(closer.start)
                    if attempt(lambda: closer.ident) is not None:
                        attempt(lambda: closer.join(4))
            thread_states = [attempt(thread.is_alive) for thread in fixture['threads']]
            # Keep directory, exact owners and primary error for either result.
            interrupts = [error for error in cleanup_errors if not isinstance(error, Exception)]
            if interrupts and (primary is None or isinstance(primary, Exception)):
                fixture['selected_cleanup_interrupt_original_context'] = interrupts[0].__context__
                fixture['selected_cleanup_interrupt_original_cause'] = interrupts[0].__cause__
                raise interrupts[0].with_traceback(interrupts[0].__traceback__)
            if primary is None and cleanup_errors:
                raise cleanup_errors[0].with_traceback(cleanup_errors[0].__traceback__)
            if primary is None and (not fixture.get('closed') or any(state is not False for state in thread_states)):
                self.fail('fixture cleanup remains unconfirmed; owners retained')


if __name__ == '__main__':
    unittest.main()
