"""Identify an actual Python callee after expiry, never a return-gap callback."""
import sys
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.context import HandlerContext
from tests._acceptance_evidence import retained_directory


class LiveInvocationTimeoutTests(unittest.TestCase):
    def setUp(self):
        for name in ('registry_revision', 'handler_revision'):
            replacement = patch.object(runtime_module, name, return_value='live-callee-fixture')
            replacement.start()
            self.addCleanup(replacement.stop)

    def test_budget_unaware_function_and_bound_method_timeout(self):
        for bound in (False, True):
            with self.subTest(bound=bound):
                release, finished = threading.Event(), threading.Event()
                calls = []
                def work(payload, context):
                    calls.append(context.lease.attempt)
                    try:
                        release.wait(3)
                        return 42
                    finally:
                        finished.set()
                class Worker:
                    def work(self, payload, context):
                        return work(payload, context)
                root = retained_directory('sdk-live-callee-timeout-')
                runtime = Kernel.open_sqlite(root/'kernel', {'work': Worker().work if bound else work},
                    isolation_mode='thread', lease_seconds=90)
                try:
                    runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                        correlation_id='x', timeout_seconds=.5, payload={}))
                    result = runtime.run_once(execution_id='x')
                    self.assertEqual(result.state, 'timed_out', result.to_dict())
                    self.assertEqual(calls, [1])
                    self.assertFalse(finished.is_set())
                    release.set()
                    self.assertTrue(finished.wait(2))
                    self.assertEqual(runtime.kernel.get('x').result.to_dict(), result.result.to_dict())
                finally:
                    release.set()
                    runtime.close()

    def test_expired_monitor_refresh_confirms_live_bound_handler(self):
        entered, release = threading.Event(), threading.Event()
        observations = []
        original_monitor = HandlerContext._monitor_budget

        class Worker:
            def work(self, payload, context):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('bound handler gate was not released')
                return 42

        def monitor(context, **kwargs):
            view = original_monitor(context, **kwargs)
            observations.append(view)
            if len(observations) == 1:
                self.assertTrue(entered.wait(2))
                self.assertEqual(view.clock_status, 'trusted')
                self.assertGreater(view.remaining_work_seconds, 0)
                observation = context._last_monitor_observation
                cutoff = observation.envelope.deadline_monotonic(sample=observation.sample)
                self.assertIsNotNone(cutoff)
                time.sleep(max(0, cutoff - time.monotonic()) + .06)
            return view

        root = retained_directory('sdk-live-callee-refreshed-timeout-')
        runtime = Kernel.open_sqlite(root/'kernel', {'work': Worker().work},
            isolation_mode='thread', lease_seconds=90)
        try:
            runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                correlation_id='x', timeout_seconds=1, payload={}))
            with patch.object(HandlerContext, '_monitor_budget', monitor):
                result = runtime.run_once(execution_id='x')
            self.assertEqual(len(observations), 2)
            self.assertEqual(observations[1].clock_status, 'trusted')
            self.assertEqual(observations[1].remaining_work_seconds, 0)
            self.assertEqual(result.state, 'timed_out', result.to_dict())
            self.assertEqual(runtime.kernel.get('x').result.to_dict(), result.result.to_dict())
        finally:
            release.set()
            runtime.close()

    def test_post_return_tracer_frame_is_not_the_handler(self):
        paused, release = threading.Event(), threading.Event()
        calls, errors, results = [], [], []
        root = retained_directory('sdk-live-callee-tracer-refusal-')
        def work(payload, context):
            calls.append(1)
            anchor = sys._getframe().f_back
            def trace(frame, event, arg):
                if (frame is anchor and event == 'line' and not paused.is_set()
                        and 'value' in frame.f_locals and context._handler_invocation_active):
                    paused.set()
                    if not release.wait(3):
                        errors.append('tracer not released')
                    sys.settrace(None)
                return trace
            sys.settrace(trace)
            anchor.f_trace = trace
            return 42
        runtime = Kernel.open_sqlite(root/'kernel', {'work': work}, isolation_mode='thread')
        def drive():
            try:
                results.append(runtime.run_once(execution_id='x'))
            except BaseException as error:
                errors.append(repr(error))
        driver = threading.Thread(target=drive)
        try:
            runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                correlation_id='x', timeout_seconds=.6, payload={}))
            driver.start()
            self.assertTrue(paused.wait(2), errors)
            driver.join(2)
            self.assertFalse(driver.is_alive(), errors)
            self.assertEqual(errors, [])
            self.assertEqual(results[0].state, 'running')
            self.assertIsNone(runtime.kernel.get('x').result)
            release.set()
            with runtime._late_thread_lock:
                futures = [owner['future'] for owner in runtime._late_thread_owners.values()
                           if owner.get('future') is not None]
            for future in futures:
                future.result(timeout=2)
            final = runtime.kernel.get('x')
            if final.result is not None:
                self.assertEqual(final.result.status, 'succeeded')
                self.assertEqual(final.result.value, 42)
            self.assertEqual(calls, [1])
        finally:
            release.set()
            driver.join(3)
            runtime.close()
