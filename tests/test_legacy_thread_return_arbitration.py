"""Order real legacy return boundaries against the live expiry monitor."""
import json
import sys
import traceback
from pathlib import Path
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import HandlerExecutionError, Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from tests._acceptance_evidence import retained_directory
from tests.test_runtime_budget_outcomes import HandlerClock


class LegacyThreadReturnArbitrationTests(unittest.TestCase):
    def setUp(self):
        for name in ('registry_revision', 'handler_revision'):
            replacement = patch.object(runtime_module, name, return_value='arbitration-fixture')
            replacement.start()
            self.addCleanup(replacement.stop)

    def test_nonbusiness_or_cross_thread_budget_reads_cannot_authorize_monitor_timeout(self):
        for stage in ('entry_callback', 'other_thread'):
            with self.subTest(stage=stage):
                root = retained_directory('sdk-legacy-expiry-provenance-')
                contexts, calls, decisions = [], [], []
                release_entry = threading.Event()
                invoke = runtime_module.invoke_handler

                def expire(context):
                    with HandlerClock.sample_wall(context.budget.effective_work_deadline_at + 1):
                        context.budget

                def handler(payload, context):
                    calls.append(1)
                    contexts.append(context)
                    return 42

                def inspect_entry(handler, command, context, **kwargs):
                    original = kwargs['on_entered']
                    def entered(ctx):
                        original(ctx)
                        contexts.append(ctx)
                        if stage == 'entry_callback':
                            expire(ctx)
                        else:
                            reader_errors = []
                            def read():
                                try:
                                    expire(ctx)
                                except Exception as error:
                                    reader_errors.append(repr(error))
                            reader = threading.Thread(target=read)
                            reader.start()
                            reader.join(2)
                            self.assertFalse(reader.is_alive())
                            self.assertEqual(reader_errors, [])
                        self.assertFalse(ctx._handler_invocation_active)
                        self.assertIsNone(ctx._handler_expiry_observation)
                        # Keep the negative case genuinely pre-entry. Releasing
                        # here lets the monitor independently prove expiry in
                        # the actual callee, which is a different authority.
                        if not release_entry.wait(3):
                            raise AssertionError('pre-entry observation was not released')
                    return invoke(handler, command, context, **{**kwargs, 'on_entered': entered})

                with Kernel.open_sqlite(root / 'kernel.db', {'work': handler},
                        isolation_mode='thread', now=HandlerClock(), lease_seconds=90) as runtime:
                    original = runtime.kernel._complete_monitor_timeout
                    def monitor(*args, **kwargs):
                        decisions.append(True)
                        return original(*args, **kwargs)
                    runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                        correlation_id='x', timeout_seconds=5, payload={}))
                    with patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=monitor):
                        with patch.object(runtime_module, 'invoke_handler', side_effect=inspect_entry):
                            try:
                                result = runtime.run_once(execution_id='x')
                                self.assertEqual(calls, [])
                                self.assertEqual(decisions, [])
                            finally:
                                release_entry.set()
                            with runtime._late_thread_lock:
                                futures = [owner['future'] for owner in runtime._late_thread_owners.values()
                                           if owner.get('future') is not None]
                            for future in futures:
                                future.result(timeout=2)
                    self.assertTrue(contexts)
                    self.assertTrue(all(c._handler_expiry_observation is None for c in contexts))
                    self.assertEqual(decisions, [])
                    self.assertEqual(calls, [1])
                    (root / 'evidence.json').write_text(json.dumps({'stage': stage,
                        'returned': result.to_dict(), 'calls': calls, 'monitor_decisions': decisions}, indent=2))

    def test_foreign_read_during_actual_handler_does_not_mint_handler_observation(self):
        root = retained_directory('sdk-active-foreign-budget-read-')
        finished = threading.Event()
        facts, errors = [], []

        def handler(payload, context):
            def read():
                try:
                    with HandlerClock.sample_wall(context.budget.effective_work_deadline_at + 1):
                        view = context.budget
                    facts.append((context._handler_invocation_active,
                                  view.clock_status, view.remaining_work_seconds,
                                  context._handler_expiry_observation))
                except BaseException as error:
                    errors.append(repr(error))
            reader = threading.Thread(target=read)
            reader.start()
            reader.join(2)
            if reader.is_alive():
                errors.append('foreign reader did not finish')
            finished.set()
            return 42

        with Kernel.open_sqlite(root / 'kernel.db', {'work': handler},
                isolation_mode='thread', now=HandlerClock(), lease_seconds=90) as runtime:
            runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                correlation_id='x', timeout_seconds=5, payload={}))
            result = runtime.run_once(execution_id='x')
            self.assertTrue(finished.wait(2))
            self.assertEqual(errors, [])
            self.assertEqual(facts, [(True, 'trusted', 0, None)])
            # A live monitor may independently prove this actual callee is
            # active after expiry. The foreign read itself must mint no proof.
            (root / 'evidence.json').write_text(json.dumps({'facts': facts,
                'returned': result.to_dict(), 'errors': errors}, indent=2))

    def test_expiry_before_return_can_commit_only_from_live_monitor(self):
        root = retained_directory('sdk-legacy-expiry-before-return-')
        release, expired = threading.Event(), threading.Event()
        calls, decisions = [], []

        def handler(payload, context):
            calls.append(context.lease.attempt)
            with HandlerClock.sample_wall(context.budget.effective_work_deadline_at + 1):
                context.budget
            expired.set()
            if not release.wait(3):
                raise AssertionError('live monitor did not decide before return')
            return 42

        with Kernel.open_sqlite(root / 'kernel.db', {'work': handler},
                               isolation_mode='thread', now=HandlerClock(), lease_seconds=90) as runtime:
            original = runtime.kernel._complete_monitor_timeout

            def commit(*args, **kwargs):
                self.assertTrue(expired.wait(1))
                try:
                    result = original(*args, **kwargs)
                    decisions.append(result.to_dict())
                    return result
                finally:
                    release.set()

            runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                correlation_id='x', timeout_seconds=5, payload={}))
            try:
                with patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=commit):
                    result = runtime.run_once(execution_id='x')
                self.assertEqual(result.state, 'timed_out')
                self.assertEqual(len(decisions), 1)
                self.assertEqual(result.result.to_dict(), decisions[0]['result'])
                self.assertEqual(calls, [1])
                (root / 'evidence.json').write_text(json.dumps({'decisions': decisions,
                    'returned': result.to_dict(), 'calls': calls}, indent=2))
            finally:
                release.set()

    def test_on_time_return_or_failure_paused_before_publication_is_not_monitor_timeout(self):
        for before_callback, failure in ((False, False), (False, True), (True, False), (True, True)):
            with self.subTest(before_callback=before_callback, failure=failure):
                root = retained_directory('sdk-legacy-return-before-expiry-')
                captured, release = threading.Event(), threading.Event()
                results, errors, facts, calls = [], [], [], []

                def handler(payload, context):
                    calls.append(context.lease.attempt)
                    if failure:
                        raise HandlerExecutionError('original', 'original failure')
                    return 42

                with Kernel.open_sqlite(root / 'kernel.db', {'work': handler},
                                       isolation_mode='thread') as runtime:
                    capture = runtime_module._capture_completion_time
                    invoke = runtime_module.invoke_handler

                    def pause(outcome, context, **kwargs):
                        capture(outcome, context, **kwargs)
                        facts.append(dict(outcome))
                        captured.set()
                        if not release.wait(4):
                            raise AssertionError('return observation was not released')

                    def pause_before_callback(handler, command, context, **kwargs):
                        name = 'on_failed' if failure else 'on_returned'
                        callback = kwargs[name]
                        def paused(*args):
                            facts.append({'physical_return_before_callback': True})
                            captured.set()
                            if not release.wait(4):
                                raise AssertionError('physical return boundary was not released')
                            return callback(*args)
                        return invoke(handler, command, context, **{**kwargs, name: paused})

                    runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                        correlation_id='x', timeout_seconds=1.5, payload={}))

                    def drive():
                        try:
                            results.append(runtime.run_once(execution_id='x'))
                        except BaseException as error:
                            errors.append(repr(error))

                    driver = threading.Thread(target=drive)
                    try:
                        with (patch.object(runtime_module, 'invoke_handler', side_effect=pause_before_callback)
                              if before_callback else patch.object(runtime_module, '_capture_completion_time', side_effect=pause)):
                            driver.start()
                            reached_boundary = captured.wait(3)
                            if not reached_boundary:
                                frames = sys._current_frames()
                                try:
                                    stacks = {str(thread.ident): [
                                        {'file': frame.filename, 'line': frame.lineno, 'function': frame.name}
                                        for frame in traceback.extract_stack(frames[thread.ident], limit=16)]
                                        for thread in threading.enumerate() if thread.ident in frames}
                                finally:
                                    del frames
                                claim_blocked, claim_exclusions = runtime._diagnostic_claim_exclusions('x')
                                with runtime._diagnostic_pending_lock:
                                    diagnostic_state = {
                                        'pending_count': len(runtime._diagnostic_pending),
                                        'overflow': runtime._diagnostic_pending_overflow,
                                        'failed_execution_count': len(runtime._diagnostic_failed_executions),
                                        'unknown_handoff_count': len(runtime._diagnostic_unknown_handoffs),
                                        'finished_lifecycle_count': len(runtime._lifecycle_finished),
                                    }
                                (root / 'boundary-failure.json').write_text(json.dumps({
                                    'before_callback': before_callback, 'failure': failure,
                                    'calls': calls, 'facts': facts, 'errors': errors,
                                    'driver_alive': driver.is_alive(), 'thread_stacks': stacks,
                                    'returned': [None if r is None else r.to_dict() for r in results],
                                    'diagnostic_state': diagnostic_state,
                                    'claim_blocked': claim_blocked,
                                    'claim_exclusion_count': len(claim_exclusions),
                                    'target_excluded': 'x' in claim_exclusions,
                                    'execution': runtime.kernel.get('x').to_dict()}, indent=2))
                            self.assertTrue(reached_boundary, errors)
                            if not before_callback:
                                self.assertTrue(facts[0]['completion_time_known'], facts)
                            driver.join(2)
                            self.assertFalse(driver.is_alive(), errors)
                            self.assertEqual(errors, [])
                            self.assertIsNone(runtime.kernel.get('x').result)
                            release.set()
                        # Physical unwind may finish after run_once returned.
                        with runtime._late_thread_lock:
                            futures = [owner['future'] for owner in runtime._late_thread_owners.values()
                                       if owner.get('future') is not None]
                        for future in futures:
                            future.result(timeout=2)
                        final = runtime.kernel.get('x')
                        if final.result is not None:
                            self.assertEqual(final.result.status, 'failed' if failure else 'succeeded')
                            if failure:
                                self.assertEqual(final.result.error.code, 'original')
                            else:
                                self.assertEqual(final.result.value, 42)
                        self.assertEqual(calls, [1])
                        (root / 'evidence.json').write_text(json.dumps({'facts': facts,
                            'returned': [r.to_dict() for r in results], 'final': final.to_dict(),
                            'calls': calls, 'errors': errors}, indent=2))
                    finally:
                        release.set()
                        driver.join(3)
