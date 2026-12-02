"""Thread Runtime samples successful returns before effect-list collection."""
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.context import HandlerEffects
from dispatcher_sdk.execution_kernel._process_runtime import _invoke_handler
import dispatcher_sdk.execution_kernel.runtime as runtime_module


class ReturnObservationBoundaryTests(unittest.TestCase):
    def test_capture_precedes_effect_collection_and_slot_stays_owned(self):
        with tempfile.TemporaryDirectory() as directory:
            returned, captured, collecting, release = (threading.Event() for _ in range(4))
            failures = []
            observation = {}
            def handler(payload, context):
                context.effects.execute_once('effect', 'call', {}, lambda: 'done')
                returned.set()
                return {'ok': True}
            handler.__execution_kernel_revision__ = 'return-observation-test-v1'
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel', {'work': handler},
                isolation_mode='thread', max_thread_workers=1)
            original_effects = HandlerEffects.effect_ids.fget
            original_capture = runtime_module._capture_completion_time
            def capture(outcome, context):
                original_capture(outcome, context)
                observation.update(outcome)
                captured.set()
            def delayed(effects):
                if returned.is_set() and threading.current_thread().name.startswith('execution-kernel'):
                    collecting.set()
                    if not release.wait(5):
                        raise TimeoutError('effect collection remained blocked')
                return original_effects(effects)
            runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                correlation_id='job', timeout_seconds=10, payload={}))
            def drive():
                try:
                    runtime.run_once(execution_id='job')
                except BaseException as error:
                    failures.append(error)
            driver = threading.Thread(target=drive)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(delayed)), \
                        patch.object(runtime_module, '_capture_completion_time', capture):
                    driver.start()
                    self.assertTrue(collecting.wait(5))
                    self.assertTrue(captured.is_set())
                    self.assertNotEqual('succeeded', runtime.kernel.get('job').state)
                    self.assertFalse(runtime._thread_slots.acquire(blocking=False))
                    release.set()
                    driver.join(5)
                    self.assertFalse(driver.is_alive())
                    snapshot = runtime.kernel.get('job')
                    self.assertEqual('succeeded', snapshot.state)
                    self.assertEqual(['effect'], snapshot.result.effect_ids)
                    self.assertTrue(observation['completion_time_known'])
                    self.assertEqual(observation['completed_at'], snapshot.result.completed_at)
            finally:
                release.set()
                driver.join(5)
                runtime.close()
            self.assertEqual([], failures)

    def test_return_callback_exception_does_not_become_business_error(self):
        class Context:
            effects = type('Effects', (), {'effect_ids': []})()
            def _enter_handler(self):
                pass
        command = type('Command', (), {'payload': {}})()
        failure = RuntimeError('return callback failed')
        def broken(value):
            raise failure
        with self.assertRaises(RuntimeError) as caught:
            _invoke_handler(lambda payload, context: 'ok', command, Context(), on_returned=broken)
        self.assertIs(failure, caught.exception)

    def test_effect_collection_failure_has_same_classification_with_callback(self):
        class Effects:
            calls = 0

            @property
            def effect_ids(self):
                self.calls += 1
                if self.calls == 1:
                    raise RuntimeError('collection failed')
                return ['recorded']

        class Context:
            def __init__(self):
                self.effects = Effects()

            def _enter_handler(self):
                pass

        command = type('Command', (), {'payload': {}})()
        handler = lambda payload, context: 'ok'
        legacy = _invoke_handler(handler, command, Context())
        seen = []
        observed = _invoke_handler(handler, command, Context(), on_returned=seen.append)
        self.assertEqual(legacy, observed)
        self.assertEqual('handler_error', observed['code'])
        self.assertEqual(['recorded'], observed['effect_ids'])
        self.assertIs(observed, seen[0])

    def test_runtime_collection_failure_keeps_completion_unknown(self):
        with tempfile.TemporaryDirectory() as directory:
            returned = threading.Event()
            captures, published, collection_calls = [], [], []

            def handler(payload, context):
                returned.set()
                return {'ok': True}

            handler.__execution_kernel_revision__ = 'return-collection-error-v1'
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel', {'work': handler},
                isolation_mode='thread', max_thread_workers=1)
            original_effects = HandlerEffects.effect_ids.fget
            original_capture = runtime_module._capture_completion_time
            original_publish = runtime_module.Future.set_result

            def effects(effects_instance):
                if returned.is_set() and threading.current_thread().name.startswith('execution-kernel'):
                    collection_calls.append(1)
                    if len(collection_calls) == 1:
                        raise RuntimeError('one-shot collection failure')
                return original_effects(effects_instance)

            def capture(outcome, context):
                original_capture(outcome, context)
                captures.append(dict(outcome))

            def publish(future, outcome):
                original_publish(future, outcome)
                if (isinstance(outcome, dict) and outcome.get('code') == 'handler_error'
                        and not any(item is outcome for item in published)):
                    published.append(outcome)

            try:
                runtime.submit(runtime.command('work', execution_id='collection-error',
                    idempotency_key='collection-error', correlation_id='collection-error',
                    timeout_seconds=10, payload={}))
                with patch.object(HandlerEffects, 'effect_ids', property(effects)), \
                        patch.object(runtime_module, '_capture_completion_time', capture), \
                        patch.object(runtime_module.Future, 'set_result', publish):
                    runtime.run_once(execution_id='collection-error')
                self.assertEqual(1, len(captures))
                self.assertEqual('ok', captures[0]['kind'])
                self.assertTrue(captures[0]['completion_time_known'])
                self.assertGreaterEqual(len(collection_calls), 2)
                self.assertEqual(1, len(published))
                self.assertEqual('one-shot collection failure', published[0]['message'])
                self.assertEqual({'exception_type': 'RuntimeError'}, published[0]['details'])
                self.assertFalse(published[0]['completion_time_known'])
                self.assertNotIn('completed_at', published[0])
                self.assertNotIn('completion_clock_proof', published[0])
                runtime._persist_pending_settlements(
                    time.monotonic() + (5.0 if os.name == 'nt' else 1.0),
                    limit=64,
                )
                records = runtime._settlement_journal.inspect(
                    'collection-error',
                    timeout_seconds=5.0 if os.name == 'nt' else .5,
                )
                self.assertEqual(1, len(records))
                self.assertEqual('completion_time_unknown', records[0]['deferred']['kind'])
                self.assertEqual('handler_error', records[0]['deferred']['outcome']['code'])
                self.assertFalse(records[0]['deferred']['outcome']['completion_time_known'])
                self.assertNotIn('completed_at', records[0]['deferred']['outcome'])
                self.assertIsNone(runtime.kernel.get('collection-error').result)
                self.assertTrue(runtime._thread_slots.acquire(blocking=False))
                runtime._thread_slots.release()
            finally:
                runtime.close()
