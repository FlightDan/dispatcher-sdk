"""A monitor handoff must retain the returned result after the worker exits."""

import inspect
import os
import sys
import time
import tempfile
import threading
import unittest
from concurrent.futures import Future
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.context import HandlerEffects
import dispatcher_sdk.execution_kernel.runtime as runtime_module


class PendingHandoffOwnershipTests(unittest.TestCase):
    def test_interrupted_slot_release_is_not_repeated(self):
        fired = threading.Event()
        source = Path(runtime_module.__file__).read_text().splitlines()
        line = next(i for i, text in enumerate(source, 1)
                    if "self._thread_release_state[authority] = ('released', generation)" in text)
        def trace(frame, event, arg):
            if (event == 'line' and frame.f_code.co_name == '_finalize_thread'
                    and frame.f_lineno == line and not fired.is_set()):
                fired.set()
                raise KeyboardInterrupt('after semaphore release')
            return trace
        def handler(payload, context): return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'release-interrupt-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                isolation_mode='thread', max_thread_workers=1)
            runtime.submit(runtime.command('work', execution_id='release-interrupt', idempotency_key='release-interrupt',
                correlation_id='release-interrupt', timeout_seconds=10 if os.name == 'nt' else 3, payload={}))
            errors = []
            def drive():
                try: runtime.run_once(execution_id='release-interrupt')
                except BaseException as error: errors.append(error)
            previous = threading.gettrace()
            driver = threading.Thread(target=drive)
            try:
                threading.settrace(trace)
                driver.start(); self.assertTrue(fired.wait(10 if os.name == 'nt' else 4)); driver.join(10 if os.name == 'nt' else 4)
                self.assertFalse(driver.is_alive())
                for _ in range(3): runtime._release_completed_thread_slots()
                with runtime._thread_lock:
                    self.assertEqual(len(runtime._thread_release_state), 1)
                    authority, (state, generation) = next(iter(runtime._thread_release_state.items()))
                    self.assertEqual(state, 'unknown')
                    self.assertIn(authority, runtime._thread_authorities)
                self.assertEqual(runtime._thread_slots._value, 1)
                with self.assertRaises(RuntimeError): runtime.close()
                self.assertFalse(runtime._kernel_storage_closed)
            finally:
                threading.settrace(previous)
                driver.join(10 if os.name == 'nt' else 4)
                # This test injected after release returned, so its harness
                # has evidence that resolving this particular state is safe.
                with runtime._thread_lock:
                    for authority, (_, generation) in tuple(runtime._thread_release_state.items()):
                        runtime._thread_release_state[authority] = ('released', generation)
                runtime._release_completed_thread_slots()
                runtime.close()

    def test_interrupted_finalization_claim_is_retryable(self):
        fired = threading.Event()
        source = Path(runtime_module.__file__).read_text().splitlines()
        line = next(i for i, text in enumerate(source, 1)
                    if 'and not self._thread_finished(' in text)
        def trace(frame, event, arg):
            if (event == 'line' and frame.f_code.co_name == '_finalize_thread'
                    and frame.f_lineno == line and not fired.is_set()):
                fired.set()
                raise KeyboardInterrupt('after finalization reservation')
            return trace
        def handler(payload, context): return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'finalizer-interrupt-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                isolation_mode='thread', max_thread_workers=1)
            runtime.submit(runtime.command('work', execution_id='interrupt-finalizer', idempotency_key='interrupt-finalizer',
                correlation_id='interrupt-finalizer', timeout_seconds=10 if os.name == 'nt' else 3, payload={}))
            errors = []
            def drive():
                try: runtime.run_once(execution_id='interrupt-finalizer')
                except BaseException as error: errors.append(error)
            previous = threading.gettrace()
            driver = threading.Thread(target=drive)
            try:
                threading.settrace(trace)
                driver.start(); driver.join(10 if os.name == 'nt' else 4)
                self.assertTrue(fired.wait(10 if os.name == 'nt' else 3))
                self.assertFalse(driver.is_alive())
                deadline = time.monotonic() + (10 if os.name == 'nt' else 4)
                while time.monotonic() < deadline:
                    runtime._release_completed_thread_slots()
                    with runtime._thread_lock:
                        if not runtime._thread_authorities: break
                    threading.Event().wait(.02)
                with runtime._thread_lock:
                    self.assertFalse(runtime._thread_finalizing)
                    self.assertFalse(runtime._thread_authorities)
                self.assertEqual(runtime._thread_slots._value, 1)
            finally:
                threading.settrace(previous)
                driver.join(10 if os.name == 'nt' else 4); runtime.close()

    def test_cancel_after_interrupted_callback_registration_retires_owner(self):
        source = Path(runtime_module.__file__).read_text().splitlines()
        line = next(i for i, text in enumerate(source, 1)
                    if 'future.add_done_callback(worker_finished)' in text)
        def trace(frame, event, arg):
            if event == 'line' and frame.f_code.co_name == '_invoke_thread_owned' and frame.f_lineno == line:
                raise KeyboardInterrupt('before callback')
            return trace
        def handler(payload, context): return 42
        handler.__execution_kernel_revision__ = 'later-cancel-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            initial_slots = runtime._thread_slots._value
            pending = Future()
            runtime._thread_executor.submit = lambda *args, **kwargs: pending
            runtime.submit(runtime.command('work', execution_id='later-cancel', idempotency_key='later-cancel',
                correlation_id='later-cancel', timeout_seconds=15 if os.name == 'nt' else 5, payload={}))
            errors = []
            def drive():
                sys.settrace(trace)
                try: runtime.run_once(execution_id='later-cancel')
                except BaseException as error: errors.append(error)
                finally: sys.settrace(None)
            driver = threading.Thread(target=drive)
            try:
                driver.start(); driver.join(10 if os.name == 'nt' else 4)
                self.assertFalse(driver.is_alive())
                self.assertTrue(any(isinstance(error, KeyboardInterrupt) for error in errors))
                self.assertTrue(runtime._late_thread_pending())
                self.assertTrue(pending.cancel())
                deadline = time.monotonic() + (10 if os.name == 'nt' else 4)
                while (runtime._late_thread_pending() or runtime._thread_authorities) and time.monotonic() < deadline:
                    threading.Event().wait(.02)
                self.assertFalse(runtime._late_thread_pending())
                self.assertEqual(runtime._thread_slots._value, initial_slots)
                self.assertIsNone(runtime.kernel.get('later-cancel').result)
            finally:
                pending.cancel(); driver.join(10 if os.name == 'nt' else 4); runtime.close()

    def test_interrupted_cancelled_submission_releases_slot_once(self):
        source = Path(runtime_module.__file__).read_text().splitlines()
        line = next(i for i, text in enumerate(source, 1)
                    if 'future.add_done_callback(worker_finished)' in text)
        def trace(frame, event, arg):
            if event == 'line' and frame.f_code.co_name == '_invoke_thread_owned' and frame.f_lineno == line:
                raise KeyboardInterrupt('before callback')
            return trace
        def handler(payload, context): return 42
        handler.__execution_kernel_revision__ = 'interrupted-cancel-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            initial_slots = runtime._thread_slots._value
            def cancelled_submit(*args, **kwargs):
                future = Future(); future.cancel(); return future
            runtime._thread_executor.submit = cancelled_submit
            runtime.submit(runtime.command('work', execution_id='interrupt-cancel', idempotency_key='interrupt-cancel',
                correlation_id='interrupt-cancel', timeout_seconds=15 if os.name == 'nt' else 5, payload={}))
            errors = []
            def drive():
                sys.settrace(trace)
                try: runtime.run_once(execution_id='interrupt-cancel')
                except BaseException as error: errors.append(error)
                finally: sys.settrace(None)
            driver = threading.Thread(target=drive)
            try:
                driver.start(); driver.join(10 if os.name == 'nt' else 4)
                self.assertFalse(driver.is_alive())
                self.assertTrue(any(isinstance(error, KeyboardInterrupt) for error in errors))
                self.assertEqual(runtime._thread_slots._value, initial_slots)
                self.assertFalse(runtime._late_thread_pending())
                with runtime._thread_lock: self.assertFalse(runtime._thread_authorities)
            finally:
                driver.join(10 if os.name == 'nt' else 4); runtime.close()

    def test_cancelled_before_start_releases_slot_once(self):
        called = threading.Event()
        def handler(payload, context): called.set(); return 42
        handler.__execution_kernel_revision__ = 'cancel-before-start-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            runtime._handler_start_timeout = lambda: 1.5 if os.name == 'nt' else .1
            initial_slots = runtime._thread_slots._value
            def cancelled_submit(*args, **kwargs):
                future = Future()
                self.assertTrue(future.cancel())
                return future
            runtime._thread_executor.submit = cancelled_submit
            runtime.submit(runtime.command('work', execution_id='cancelled-worker', idempotency_key='cancelled-worker',
                correlation_id='cancelled-worker', timeout_seconds=1.0 if os.name == 'nt' else .2, payload={}))
            try:
                runtime.run_once(execution_id='cancelled-worker')
                self.assertFalse(called.is_set())
                self.assertEqual(runtime._thread_slots._value, initial_slots)
                with runtime._thread_lock:
                    self.assertFalse(runtime._thread_authorities)
            finally:
                runtime.close()

    def test_ambiguous_submit_retains_slot_without_future_evidence(self):
        entered, release, called, submitted = threading.Event(), threading.Event(), threading.Event(), []
        def handler(payload, context): called.set(); return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'ambiguous-submit-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            original_submit = runtime._thread_executor.submit
            initial_slots = runtime._thread_slots._value
            def ambiguous_submit(fn, *args, **kwargs):
                def blocked():
                    entered.set()
                    if not release.wait(12 if os.name == 'nt' else 6): raise TimeoutError('worker release missing')
                    return fn(*args, **kwargs)
                submitted.append(original_submit(blocked))
                if not entered.wait(8 if os.name == 'nt' else 3): raise TimeoutError('worker did not start')
                raise KeyboardInterrupt('submit acknowledgement lost')
            runtime._thread_executor.submit = ambiguous_submit
            runtime.submit(runtime.command('work', execution_id='ambiguous-submit', idempotency_key='ambiguous-submit',
                correlation_id='ambiguous-submit', timeout_seconds=10 if os.name == 'nt' else 5, payload={}))
            errors = []
            def drive():
                try: runtime.run_once(execution_id='ambiguous-submit')
                except BaseException as error: errors.append(error)
            driver = threading.Thread(target=drive)
            try:
                driver.start(); driver.join(10 if os.name == 'nt' else 4)
                self.assertFalse(driver.is_alive())
                self.assertTrue(any(isinstance(error, KeyboardInterrupt) for error in errors))
                self.assertTrue(entered.is_set())
                self.assertEqual(runtime._thread_slots._value, initial_slots - 1)
                self.assertTrue(runtime._late_thread_pending())
                with self.assertRaises(RuntimeError): runtime.close()
                self.assertFalse(runtime._kernel_storage_closed)
                release.set()
                submitted[0].result(timeout=8 if os.name == 'nt' else 4)
                # The caller never received the Future, so even after the
                # worker returns the runtime must retain unknown ownership.
                self.assertTrue(runtime._late_thread_pending())
                self.assertEqual(runtime._thread_slots._value, initial_slots - 1)
                # The test harness possesses the actual Future and supplies
                # that positive completion evidence solely for cleanup.
                with runtime._late_thread_lock:
                    next(iter(runtime._late_thread_owners.values()))['future'] = submitted[0]
                # Completion capability cleanup has its own exact owner. The
                # deliberately lost submit return did not publish its Future
                # there either; provide the same positive evidence to both
                # retained obligations, without treating worker_done as proof.
                with runtime._thread_lock:
                    obligation = next(iter(runtime._completion_owner_cleanup.values()))
                    obligation['future'] = submitted[0]
                    obligation['owner'].future = submitted[0]
                deadline = time.monotonic() + (8 if os.name == 'nt' else 4)
                while (runtime._late_thread_pending() or runtime._thread_authorities) and time.monotonic() < deadline:
                    threading.Event().wait(.02)
                self.assertFalse(called.is_set())
                self.assertFalse(runtime._late_thread_pending())
                runtime.close()
                self.assertEqual(runtime._thread_slots._value, initial_slots)
            finally:
                release.set(); driver.join(10 if os.name == 'nt' else 4)
                if not runtime._kernel_storage_closed: runtime.close()

    def test_interrupted_stop_transfer_keeps_late_fact(self):
        entered, release, handler_ident = threading.Event(), threading.Event(), []
        def handler(payload, context):
            handler_ident.append(threading.get_ident())
            return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'interrupt-stop-transfer-v1'
        original = HandlerEffects.effect_ids.fget
        def delayed(effects):
            if handler_ident and threading.get_ident() == handler_ident[0] and not entered.is_set():
                entered.set()
                if not release.wait(15 if os.name == 'nt' else 6): raise TimeoutError('effect collection release missing')
            return original(effects)
        source = Path(runtime_module.__file__).read_text().splitlines()
        stop_comment = next(i for i, text in enumerate(source, 1)
                            if 'A running worker may still be collecting' in text)
        line = next(i for i, text in enumerate(source, 1)
                    if i > stop_comment and text.strip() == 'transfer_late()')
        def trace(frame, event, arg):
            if event == 'line' and frame.f_code.co_name == '_invoke_thread_owned' and frame.f_lineno == line:
                raise KeyboardInterrupt('before stop transfer')
            return trace
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            runtime.submit(runtime.command('work', execution_id='interrupt-stop', idempotency_key='interrupt-stop',
                correlation_id='interrupt-stop', timeout_seconds=15 if os.name == 'nt' else 5, payload={}))
            errors = []
            def drive():
                sys.settrace(trace)
                try: runtime.run_once(execution_id='interrupt-stop')
                except BaseException as error: errors.append(error)
                finally: sys.settrace(None)
            driver = threading.Thread(target=drive)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(delayed)):
                    driver.start(); self.assertTrue(entered.wait(10 if os.name == 'nt' else 3))
                    runtime.request_stop(); driver.join(10 if os.name == 'nt' else 3)
                    self.assertFalse(driver.is_alive())
                    self.assertTrue(any(isinstance(error, KeyboardInterrupt) for error in errors))
                    self.assertTrue(runtime._late_thread_pending())
                    release.set()
                    deadline = time.monotonic() + (10 if os.name == 'nt' else 4)
                    while runtime._late_thread_pending() and time.monotonic() < deadline:
                        threading.Event().wait(.02)
                records = runtime._settlement_journal.inspect('interrupt-stop', timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertEqual(len(records), 1)
                self.assertEqual(records[0]['deferred']['kind'], 'late_thread_fact')
                self.assertEqual(records[0]['deferred']['outcome']['value'], {'actual': 'value'})
                self.assertIsNone(runtime.kernel.get('interrupt-stop').result)
            finally:
                release.set(); driver.join(10 if os.name == 'nt' else 4); runtime.close()

    def test_interruption_after_lifecycle_acquisition_releases_lock(self):
        fired = threading.Event()
        source = Path(runtime_module.__file__).read_text().splitlines()
        line = next(i for i, text in enumerate(source, 1)
                    if 'candidate_outcome = dict(result)' in text)
        def trace(frame, event, arg):
            if event == 'line' and frame.f_code.co_name == 'invoke_started' and frame.f_lineno == line:
                fired.set()
                raise KeyboardInterrupt('after lifecycle acquisition')
            return trace
        def handler(payload, context): return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'early-lock-interrupt-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            runtime.submit(runtime.command('work', execution_id='interrupt-lock', idempotency_key='interrupt-lock',
                correlation_id='interrupt-lock', timeout_seconds=15 if os.name == 'nt' else 5, payload={}))
            errors = []
            def drive():
                try: runtime.run_once(execution_id='interrupt-lock')
                except BaseException as error: errors.append(error)
            previous = threading.gettrace()
            driver = threading.Thread(target=drive)
            try:
                threading.settrace(trace)
                driver.start(); self.assertTrue(fired.wait(10 if os.name == 'nt' else 3)); driver.join(10 if os.name == 'nt' else 3)
                self.assertFalse(driver.is_alive())
                self.assertTrue(any(isinstance(error, KeyboardInterrupt) for error in errors))
                self.assertTrue(runtime._lifecycle_lock.acquire(timeout=.2))
                runtime._lifecycle_lock.release()
            finally:
                threading.settrace(previous)
                driver.join(10 if os.name == 'nt' else 4)
                # The interrupted worker published an exception rather than a
                # result; the runtime deliberately retains that unknown owner.
                # Retire this test-only admission after asserting the boundary.
                with runtime._late_thread_lock:
                    owners = tuple(runtime._late_thread_owners.values())
                    runtime._late_thread_owners.clear()
                for owner in owners:
                    runtime._pending_settlements.finish(owner['admission'])
                runtime.close()

    def test_early_completion_does_not_wait_for_lifecycle_admission(self):
        entered, proceed = threading.Event(), threading.Event()
        def handler(payload, context): return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'early-lifecycle-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            original = runtime.kernel.effect_ids_for_attempt
            def delayed(*args, **kwargs):
                value = original(*args, **kwargs)
                frame = inspect.currentframe().f_back
                if frame.f_code.co_name == 'invoke_started':
                    entered.set()
                    if not proceed.wait(10 if os.name == 'nt' else 4): raise TimeoutError('lifecycle release missing')
                return value
            runtime.kernel.effect_ids_for_attempt = delayed
            runtime.submit(runtime.command('work', execution_id='early-lock', idempotency_key='early-lock',
                correlation_id='early-lock', timeout_seconds=10 if os.name == 'nt' else 5, payload={}))
            errors, returned = [], []
            def drive():
                try: returned.append(runtime.run_once(execution_id='early-lock'))
                except BaseException as error: errors.append(error)
            driver = threading.Thread(target=drive)
            try:
                driver.start(); self.assertTrue(entered.wait(8 if os.name == 'nt' else 3))
                with runtime._lifecycle_lock:
                    proceed.set(); driver.join(6 if os.name == 'nt' else 2)
                    self.assertFalse(driver.is_alive())
                    self.assertFalse(errors)
                    self.assertIsNone(returned[0].result)
                deadline = time.monotonic() + (8 if os.name == 'nt' else 3)
                while time.monotonic() < deadline:
                    runtime.recover_completions(timeout_seconds=1.0 if os.name == 'nt' else .5)
                    current = runtime.kernel.get('early-lock')
                    if current.result is not None: break
                self.assertEqual(current.result.value, {'actual': 'value'})
            finally:
                proceed.set(); driver.join(8 if os.name == 'nt' else 4); runtime.close()

    def test_stop_during_post_return_effect_collection_retains_fact(self):
        entered, release, handler_ident = threading.Event(), threading.Event(), []
        def handler(payload, context):
            handler_ident.append(threading.get_ident())
            return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'late-stop-effect-v1'
        original = HandlerEffects.effect_ids.fget
        def delayed(effects):
            if handler_ident and threading.get_ident() == handler_ident[0] and not entered.is_set():
                entered.set()
                if not release.wait(12 if os.name == 'nt' else 6): raise TimeoutError('effect collection release missing')
            return original(effects)
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            runtime.submit(runtime.command('work', execution_id='stop-effects', idempotency_key='stop-effects',
                correlation_id='stop-effects', timeout_seconds=10 if os.name == 'nt' else 5, payload={}))
            errors = []
            def drive():
                try: runtime.run_once(execution_id='stop-effects')
                except BaseException as error: errors.append(error)
            driver = threading.Thread(target=drive)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(delayed)):
                    driver.start(); self.assertTrue(entered.wait(8 if os.name == 'nt' else 3))
                    runtime.request_stop(); driver.join(8 if os.name == 'nt' else 3)
                    self.assertFalse(driver.is_alive())
                    self.assertTrue(runtime._late_thread_pending())
                    release.set()
                    deadline = time.monotonic() + (8 if os.name == 'nt' else 4)
                    while runtime._late_thread_pending() and time.monotonic() < deadline:
                        threading.Event().wait(.02)
                self.assertFalse(errors)
                records = runtime._settlement_journal.inspect('stop-effects', timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertEqual(records[0]['deferred']['kind'], 'late_thread_fact')
                self.assertEqual(records[0]['deferred']['outcome']['value'], {'actual': 'value'})
                self.assertIsNone(runtime.kernel.get('stop-effects').result)
            finally:
                release.set(); driver.join(8 if os.name == 'nt' else 4); runtime.close()

    def test_interrupted_worker_first_transfer_keeps_original_owner(self):
        from pathlib import Path as P
        entered, release, transfer, proceed, ended = (threading.Event() for _ in range(5))
        class Gate:
            def __init__(self): self.lock = threading.Lock()
            def __enter__(self):
                if inspect.currentframe().f_back.f_code.co_name == 'transfer_late':
                    transfer.set()
                    if not proceed.wait(15 if os.name == 'nt' else 6): raise TimeoutError('transfer release missing')
                self.lock.acquire(); return self
            def __exit__(self, *args): self.lock.release()
            def acquire(self, *args, **kwargs): return self.lock.acquire(*args, **kwargs)
            def release(self): self.lock.release()
        def handler(payload, context): return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'late-interrupted-transfer-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(P(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            runtime._late_thread_lock = Gate()
            capture, finished = runtime_module._capture_completion_time, runtime._thread_finished
            def delayed(outcome, context):
                frame = inspect.currentframe()
                while frame is not None and frame.f_code.co_name != 'invoke_started': frame = frame.f_back
                with frame.f_locals['completion_gate']:
                    entered.set()
                    if not release.wait(15 if os.name == 'nt' else 6): raise TimeoutError('capture release missing')
                return capture(outcome, context)
            def on_finished(*args, **kwargs):
                try: return finished(*args, **kwargs)
                finally: ended.set()
            runtime._thread_finished = on_finished
            runtime.submit(runtime.command('work', execution_id='interrupted', idempotency_key='interrupted',
                correlation_id='interrupted', timeout_seconds=3.5 if os.name == 'nt' else 1.5, payload={}))
            line = next(i for i, text in enumerate(P(runtime_module.__file__).read_text().splitlines(), 1)
                        if "late_handoff['completion'] = completion" in text)
            errors = []
            def trace(frame, event, arg):
                if event == 'line' and frame.f_code.co_name == 'transfer_late' and frame.f_lineno == line:
                    raise KeyboardInterrupt('transfer interruption')
                return trace
            def drive():
                sys.settrace(trace)
                try: runtime.run_once(execution_id='interrupted')
                except BaseException as error: errors.append(error)
                finally: sys.settrace(None)
            driver = threading.Thread(target=drive)
            try:
                with patch.object(runtime_module, '_capture_completion_time', delayed):
                    driver.start(); self.assertTrue(entered.wait(10 if os.name == 'nt' else 3)); self.assertTrue(transfer.wait(10 if os.name == 'nt' else 4))
                    release.set(); self.assertTrue(ended.wait(10 if os.name == 'nt' else 4)); proceed.set(); driver.join(10 if os.name == 'nt' else 4)
                    self.assertFalse(driver.is_alive())
                self.assertTrue(any(isinstance(error, KeyboardInterrupt) for error in errors))
                deadline = time.monotonic() + (10 if os.name == 'nt' else 4)
                while (runtime._late_thread_pending() or runtime._thread_authorities) and time.monotonic() < deadline:
                    threading.Event().wait(.02)
                records = runtime._settlement_journal.inspect('interrupted', timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertTrue(records or runtime._late_thread_pending() or runtime._pending_settlements.identities())
            finally:
                release.set(); proceed.set(); driver.join(10 if os.name == 'nt' else 4)
                runtime._retry_late_thread_handoffs(); runtime.close()

    def test_stop_during_completion_gate_transfers_factual_owner(self):
        entered, release, ended = threading.Event(), threading.Event(), threading.Event()
        def handler(payload, context): return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'late-handoff-stop-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            capture, finished = runtime_module._capture_completion_time, runtime._thread_finished
            def delayed(outcome, context):
                frame = inspect.currentframe()
                while frame is not None and frame.f_code.co_name != 'invoke_started': frame = frame.f_back
                with frame.f_locals['completion_gate']:
                    entered.set()
                    if not release.wait(12 if os.name == 'nt' else 6): raise TimeoutError('capture release missing')
                return capture(outcome, context)
            def on_finished(*args, **kwargs):
                try: return finished(*args, **kwargs)
                finally: ended.set()
            runtime._thread_finished = on_finished
            runtime.submit(runtime.command('work', execution_id='late-stop', idempotency_key='late-stop',
                correlation_id='late-stop', timeout_seconds=10 if os.name == 'nt' else 5, payload={}))
            errors = []
            def drive():
                try: runtime.run_once(execution_id='late-stop')
                except BaseException as error: errors.append(error)
            driver = threading.Thread(target=drive)
            try:
                with patch.object(runtime_module, '_capture_completion_time', delayed):
                    driver.start()
                    self.assertTrue(entered.wait(8 if os.name == 'nt' else 3))
                    try: runtime.request_stop()
                    except RuntimeError: pass
                    driver.join(8 if os.name == 'nt' else 4)
                    self.assertFalse(driver.is_alive())
                    self.assertTrue(runtime._late_thread_pending())
                    release.set()
                    self.assertTrue(ended.wait(8 if os.name == 'nt' else 4))
                self.assertFalse(errors)
                runtime._retry_late_thread_handoffs()
                self.assertFalse(runtime._late_thread_pending())
                self.assertTrue(runtime._settlement_journal.inspect('late-stop', timeout_seconds=5 if os.name == 'nt' else 1)
                                or runtime._pending_settlements.identities())
            finally:
                release.set(); driver.join(8 if os.name == 'nt' else 4)
                runtime._retry_late_thread_handoffs()
                runtime.close()

    def test_worker_finishes_before_foreground_transfer(self):
        entered, release, transfer, allow_transfer, ended = (threading.Event() for _ in range(5))
        class TransferGate:
            def __init__(self): self.lock = threading.Lock()
            def __enter__(self):
                if inspect.currentframe().f_back.f_code.co_name == 'transfer_late':
                    transfer.set()
                    if not allow_transfer.wait(15): raise TimeoutError('transfer release missing')
                self.lock.acquire()
                return self
            def __exit__(self, *args): self.lock.release()
            def acquire(self, *args, **kwargs): return self.lock.acquire(*args, **kwargs)
            def release(self): self.lock.release()
        def handler(payload, context): return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'late-worker-first-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            runtime._late_thread_lock = TransferGate()
            capture, finished = runtime_module._capture_completion_time, runtime._thread_finished
            def delayed(outcome, context):
                frame = inspect.currentframe()
                while frame is not None and frame.f_code.co_name != 'invoke_started': frame = frame.f_back
                with frame.f_locals['completion_gate']:
                    entered.set()
                    if not release.wait(15): raise TimeoutError('capture release missing')
                return capture(outcome, context)
            def on_finished(*args, **kwargs):
                try: return finished(*args, **kwargs)
                finally: ended.set()
            runtime._thread_finished = on_finished
            runtime.submit(runtime.command('work', execution_id='worker-first', idempotency_key='worker-first',
                correlation_id='worker-first', timeout_seconds=1.5, payload={}))
            errors = []
            def drive():
                try: runtime.run_once(execution_id='worker-first')
                except BaseException as error: errors.append(error)
            driver = threading.Thread(target=drive)
            try:
                with patch.object(runtime_module, '_capture_completion_time', delayed):
                    driver.start()
                    self.assertTrue(entered.wait(8))
                    self.assertTrue(transfer.wait(8))
                    release.set()
                    self.assertTrue(ended.wait(10), 'worker must end before transfer')
                    runtime.request_stop()
                    allow_transfer.set()
                    driver.join(10)
                    self.assertFalse(driver.is_alive())
                self.assertFalse(errors)
                deadline = time.monotonic() + 10
                while (runtime._late_thread_pending() or runtime._thread_authorities) and time.monotonic() < deadline:
                    threading.Event().wait(.02)
                self.assertFalse(runtime._late_thread_pending())
                records = runtime._settlement_journal.inspect('worker-first', timeout_seconds=5 if os.name == 'nt' else 1)
                self.assertTrue(records or runtime._pending_settlements.identities()
                                or runtime.kernel.get('worker-first').result is not None)
            finally:
                release.set(); allow_transfer.set(); driver.join(10)
                runtime._retry_late_thread_handoffs()
                runtime.close()

    def test_close_retains_owner_until_worker_finishes(self):
        entered, release, ended = threading.Event(), threading.Event(), threading.Event()
        def handler(payload, context):
            return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'late-handoff-close-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread')
            capture, finished = runtime_module._capture_completion_time, runtime._thread_finished
            def delayed(outcome, context):
                frame = inspect.currentframe()
                while frame is not None and frame.f_code.co_name != 'invoke_started':
                    frame = frame.f_back
                with frame.f_locals['completion_gate']:
                    entered.set()
                    if not release.wait(12 if os.name == 'nt' else 8): raise TimeoutError('capture release missing')
                return capture(outcome, context)
            def on_finished(*args, **kwargs):
                try: return finished(*args, **kwargs)
                finally: ended.set()
            runtime._thread_finished = on_finished
            runtime.submit(runtime.command('work', execution_id='late-close', idempotency_key='late-close',
                correlation_id='late-close', timeout_seconds=2.5 if os.name == 'nt' else 1.5, payload={}))
            driver = threading.Thread(target=lambda: runtime.run_once(execution_id='late-close'))
            try:
                with patch.object(runtime_module, '_capture_completion_time', delayed):
                    driver.start()
                    self.assertTrue(entered.wait(8 if os.name == 'nt' else 3))
                    driver.join(8 if os.name == 'nt' else 4)
                    self.assertFalse(driver.is_alive())
                    self.assertTrue(runtime._late_thread_pending())
                    with self.assertRaises(RuntimeError): runtime.close()
                    self.assertFalse(runtime._kernel_storage_closed)
                    release.set()
                    self.assertTrue(ended.wait(8 if os.name == 'nt' else 4))
                runtime._retry_late_thread_handoffs()
                self.assertFalse(runtime._late_thread_pending())
                runtime.close()
            finally:
                release.set()
                driver.join(8 if os.name == 'nt' else 4)
                if not runtime._kernel_storage_closed:
                    runtime._retry_late_thread_handoffs()
                    runtime.close()

    def test_failed_late_handoff_keeps_admission_and_blocks_close(self):
        entered, release, ended = threading.Event(), threading.Event(), threading.Event()
        errors = []
        def handler(payload, context):
            return {'actual': 'value'}
        handler.__execution_kernel_revision__ = 'late-handoff-failure-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                                         isolation_mode='thread', max_thread_workers=1)
            original_capture = runtime_module._capture_completion_time
            original_settle, original_finished = runtime._settle_outcome, runtime._thread_finished
            def delayed(outcome, context):
                frame = inspect.currentframe()
                while frame is not None and frame.f_code.co_name != 'invoke_started':
                    frame = frame.f_back
                with frame.f_locals['completion_gate']:
                    entered.set()
                    if not release.wait(12 if os.name == 'nt' else 6):
                        raise TimeoutError('capture release missing')
                return original_capture(outcome, context)
            def settle(*args, **kwargs):
                if kwargs.get('fact_only'):
                    raise OSError('injected late handoff failure')
                return original_settle(*args, **kwargs)
            def finished(*args, **kwargs):
                try: return original_finished(*args, **kwargs)
                finally: ended.set()
            runtime._settle_outcome, runtime._thread_finished = settle, finished
            runtime.submit(runtime.command('work', execution_id='late-fail', idempotency_key='late-fail',
                correlation_id='late-fail', timeout_seconds=2.5 if os.name == 'nt' else 1.5, payload={}))
            def drive():
                try: runtime.run_once(execution_id='late-fail')
                except BaseException as error: errors.append(error)
            driver = threading.Thread(target=drive)
            try:
                with patch.object(runtime_module, '_capture_completion_time', delayed):
                    driver.start()
                    self.assertTrue(entered.wait(8 if os.name == 'nt' else 3))
                    driver.join(8 if os.name == 'nt' else 4)
                    self.assertFalse(driver.is_alive())
                    self.assertTrue(runtime._late_thread_pending())
                    release.set()
                    self.assertTrue(ended.wait(8 if os.name == 'nt' else 4))
                self.assertFalse(errors)
                self.assertTrue(runtime._late_thread_pending())
                with self.assertRaisesRegex(RuntimeError, 'outcomes not yet durably persisted'):
                    runtime.close()
                self.assertFalse(runtime._kernel_storage_closed)
                runtime._settle_outcome = original_settle
                runtime._retry_late_thread_handoffs()
                self.assertFalse(runtime._late_thread_pending())
                runtime.close()
            finally:
                release.set()
                driver.join(8 if os.name == 'nt' else 4)
                if not runtime._kernel_storage_closed:
                    runtime._settle_outcome = original_settle
                    runtime._retry_late_thread_handoffs()
                    runtime.close()

    def test_pending_handoff_keeps_an_owner_after_worker_exit(self):
        capture_entered = threading.Event()
        release_capture = threading.Event()
        worker_exited = threading.Event()
        monitor_outcomes = []
        driver_errors = []

        def handler(payload, context):
            return {"actual": "value"}

        handler.__execution_kernel_revision__ = "pending-handoff-ownership-v1"
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / "kernel.sqlite", {"work": handler},
                                         isolation_mode="thread", max_thread_workers=1)
            original_capture = runtime_module._capture_completion_time
            original_finished = runtime._thread_finished
            original_invoke = runtime._invoke_thread

            def delayed_capture(outcome, context):
                # Simulate a monitor observing a completion handoff in flight;
                # hold the actual worker's gate, rather than mocking the monitor.
                frame = inspect.currentframe()
                while frame is not None and frame.f_code.co_name != "invoke_started":
                    frame = frame.f_back
                if frame is None:
                    raise AssertionError("capture did not execute in the Runtime worker")
                with frame.f_locals["completion_gate"]:
                    capture_entered.set()
                    if not release_capture.wait(12 if os.name == 'nt' else 6):
                        raise TimeoutError("test did not release completion capture")
                return original_capture(outcome, context)

            def finished(*args, **kwargs):
                try:
                    return original_finished(*args, **kwargs)
                finally:
                    worker_exited.set()

            def invoke(*args, **kwargs):
                result = original_invoke(*args, **kwargs)
                monitor_outcomes.append(result)
                return result

            runtime._thread_finished = finished
            runtime._invoke_thread = invoke
            runtime.submit(runtime.command("work", execution_id="pending-handoff",
                idempotency_key="pending-handoff", correlation_id="pending-handoff",
                timeout_seconds=2.5 if os.name == 'nt' else 1.5, payload={}))

            def drive():
                try:
                    runtime.run_once(execution_id="pending-handoff")
                except BaseException as error:
                    driver_errors.append(error)

            driver = threading.Thread(target=drive)
            records = []
            pending = ()
            snapshot = None
            try:
                with patch.object(runtime_module, "_capture_completion_time", delayed_capture):
                    driver.start()
                    self.assertTrue(capture_entered.wait(8 if os.name == 'nt' else 3))
                    driver.join(8 if os.name == 'nt' else 4)
                    self.assertFalse(driver.is_alive())
                    self.assertEqual("completion_handoff_pending", monitor_outcomes[0]["reason"])
                    release_capture.set()
                    self.assertTrue(worker_exited.wait(8 if os.name == 'nt' else 4))
                    snapshot = runtime.kernel.get("pending-handoff")
                    records = runtime._settlement_journal.inspect("pending-handoff", timeout_seconds=5 if os.name == 'nt' else 1)
                    pending = runtime._pending_settlements.identities()
                    if records and snapshot.result is None:
                        self.assertEqual(records[0]['deferred']['kind'], 'late_thread_fact')
                        reports = runtime.recover_completions(timeout_seconds=3 if os.name == 'nt' else 1)
                        self.assertTrue(any(item.get('state') == 'unknown' and
                            item.get('error') == 'late thread completion authority is unconfirmed' for item in reports))
                        self.assertIsNone(runtime.kernel.get('pending-handoff').result)
            finally:
                release_capture.set()
                driver.join(8 if os.name == 'nt' else 4)
                runtime.close()
            self.assertEqual([], driver_errors)
            self.assertTrue(records or pending or snapshot.result is not None,
                            "physical worker exited with no receipt, pending owner, or Kernel result")


if __name__ == "__main__":
    unittest.main()
