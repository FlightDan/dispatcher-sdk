"""A submitted physical worker owns its slot even if its caller is interrupted."""

import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from dispatcher_sdk.execution_kernel import Kernel
import dispatcher_sdk.execution_kernel.runtime as runtime_module


class SubmitInterruptionOwnershipTests(unittest.TestCase):
    def _check_interruption(self, *, during_registration):
        worker_started, release = threading.Event(), threading.Event()
        handler_entered = threading.Event()
        errors = []
        interruption = KeyboardInterrupt('injected submit interruption')

        def interrupt(*args):
            raise interruption

        def handler(payload, context):
            handler_entered.set()
            return {'value': 1}
        handler.__execution_kernel_revision__ = 'submit-interruption-owner-v1'

        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler}, isolation_mode='thread', max_thread_workers=1)
            original_submit = runtime._thread_executor.submit
            def submit_blocked(fn, *args, **kwargs):
                def worker():
                    worker_started.set()
                    if not release.wait(25 if os.name == 'nt' else 10):
                        raise TimeoutError('worker release was not signalled')
                    return fn(*args, **kwargs)
                future = original_submit(worker)
                if not worker_started.wait(15 if os.name == 'nt' else 3):
                    raise TimeoutError('worker did not start')
                if during_registration:
                    future.add_done_callback = interrupt
                return future
            runtime._thread_executor.submit = submit_blocked
            if not during_registration:
                runtime._wait_for_thread_start = interrupt
            runtime.submit(runtime.command('work', execution_id='submit-owner', idempotency_key='submit-owner',
                correlation_id='submit-owner', timeout_seconds=15 if os.name == 'nt' else 3, payload={}))
            def drive():
                try:
                    runtime.run_once(execution_id='submit-owner')
                except BaseException as error:
                    errors.append(error)
            driver = threading.Thread(target=drive)
            close_error = None
            try:
                driver.start()
                self.assertTrue(worker_started.wait(15 if os.name == 'nt' else 3))
                driver.join(15 if os.name == 'nt' else 3)
                self.assertFalse(driver.is_alive())
                self.assertEqual(len(errors), 1)
                self.assertIs(errors[0], interruption)
                slots_before_close = runtime._thread_slots._value
                registered_before_close = bool(runtime._thread_authorities)
                try:
                    runtime.close()
                except Exception as error:
                    close_error = error
                self.assertIsNotNone(close_error, 'close must report the still-live physical worker')
                self.assertFalse(runtime._kernel_storage_closed)
                self.assertTrue(registered_before_close, 'physical worker lost its owner')
                self.assertEqual(slots_before_close, 0, 'physical worker slot was released early')
            finally:
                release.set()
                driver.join(10 if os.name == 'nt' else 4)
                deadline = time.monotonic() + (10 if os.name == 'nt' else 4)
                while runtime._thread_authorities and time.monotonic() < deadline:
                    runtime._release_completed_thread_slots()
                    threading.Event().wait(.02)
                try:
                    runtime.close()
                except Exception:
                    pass
            self.assertFalse(handler_entered.is_set())
            self.assertFalse(runtime._thread_authorities, 'physical exit was not collected')
            self.assertTrue(runtime._kernel_storage_closed)

    def test_interrupted_final_removal_remains_recoverable(self):
        source = Path(runtime_module.__file__).read_text().splitlines()
        line = next(i for i, text in enumerate(source, 1)
                    if 'self._thread_contexts.pop(generation, None)' in text)
        fired = threading.Event()
        def trace(frame, event, arg):
            if (event == 'line' and frame.f_code.co_name == '_finalize_thread'
                    and frame.f_lineno == line and not fired.is_set()):
                fired.set()
                raise KeyboardInterrupt('injected final removal interruption')
            return trace
        def handler(payload, context):
            return {'value': 1}
        handler.__execution_kernel_revision__ = 'interrupted-final-removal-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                isolation_mode='thread', max_thread_workers=1)
            runtime.submit(runtime.command('work', execution_id='final-removal', idempotency_key='final-removal',
                correlation_id='final-removal', timeout_seconds=20 if os.name == 'nt' else 4, payload={}))
            errors = []
            def drive():
                try:
                    sys.settrace(trace)
                    runtime.run_once(execution_id='final-removal')
                except BaseException as error:
                    errors.append(error)
                finally:
                    sys.settrace(None)
            previous = threading.gettrace()
            driver = threading.Thread(target=drive)
            try:
                threading.settrace(trace)
                driver.start()
                self.assertTrue(fired.wait(20 if os.name == 'nt' else 4))
                driver.join(15 if os.name == 'nt' else 4)
                threading.settrace(previous)
                deadline = time.monotonic() + (10 if os.name == 'nt' else 2)
                while runtime._thread_authorities and time.monotonic() < deadline:
                    runtime._release_completed_thread_slots()
                    threading.Event().wait(.02)
                self.assertFalse(runtime._thread_authorities, 'interrupted final removal lost retry identity')
                self.assertEqual(runtime._thread_slots._value, 1)
            finally:
                threading.settrace(previous)
                driver.join(10 if os.name == 'nt' else 4)
                try:
                    runtime.close()
                except Exception:
                    pass

    def test_physical_worker_retains_slot_through_exit_cleanup(self):
        handler_ids, errors = [], []
        cleanup_blocked, release = threading.Event(), threading.Event()

        def handler(payload, context):
            handler_ids.append(threading.get_ident())
            return {'value': 42}
        handler.__execution_kernel_revision__ = 'physical-worker-exit-v1'

        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                isolation_mode='thread', max_thread_workers=1)
            original_finished = runtime._thread_finished
            def held_finished(*args, **kwargs):
                result = original_finished(*args, **kwargs)
                if handler_ids and threading.get_ident() == handler_ids[0]:
                    cleanup_blocked.set()
                    if not release.wait(20 if os.name == 'nt' else 8):
                        raise TimeoutError('physical worker release missing')
                return result
            runtime._thread_finished = held_finished
            runtime.submit(runtime.command('work', execution_id='physical-exit', idempotency_key='physical-exit',
                correlation_id='physical-exit', timeout_seconds=15 if os.name == 'nt' else 4, payload={}))
            def drive():
                try:
                    runtime.run_once(execution_id='physical-exit')
                except BaseException as error:
                    errors.append(error)
            driver = threading.Thread(target=drive)
            try:
                driver.start()
                self.assertTrue(cleanup_blocked.wait(15 if os.name == 'nt' else 4), 'physical worker did not reach exit cleanup')
                threading.Event().wait(.5)
                runtime._release_completed_thread_slots()
                self.assertFalse(release.is_set(), 'physical worker gate unexpectedly opened')
                self.assertTrue(runtime._thread_authorities, 'live physical worker lost its authority')
                self.assertEqual(runtime._thread_slots._value, 0, 'live physical worker lost its slot')
            finally:
                release.set()
                driver.join(10 if os.name == 'nt' else 4)
                runtime.close()
            self.assertFalse(driver.is_alive())
            self.assertEqual(errors, [])

    def test_interrupt_before_callback_registration(self):
        self._check_interruption(during_registration=True)

    def test_interrupt_waiting_for_start_after_callback_registration(self):
        self._check_interruption(during_registration=False)


if __name__ == '__main__':
    unittest.main()
