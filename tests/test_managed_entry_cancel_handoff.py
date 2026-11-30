"""A cancelled unstarted worker must not strand its settlement admission."""

from concurrent.futures import Future
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel


class ManagedEntryCancelHandoffTests(unittest.TestCase):
    def test_cancel_callback_before_pending_handoff_retires_exact_owner(self):
        called = threading.Event()

        def handler(payload, context):
            called.set()
            return {'unexpected': True}

        handler.__execution_kernel_revision__ = 'managed-entry-cancel-handoff-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel.sqlite', {'work': handler},
                                         isolation_mode='thread', managed_delivery=True,
                                         max_thread_workers=1)
            pending = Future()
            held, release = threading.Event(), threading.Event()
            holder = None
            seen = {}
            initial_slots = runtime._thread_slots._value
            retry_handoffs = runtime._retry_late_thread_handoffs
            original_invoke = runtime._invoke_thread

            def hold_lifecycle():
                with runtime._lifecycle_lock:
                    held.set()
                    release.wait(5)

            def submit(*args, **kwargs):
                nonlocal holder
                holder = threading.Thread(target=hold_lifecycle)
                holder.start()
                if not held.wait(3):
                    raise AssertionError('lifecycle lock was not held')
                return pending

            def invoke(*args, **kwargs):
                try:
                    result = original_invoke(*args, **kwargs)
                    seen['outcome'] = result
                    with runtime._late_thread_lock:
                        seen['owners'] = dict(runtime._late_thread_owners)
                    return result
                finally:
                    release.set()

            try:
                runtime.submit(runtime.command('work', execution_id='entry-cancel',
                    idempotency_key='entry-cancel', correlation_id='entry-cancel',
                    timeout_seconds=3, deadline_at=time.time() + 2, payload={}))
                with patch.object(runtime._thread_executor, 'submit', side_effect=submit), \
                        patch.object(runtime, '_invoke_thread', side_effect=invoke), \
                        patch.object(runtime, '_retry_late_thread_handoffs'):
                    runtime.run_once(execution_id='entry-cancel')
                    self.assertTrue(pending.cancelled())
                    self.assertEqual(seen['outcome']['reason'], 'completion_handoff_pending')
                    self.assertEqual(len(seen['owners']), 1)
                    owner = next(iter(seen['owners'].values()))
                    self.assertIs(owner['future'], pending)
                    self.assertTrue(owner['worker_done'])
                    self.assertFalse(owner['completion'].done())
                    retry_handoffs()
                    retry_handoffs()
                    runtime._release_completed_thread_slots()
                    self.assertFalse(runtime._late_thread_pending())
                    self.assertEqual(runtime._thread_slots._value, initial_slots)
                    self.assertFalse(called.is_set())
                    self.assertIsNone(runtime.kernel.get('entry-cancel').result)
            finally:
                release.set()
                if holder is not None:
                    holder.join(5)
                runtime.close()


if __name__ == '__main__':
    unittest.main()
