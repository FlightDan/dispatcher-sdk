import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.execution_kernel.settlement import SettlementBusyError
import dispatcher_sdk.execution_kernel.runtime as runtime_module
from tests import test_runtime_delivery_v8_integration as fixture


class CompletionOwnerCleanupTests(unittest.TestCase):
    def test_registration_contention_preserves_single_handler_and_delivery(self):
        calls = []
        def handler(payload, context):
            calls.append(True)
            return 'done'
        handler.__execution_kernel_revision__ = 'owner-register-contention-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            register = runtime.kernel._register_handler_completion_owner
            def contended(*args, **kwargs):
                ready = threading.Event()
                def hold():
                    with runtime.kernel._lock:
                        ready.set()
                        time.sleep(.25)
                thread = threading.Thread(target=hold)
                thread.start()
                try:
                    self.assertTrue(ready.wait(1))
                    return register(*args, **kwargs)
                finally:
                    thread.join()
            try:
                with patch.object(runtime.kernel, '_register_handler_completion_owner', side_effect=contended) as registered:
                    result = runtime.run_once(execution_id='job')
                self.assertEqual(result.state, 'succeeded')
                self.assertEqual(calls, [True])
                self.assertEqual(registered.call_count, 1)
                runtime.close()
                self.assertFalse(runtime.kernel._handler_completion_owners)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_failed_release_fences_owner_and_blocks_close_until_retry(self):
        state = {}
        interruption = KeyboardInterrupt('original interruption')
        def handler(payload, context):
            state['worker_ident'] = threading.get_ident()
            raise ValueError('original failure')
        handler.__execution_kernel_revision__ = 'owner-release-block-v1'
        effects = HandlerEffects.effect_ids.fget
        def interrupt(instance):
            if threading.get_ident() == state.get('worker_ident'):
                raise interruption
            return effects(instance)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            runtime._thread_executor.shutdown(wait=True)
            runtime._thread_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix='owner-reuse-test')
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupt)), \
                     patch.object(runtime.kernel, '_release_handler_completion_owner', side_effect=TimeoutError('release blocked')) as release_mock:
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        runtime.run_once(execution_id='job')
                    self.assertIs(raised.exception, interruption)
                    # The pool can reuse the physical thread; its old owner
                    # must already be fenced even while release is blocked.
                    deadline = time.monotonic() + 3
                    while time.monotonic() < deadline:
                        with runtime._thread_lock:
                            obligations = list(runtime._completion_owner_cleanup.values())
                            if obligations and obligations[0]['future'] is not None and obligations[0]['future'].done():
                                break
                        time.sleep(.01)
                    with runtime.kernel._control_lock(.5):
                        owner, registered = next(iter(runtime.kernel._handler_completion_owners.items()))
                        self.assertFalse(registered[2].is_set())
                        lease = registered[0]
                    def stale_reuse():
                        self.assertEqual(threading.get_ident(), state['worker_ident'])
                        with self.assertRaises(StorageIsolationError):
                            runtime.kernel._retain_owned_handler_fact(owner, lease, {'kind': 'stale'})
                        with self.assertRaises(StorageIsolationError):
                            runtime.kernel._retain_interrupted_owned_failure(owner, lease, interruption)
                    runtime._thread_executor.submit(stale_reuse).result(timeout=2)
                    release_mock.reset_mock()
                    runtime._retry_completion_owner_cleanup(deadline=time.monotonic() + .02)
                    self.assertTrue(release_mock.called)
                    self.assertLessEqual(release_mock.call_args.kwargs['timeout_seconds'], .02)
                    with self.assertRaises(runtime_module._ObservationCleanupPendingError):
                        runtime.close()
                    with runtime.kernel._control_lock(.5):
                        owners = list(runtime.kernel._handler_completion_owners.values())
                        self.assertEqual(len(owners), 1)
                        self.assertFalse(owners[0][2].is_set())
                        self.assertEqual(len(owners[0][4]), 1)
                    with runtime._thread_lock:
                        self.assertEqual(len(runtime._completion_owner_cleanup), 1)
                    with self.assertRaises(SettlementBusyError):
                        activation.close(deadline_at=time.monotonic() + .2)
                runtime.close()
                self.assertFalse(runtime.kernel._handler_completion_owners)
                activation.close(deadline_at=time.monotonic() + 2)
            finally:
                try:
                    runtime.close()
                finally:
                    activation.close(deadline_at=time.monotonic() + 2)

    def test_interrupted_registration_return_releases_exact_inserted_owner(self):
        def handler(payload, context):
            self.fail('handler must not run')
        handler.__execution_kernel_revision__ = 'owner-register-interrupt-v1'
        interruption = KeyboardInterrupt('after registration')
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            register = runtime.kernel._register_handler_completion_owner
            def interrupted(*args, **kwargs):
                register(*args, **kwargs)
                raise interruption
            try:
                with patch.object(runtime.kernel, '_register_handler_completion_owner', side_effect=interrupted):
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        runtime.run_once(execution_id='job')
                self.assertIs(raised.exception, interruption)
                # Even with an unreported registration, the preallocated
                # exact owner is retried after the callable finishes.
                try:
                    runtime.close()
                except runtime_module._UnpersistedSettlementsError:
                    pass
                self.assertFalse(runtime.kernel._handler_completion_owners)
            finally:
                try:
                    runtime.close()
                except runtime_module._UnpersistedSettlementsError:
                    pass
                try:
                    activation.close(deadline_at=time.monotonic() + .2)
                except SettlementBusyError:
                    pass

    def test_release_after_removal_interrupt_is_retried_before_close(self):
        def handler(payload, context):
            return 'done'
        handler.__execution_kernel_revision__ = 'owner-release-lost-ack-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            release = runtime.kernel._release_handler_completion_owner
            def interrupted(owner, **kwargs):
                release(owner, **kwargs)
                raise TimeoutError('after removal')
            try:
                with patch.object(runtime.kernel, '_release_handler_completion_owner', side_effect=interrupted):
                    result = runtime.run_once(execution_id='job')
                    self.assertEqual(result.state, 'succeeded')
                    with self.assertRaises(runtime_module._ObservationCleanupPendingError):
                        runtime.close()
                    self.assertFalse(runtime.kernel._handler_completion_owners)
                    self.assertTrue(runtime._completion_owner_cleanup)
                    with self.assertRaises(SettlementBusyError):
                        activation.close(deadline_at=time.monotonic() + .2)
                runtime.close()
                self.assertFalse(runtime._completion_owner_cleanup)
                activation.close(deadline_at=time.monotonic() + 2)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_interrupt_at_initial_publication_keeps_close_unresolved(self):
        class InterruptingSet(set):
            def add(self, value):
                super().add(value)
                raise KeyboardInterrupt('after thread authority insertion')
        def handler(payload, context):
            self.fail('executor must not start')
        handler.__execution_kernel_revision__ = 'owner-publication-interrupt-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            runtime._thread_authorities = InterruptingSet()
            with self.assertRaisesRegex(KeyboardInterrupt, 'after thread authority insertion'):
                runtime.run_once(execution_id='job')
            with runtime._thread_lock:
                self.assertEqual(len(runtime._completion_owner_cleanup), 1)
                self.assertTrue(runtime._thread_authorities)
            with self.assertRaises((runtime_module._ObservationCleanupPendingError,
                                    runtime_module._UnpersistedSettlementsError)):
                runtime.close()
            with self.assertRaises(SettlementBusyError):
                activation.close(deadline_at=time.monotonic() + .2)

    def test_interrupted_future_publication_does_not_block_late_handoff(self):
        original = KeyboardInterrupt('handler interrupted')
        state = {}
        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('failure')
        handler.__execution_kernel_revision__ = 'owner-future-publication-v1'
        effects = HandlerEffects.effect_ids.fget
        def interrupted_effects(instance):
            if threading.current_thread() is state.get('worker'):
                raise original
            return effects(instance)
        set_exception = runtime_module.Future.set_exception
        def interrupt_publication(future, error):
            if error is original:
                raise KeyboardInterrupt('publication interrupted')
            return set_exception(future, error)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                Path(directory), handler, timeout_seconds=5.0 if os.name == 'nt' else 1.5)
            try:
                with patch.object(runtime_module.Future, 'set_exception', interrupt_publication), \
                        patch.object(HandlerEffects, 'effect_ids', property(interrupted_effects)):
                    runtime.run_once(execution_id='job')
                self.assertIn('worker', state)
                with self.assertRaises(runtime_module._UnpersistedSettlementsError):
                    runtime.close()
                with runtime._late_thread_lock:
                    owners = list(runtime._late_thread_owners.values())
                self.assertEqual(len(owners), 1)
                self.assertIsInstance(owners[0].get('error'), RuntimeError)
                self.assertIn('publication is unconfirmed', str(owners[0]['error']))
                self.assertFalse(runtime.kernel._handler_completion_owners)
            finally:
                with self.assertRaises(SettlementBusyError):
                    activation.close(deadline_at=time.monotonic() + .2)

    def test_explicit_retry_propagates_interrupt_and_keeps_cleanup(self):
        def handler(payload, context):
            return 'done'
        handler.__execution_kernel_revision__ = 'owner-retry-interrupt-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            release = runtime.kernel._release_handler_completion_owner
            try:
                with patch.object(runtime.kernel, '_release_handler_completion_owner', side_effect=TimeoutError('blocked')):
                    self.assertEqual(runtime.run_once(execution_id='job').state, 'succeeded')
                    deadline = time.monotonic() + 3
                    while time.monotonic() < deadline:
                        with runtime._thread_lock:
                            obligations = list(runtime._completion_owner_cleanup.values())
                            if obligations and obligations[0]['future'] is not None and obligations[0]['future'].done():
                                break
                        time.sleep(.01)
                    interruption = KeyboardInterrupt('retry interrupted')
                    def remove_then_interrupt(owner, **kwargs):
                        release(owner, **kwargs)
                        raise interruption
                    with patch.object(runtime.kernel, '_release_handler_completion_owner', side_effect=remove_then_interrupt):
                        with self.assertRaises(KeyboardInterrupt) as raised:
                            runtime._retry_completion_owner_cleanup()
                    self.assertIs(raised.exception, interruption)
                    self.assertTrue(runtime._completion_owner_cleanup)
                    self.assertFalse(runtime.kernel._handler_completion_owners)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_submit_acceptance_then_interruption_retains_owner(self):
        def handler(payload, context):
            return 'unexpected'
        handler.__execution_kernel_revision__ = 'owner-submit-unknown-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            submit = runtime._thread_executor.submit
            accepted = []
            def interrupt_after_submit(fn):
                accepted.append(submit(fn))
                raise KeyboardInterrupt('submit acknowledgement lost')
            with patch.object(runtime._thread_executor, 'submit', side_effect=interrupt_after_submit):
                with self.assertRaisesRegex(KeyboardInterrupt, 'submit acknowledgement lost'):
                    runtime.run_once(execution_id='job')
            self.assertEqual(len(accepted), 1)
            try:
                accepted[0].result(timeout=3)
            except BaseException:
                pass
            with runtime._thread_lock:
                obligations = list(runtime._completion_owner_cleanup.values())
            self.assertEqual(len(obligations), 1)
            self.assertIsNone(obligations[0]['future'])
            self.assertFalse(obligations[0]['active'].is_set())
            with self.assertRaises((runtime_module._ObservationCleanupPendingError,
                                    runtime_module._UnpersistedSettlementsError)):
                runtime.close()
            with self.assertRaises(SettlementBusyError):
                activation.close(deadline_at=time.monotonic() + .2)

    def test_failed_event_clear_keeps_kernel_owner_revoked_and_original_interrupt(self):
        state = {}
        worker_context_closed = threading.Event()
        original = KeyboardInterrupt('original effects interruption')
        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('failure')
        handler.__execution_kernel_revision__ = 'owner-independent-fence-v1'
        effects = HandlerEffects.effect_ids.fget
        close_context = HandlerContext.close
        def observe_close(context):
            result = close_context(context)
            if threading.current_thread() is state.get('worker'):
                worker_context_closed.set()
            return result
        def interrupted_effects(instance):
            if threading.current_thread() is state.get('worker'):
                with runtime._thread_lock:
                    authority = next(iter(runtime._thread_authorities))
                state['authority'] = authority
                state['clear'] = authority.clear
                def fail_clear():
                    raise KeyboardInterrupt('event clear interrupted')
                authority.clear = fail_clear
                raise original
            return effects(instance)
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupted_effects)), \
                     patch.object(HandlerContext, 'close', observe_close):
                    with self.assertRaises(KeyboardInterrupt) as raised:
                        runtime.run_once(execution_id='job')
                    self.assertTrue(worker_context_closed.wait(3),
                                    'worker observation context did not close')
                self.assertIs(raised.exception, original)
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    with runtime._thread_lock:
                        obligations = list(runtime._completion_owner_cleanup.values())
                        if obligations and obligations[0]['future'] is not None and obligations[0]['future'].done():
                            break
                    time.sleep(.01)
                self.assertTrue(state['authority'].is_set())
                self.assertTrue(obligations[0]['owner'].is_revoked())
                with runtime.kernel._control_lock(.5):
                    self.assertIn(obligations[0]['owner'], runtime.kernel._handler_completion_owners)
            finally:
                if 'authority' in state:
                    state['authority'].clear = state['clear']
                try:
                    runtime.close()
                finally:
                    activation.close(deadline_at=time.monotonic() + 2)
