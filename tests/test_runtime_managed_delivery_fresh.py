"""Real SQLite coverage for opt-in fresh managed delivery."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.context import HandlerContext
from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation, SettlementBindingError
from dispatcher_sdk.execution_kernel import runtime as runtime_module


def work(payload, context):
    return {'value': payload['value']}

work.__execution_kernel_revision__ = 'managed-delivery-fresh-v1'


class ManagedDeliveryFreshTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'kernel.sqlite3'

    def open(self, **options):
        return Kernel.open_sqlite(self.path, {'work': work}, isolation_mode='thread', **options)

    def test_run_close_reopen_and_close(self):
        runtime = self.open(managed_delivery=True)
        activation = runtime._delivery_activation
        incarnation = activation._journal._intent_binding[3]
        runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
            correlation_id='job', timeout_seconds=10, payload={'value': 42}))
        result = runtime.run_once(execution_id='job')
        self.assertEqual(result.state, 'succeeded')
        runtime.close()
        self.assertEqual(activation.state, 'closed')
        reopened = self.open(managed_delivery=True)
        second = reopened._delivery_activation
        self.assertEqual(second._journal._intent_binding[3], incarnation)
        self.assertEqual(reopened.kernel.get('job').state, 'succeeded')
        reopened.close()
        self.assertEqual(second.state, 'closed')

    def test_claim_diagnostic_timeout_publishes_preentry_failure_to_outbox(self):
        runtime = self.open(managed_delivery=True)
        self.addCleanup(runtime.close)
        runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
            correlation_id='job', timeout_seconds=10, payload={'value': 42}))
        journal = runtime._settlement_journal
        original_note = journal.lifecycle_note

        def block_claim(identity, phase, evidence, **kwargs):
            if phase == 'execution_claimed':
                raise TimeoutError('claim journal write timed out')
            return original_note(identity, phase, evidence, **kwargs)

        with patch.object(runtime, '_handler_start_timeout', return_value=.15), \
             patch.object(journal, 'lifecycle_note', side_effect=block_claim), \
             patch.object(runtime, '_invoke_thread') as invoke:
            with self.assertRaises(runtime_module._UnpersistedDiagnosticsError):
                runtime.run_once(execution_id='job')
            invoke.assert_not_called()
        result = runtime.kernel.get('job').result
        self.assertEqual(result.error.code, 'claim_diagnostic_unavailable')
        runtime.close()

        reopened = self.open(managed_delivery=True)
        self.addCleanup(reopened.close)
        reopened.recover_completions(timeout_seconds=2)
        self.assertEqual(reopened.kernel.get('job').result, result)
        outbox, = reopened.kernel.result_outbox()
        self.assertEqual(outbox['result'], result)

    def test_delivery_registration_readback_failure_settles_exact_claim(self):
        runtime = self.open(managed_delivery=True)
        self.addCleanup(runtime.close)
        runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
            correlation_id='job', timeout_seconds=10, payload={'value': 42}))
        original_read = runtime.kernel._get_completion_intent
        registration = []
        failure = TimeoutError('delivery registration readback timed out')

        def lose_readback(intent_id, **kwargs):
            registration.append(original_read(intent_id, **kwargs))
            raise failure

        with patch.object(runtime.kernel, '_get_completion_intent', side_effect=lose_readback), \
             patch.object(runtime, '_invoke_thread') as invoke:
            with self.assertRaisesRegex(TimeoutError, 'delivery registration readback timed out') as caught:
                runtime.run_once(execution_id='job')
            invoke.assert_not_called()
        self.assertIs(caught.exception, failure)
        committed_intent, = registration
        self.assertEqual((committed_intent['execution_id'], committed_intent['attempt'],
                          committed_intent['fence']), ('job', 1, 1))
        result = runtime.kernel.get('job').result
        self.assertIsNotNone(result)
        self.assertEqual((result.status, result.attempt, result.fence), ('failed', 1, 1))
        self.assertEqual(result.error.code, 'claim_delivery_admission_failed')
        self.assertEqual(result.error.message, str(failure))
        self.assertEqual(result.effect_ids, [])
        runtime.recover_completions(timeout_seconds=2)
        outbox, = runtime.kernel.result_outbox()
        self.assertEqual(outbox['result'], result)

    def test_missing_journal_with_history_refuses_creation(self):
        runtime = self.open()
        runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
            correlation_id='job', timeout_seconds=10, payload={'value': 1}))
        runtime.close()
        with self.assertRaises(SettlementBindingError):
            self.open(managed_delivery=True)
        self.assertFalse(Path(str(self.path) + '.delivery.sqlite3').exists())

    def test_entry_budget_control_refusal_settles_without_calling_handler(self):
        invoked = []

        def handler(payload, context):
            invoked.append(payload)
            return work(payload, context)

        handler.__execution_kernel_revision__ = 'managed-thread-entry-refusal-v1'
        runtime = Kernel.open_sqlite(self.path, {'work': handler}, isolation_mode='thread', managed_delivery=True)
        self.addCleanup(runtime.close)
        runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
            correlation_id='job', timeout_seconds=10, payload={'value': 42}))
        prepare = runtime._prepare_handler_admission
        capture = HandlerContext._capture_entry_budget
        ready = threading.Event()
        compete = threading.Event()
        refused = threading.Event()
        errors = []
        results = []

        def shorten_startup(lease):
            envelope, error, deadline = prepare(lease)
            return envelope, error, min(deadline, time.monotonic() + 1.5)

        def contended_capture(context):
            ready.set()
            if not compete.wait(4):
                raise AssertionError('control contention was not installed')
            try:
                return capture(context)
            except TimeoutError as error:
                errors.append(error)
                refused.set()
                raise

        def drive():
            try:
                results.append(runtime.run_once(execution_id='job'))
            except BaseException as error:
                errors.append(error)

        with patch.object(runtime, '_prepare_handler_admission', side_effect=shorten_startup), \
             patch.object(HandlerContext, '_capture_entry_budget', contended_capture):
            caller = threading.Thread(target=drive)
            caller.start()
            try:
                self.assertTrue(ready.wait(6))
                with runtime.kernel._control_lock(None):
                    compete.set()
                    self.assertTrue(refused.wait(5))
            finally:
                compete.set()
                caller.join(5)
                self.assertFalse(caller.is_alive())

        error, = errors
        result, = results
        self.assertEqual(invoked, [])
        self.assertEqual((result.state, result.attempt, result.fence), ('failed', 1, 1))
        self.assertEqual(result.result.error.code, 'handler_entry_admission_failed')
        self.assertEqual(result.result.error.message, str(error))
        self.assertEqual(result.result.error.details['exception_type'], type(error).__name__)
        self.assertEqual(result.result.effect_ids, [])
        self.assertEqual(runtime.kernel.get_execution_limits('job')['entry_state'], 'pending')
        outbox, = runtime.kernel.result_outbox()
        self.assertEqual(outbox['result'], result.result)

    def test_owned_close_failure_is_retryable(self):
        runtime = self.open(managed_delivery=True)
        activation = runtime._delivery_activation
        original = SettlementIntentActivation.close
        attempts = []
        def fail_once(owner, **kwargs):
            attempts.append(owner)
            if len(attempts) == 1:
                raise OSError('release unavailable')
            return original(owner, **kwargs)
        with patch.object(SettlementIntentActivation, 'close', fail_once):
            with self.assertRaises(runtime_module._ManagedDeliveryCleanupPendingError):
                runtime.close()
            self.assertIs(runtime._delivery_activation, activation)
            runtime.close()
        self.assertEqual(activation.state, 'closed')

    def test_constructor_failure_retains_owner_and_primary(self):
        original = SettlementIntentActivation.close
        attempts = []
        def fail_once(owner, **kwargs):
            attempts.append(owner)
            if len(attempts) == 1:
                raise OSError('release unavailable')
            return original(owner, **kwargs)
        with patch.object(SettlementIntentActivation, 'close', fail_once):
            with patch.object(runtime_module, 'CompletionDeliveryReconciler', side_effect=ValueError('primary')):
                with self.assertRaisesRegex(ValueError, 'primary') as caught:
                    self.open(managed_delivery=True)
            retained = runtime_module._FAILED_MANAGED_DELIVERY_CONSTRUCTORS[-1]
            self.assertIs(retained._delivery_activation, attempts[0])
            self.assertIsInstance(caught.exception.managed_delivery_cleanup_error,
                                  runtime_module._ManagedDeliveryCleanupPendingError)
            reopened = self.open(managed_delivery=True)
            self.assertNotIn(retained, runtime_module._FAILED_MANAGED_DELIVERY_CONSTRUCTORS)
            self.assertEqual(attempts[0].state, 'closed')
            reopened.close()

    def test_option_validation(self):
        with self.assertRaises(TypeError):
            self.open(managed_delivery=1)
        with self.assertRaises(ValueError):
            Kernel.open_sqlite(':memory:', {'work': work}, isolation_mode='thread', managed_delivery=True)
        with self.assertRaises(ValueError):
            self.open(managed_delivery=True, delivery_activation=object())

    def test_unrelated_retained_owner_is_not_retried(self):
        original = SettlementIntentActivation.close
        attempts = []
        def fail_once(owner, **kwargs):
            attempts.append(owner)
            if len(attempts) == 1:
                raise OSError('release unavailable')
            return original(owner, **kwargs)
        with patch.object(SettlementIntentActivation, 'close', fail_once):
            with patch.object(runtime_module, 'CompletionDeliveryReconciler', side_effect=ValueError('primary')):
                with self.assertRaisesRegex(ValueError, 'primary'):
                    self.open(managed_delivery=True)
            retained = runtime_module._FAILED_MANAGED_DELIVERY_CONSTRUCTORS[-1]
            other_path = self.path.with_name('other.sqlite3')
            with patch.object(retained, '_close_kernel_storage', side_effect=AssertionError('unrelated')) as cleanup:
                other = Kernel.open_sqlite(other_path, {'work': work}, isolation_mode='thread', managed_delivery=True)
                other.close()
                cleanup.assert_not_called()
                self.assertIn(retained, runtime_module._FAILED_MANAGED_DELIVERY_CONSTRUCTORS)
                with runtime_module._FAILED_MANAGED_DELIVERY_RETRY_LOCK:
                    # Retry admission must never wait on an unrelated attempt.
                    another = Kernel.open_sqlite(self.path.with_name('third.sqlite3'), {'work': work},
                                                isolation_mode='thread', managed_delivery=True)
                    another.close()
                cleanup.assert_not_called()
            reopened = self.open(managed_delivery=True)
            self.assertNotIn(retained, runtime_module._FAILED_MANAGED_DELIVERY_CONSTRUCTORS)
            reopened.close()


if __name__ == '__main__':
    unittest.main()
