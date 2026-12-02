"""The live legacy monitor arbitrates an expired publication under its gate."""
from contextlib import nullcontext
import os
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel, HandlerExecutionError, RetryPolicy
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.context import HandlerContext
from tests._acceptance_evidence import retained_directory
from tests.test_runtime_budget_outcomes import HandlerClock


class PublishedTimeoutGateTests(unittest.TestCase):
    def test_expired_publication_gate_released_within_control_window(self):
        self.run_gate_case(release_on_attempt=True)

    def test_expired_publication_gate_beyond_control_window_stays_unknown(self):
        self.run_gate_case(release_on_attempt=False)

    def test_expired_failure_gate_released_within_control_window(self):
        self.run_gate_case(release_on_attempt=True, failure=True)

    def test_expired_failure_gate_beyond_control_window_stays_unknown(self):
        self.run_gate_case(release_on_attempt=False, failure=True)

    def test_expired_failure_retry_gate_released_within_control_window(self):
        self.run_gate_case(release_on_attempt=True, failure=True, retry=True)

    def test_expired_failure_retry_gate_beyond_control_window_stays_unknown(self):
        self.run_gate_case(release_on_attempt=False, failure=True, retry=True)

    def test_expired_return_retry_gate_released_within_control_window(self):
        self.run_gate_case(release_on_attempt=True, retry=True)

    def test_expired_return_retry_gate_beyond_control_window_stays_unknown(self):
        self.run_gate_case(release_on_attempt=False, retry=True)

    def run_gate_case(self, *, release_on_attempt, failure=False, retry=False):
        published, release, attempted = (threading.Event() for _ in range(3))
        calls, errors, results, facts = [], [], [], []
        driver_id = threading.get_ident()
        original_publish = runtime_module.Future.set_result
        real_threading = threading

        class Gate:
            def __init__(self):
                self.lock = real_threading.RLock()
            def acquire(self, *args, **kwargs):
                acquired = self.lock.acquire(*args, **kwargs)
                if not acquired and published.is_set() and threading.get_ident() == driver_id:
                    attempted.set()
                    if release_on_attempt:
                        release.set()
                return acquired
            def release(self):
                return self.lock.release()
            def _is_owned(self):
                return self.lock._is_owned()
            def __enter__(self):
                self.acquire()
                return self
            def __exit__(self, *args):
                self.release()

        class ThreadingProxy:
            RLock = Gate
            def __getattr__(self, name):
                return getattr(real_threading, name)

        def handler(payload, context):
            calls.append(context.lease.attempt)
            with HandlerClock.sample_wall(context.budget.effective_work_deadline_at + 1):
                context.budget
            if failure:
                raise HandlerExecutionError('original_failure', 'raw original failure', retryable=True)
            return 42
        handler.__execution_kernel_revision__ = 'published-expired-gate-v1'

        def publish(future, outcome):
            is_expiry = isinstance(outcome, dict) and '_sdk_return_expiry_observation' in outcome
            if is_expiry:
                if not published.is_set():
                    facts.append(dict(outcome))
                published.set()
            original_publish(future, outcome)
            if is_expiry:
                if not release.wait(6 if os.name == 'nt' else 3):
                    errors.append('publication gate was not released')

        def unavailable(outcome, context, **kwargs):
            outcome['completion_time_known'] = False
            outcome['completion_time_error'] = 'forced unavailable original completion sample'

        # Keep the live monitor observing until the real handler publishes.
        # The timeout CAS still validates the actual retained expired budget.
        def monitor(context, **kwargs):
            return SimpleNamespace(clock_status='trusted', remaining_work_seconds=5)

        original_project = HandlerContext._project_budget_observation

        def project_until_published(context):
            if not published.is_set():
                return SimpleNamespace(
                    envelope=SimpleNamespace(deadline_monotonic=lambda **_: None),
                    sample=None,
                    source='projection',
                    view=monitor(context),
                )
            return original_project(context)

        root = retained_directory('sdk-published-expired-gate-')
        runtime = Kernel.open_sqlite(root / 'kernel.db', {'work': handler},
            isolation_mode='thread', now=HandlerClock(), lease_seconds=90)
        try:
            runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                correlation_id='x', timeout_seconds=5, payload={},
                retry_policy=RetryPolicy(max_attempts=2 if retry else 1, retry_timeouts=retry)))
            with patch.object(runtime_module, 'threading', ThreadingProxy()), \
                 patch.object(HandlerContext, '_monitor_budget', monitor), \
                 patch.object(HandlerContext, '_project_budget_observation', project_until_published), \
                 patch.object(runtime_module.Future, 'set_result', publish), \
                 (patch.object(runtime_module, '_capture_completion_time', unavailable)
                  if failure else nullcontext()):
                result = runtime.run_once(execution_id='x')
                results.append(result.to_dict())
                self.assertTrue(published.is_set())
                self.assertTrue(attempted.is_set())
                if release_on_attempt:
                    if retry:
                        self.assertEqual(result.state, 'queued')
                        self.assertIsNone(result.result)
                        receipts = runtime._settlement_journal.inspect(
                            'x', timeout_seconds=2.0 if os.name == 'nt' else .5)
                        self.assertEqual(len(receipts), 1)
                        self.assertEqual(receipts[0]['state'], 'recorded')
                        self.assertEqual(receipts[0]['result']['status'], 'timed_out')
                        self.assertEqual((receipts[0]['result']['attempt'], receipts[0]['result']['fence']), (1, 1))
                    else:
                        self.assertEqual(result.state, 'timed_out')
                        self.assertEqual(result.result.execution_id, 'x')
                        self.assertEqual((result.result.attempt, result.result.fence), (1, 1))
                else:
                    self.assertEqual(result.state, 'running')
                    self.assertIsNone(result.result)
                release.set()
            with runtime._late_thread_lock:
                futures = [owner['future'] for owner in runtime._late_thread_owners.values()
                           if owner.get('future') is not None]
            for future in futures:
                future.result(timeout=5 if os.name == 'nt' else 2)
            if not release_on_attempt:
                self.assertIsNone(runtime.kernel.get('x').result)
            if failure:
                self.assertEqual(len(facts), 1)
                original = facts[0]['details']['business_outcome']
                self.assertEqual(original['code'], 'original_failure')
                self.assertEqual(original['message'], 'raw original failure')
                self.assertFalse(facts[0]['completion_time_known'])
            self.assertEqual(calls, [1])
            self.assertEqual(errors, [])
        finally:
            release.set()
            import json
            (root / 'evidence.json').write_text(json.dumps({'release_on_attempt': release_on_attempt, 'failure': failure, 'retry': retry,
                'published': published.is_set(), 'attempted': attempted.is_set(),
                'results': results, 'calls': calls, 'errors': errors}, indent=2))
            runtime.close()
