"""Return-boundary expiry is distinct from delayed publication time."""
from concurrent.futures import Future
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import budget as budget_module
from dispatcher_sdk.execution_kernel import runtime as runtime_module
from dispatcher_sdk.execution_kernel.budget import sample_clock
from tests import test_runtime_delivery_v8_integration as fixture


class DelayedMonitorFuture(Future):
    """Hold only the monitor consumer while the real worker publishes."""
    def result(self, timeout=None):
        return super().result(timeout=4 if timeout is not None else None)


class ReturnExpiryObservationTests(unittest.TestCase):
    @unittest.skipUnless(hasattr(time, 'CLOCK_BOOTTIME'), 'Linux boot clock required')
    def test_elapsed_is_captured_before_native_domain_lookup(self):
        with patch.object(
            budget_module,
            '_CACHED_LINUX_BOOT_ID',
            (os.getpid(), Path.read_text, '9be42797-4568-47d2-aa64-f4730adbbbcb'),
        ), patch('dispatcher_sdk.execution_kernel.budget.time.clock_gettime', return_value=123.0), \
           patch.object(budget_module.uuid, 'UUID', side_effect=AssertionError('uncached discovery ran')):
            sample = sample_clock(wall_time=1000.0)
        self.assertEqual(sample.elapsed_at, 123.0)
        self.assertEqual(sample.domain_scope, 'boot')
        self.assertEqual(sample.domain_id, 'linux-boot:9be42797-4568-47d2-aa64-f4730adbbbcb')

    @unittest.skipUnless(hasattr(time, 'CLOCK_BOOTTIME'), 'Linux boot clock required')
    def test_delayed_domain_lookup_does_not_move_observation_past_cutoff(self):
        with patch.object(budget_module, '_CACHED_LINUX_BOOT_ID', None):
            initial = sample_clock(wall_time=1000.0)
            self.assertEqual(initial.domain_scope, 'boot')
            with patch.object(budget_module.uuid, 'UUID', side_effect=AssertionError('fast path missed cache')):
                sample = sample_clock(wall_time=1000.0)
        self.assertEqual(sample.domain_id, initial.domain_id)
        self.assertGreaterEqual(sample.elapsed_at, initial.elapsed_at)
        self.assertLess(sample.elapsed_at, initial.elapsed_at + .05)
        time.sleep(.1)
        self.assertGreater(time.clock_gettime(time.CLOCK_BOOTTIME), initial.elapsed_at + .1)

    def exercise(self, late, failure=False):
        def handler(payload, context):
            if late:
                time.sleep(context.budget.remaining_work_seconds + .05)
            if failure:
                raise ValueError('business failure')
            return 'value'
        handler.__execution_kernel_revision__ = 'return-expiry-observation-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(
                Path(directory), handler, timeout_seconds=2)
            capture = runtime.kernel._capture_owned_return
            attempted = []
            decide = runtime.kernel._complete_monitor_timeout
            def capture_return(*args, **kwargs):
                if not late:
                    context = args[2]
                    time.sleep(context.budget_envelope.view(sample=context._sample()).remaining_work_seconds + .05)
                attempted.append(True)
                return capture(*args, **kwargs)
            receipts = []
            def decide_timeout(*args, **kwargs):
                receipts.append(args[1].to_json())
                return decide(*args, **kwargs)
            try:
                with patch.object(runtime_module, 'Future', DelayedMonitorFuture), \
                     patch.object(runtime.kernel, '_capture_owned_return', side_effect=capture_return), \
                     patch.object(runtime.kernel, '_complete_monitor_timeout', side_effect=decide_timeout):
                    result = runtime.run_once(execution_id='job')
                self.assertEqual(attempted, [True])
                if late:
                    self.assertEqual(result.state, 'timed_out')
                    self.assertEqual(len(receipts), 1)
                    self.assertEqual(runtime.kernel.get('job').result.to_json(), receipts[0])
                    self.assertEqual(result.result.to_json(), receipts[0])
                else:
                    self.assertEqual(result.state, 'running')
                    self.assertIsNone(runtime.kernel.get('job').result)
                    self.assertEqual(receipts, [])
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    @unittest.skipUnless(hasattr(time, 'CLOCK_BOOTTIME'), 'Linux return observation fallback')
    def test_expired_return_observation_allows_live_monitor_timeout(self):
        self.exercise(True)

    def test_timely_return_with_delayed_capture_remains_unknown(self):
        self.exercise(False)

    @unittest.skipUnless(hasattr(time, 'CLOCK_BOOTTIME'), 'Linux return observation fallback')
    def test_expired_failure_observation_allows_live_monitor_timeout(self):
        self.exercise(True, failure=True)

    def test_timely_failure_with_delayed_capture_remains_unknown(self):
        self.exercise(False, failure=True)
