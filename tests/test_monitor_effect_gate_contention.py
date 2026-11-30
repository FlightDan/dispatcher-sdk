"""An expired live monitor may park effects without inventing a result."""
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from tests import test_runtime_delivery_v8_integration as fixture


class MonitorEffectGateContentionTests(unittest.TestCase):
    def test_unfinished_effect_is_parked_while_return_gate_is_held(self):
        inspection = threading.Event()
        release = threading.Event()
        calls = []

        def handler(payload, context):
            calls.append(context.lease.execution_id)
            def fail():
                raise ValueError('actual uncertain effect')
            try:
                context.effects.execute_once('gate-effect', 'test.effect', {}, fail)
            except Exception:
                pass
            return 'cannot authorize success with unfinished effect'

        handler.__execution_kernel_revision__ = 'monitor-effect-gate-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler, timeout_seconds=2)
            original = runtime.kernel.effect_ids_for_attempt
            class HeldEffects(list):
                def __bool__(self):
                    # Runtime tests this after leaving the Kernel query lock,
                    # while retaining its separate completion arbitration gate.
                    inspection.set()
                    if not release.wait(5):
                        raise AssertionError('monitor did not settle within original fixture window')
                    return len(self) != 0
            def held_inspection(*args, **kwargs):
                value = original(*args, **kwargs)
                if kwargs.get('states') == {'prepared', 'performing', 'indeterminate'}:
                    return HeldEffects(value)
                return value
            try:
                with patch.object(runtime.kernel, 'effect_ids_for_attempt', held_inspection):
                    result = runtime.run_once(execution_id='job')
                    self.assertTrue(inspection.is_set(), 'return did not reach completion gate')
                    self.assertEqual('recovery_required', result.state, result.to_dict())
                    self.assertEqual('recovery_required', runtime.kernel.get('job').state)
                    self.assertIsNone(result.result)
                    self.assertEqual(['job'], calls)
                    self.assertEqual('indeterminate', runtime.kernel.get_effect('gate-effect').state)
                    self.assertTrue(runtime._thread_contexts, 'physical worker ownership was released early')
                    self.assertTrue(runtime._late_thread_owners, 'late result obligation was lost')
            finally:
                release.set()
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)


if __name__ == '__main__':
    unittest.main()
