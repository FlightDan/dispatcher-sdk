"""Independent telemetry finalization uses an actual generation-scoped receipt."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel, runtime as runtime_module
from dispatcher_sdk.observability.journal import ObservationJournal, inspect_execution


def echo(payload, context):
    return payload


class DriverCloseObservationTests(unittest.TestCase):
    def test_actual_close_receipt_is_required_for_selected_generation(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(runtime_module, 'registry_revision', return_value='fixture-registry'), \
                patch.object(runtime_module, 'handler_revision', return_value='fixture-handler'):
            runtime = Kernel.open_sqlite(Path(directory) / 'kernel', {'echo': echo}, isolation_mode='thread')
            gate, entered = threading.Event(), threading.Event()
            original = runtime._diagnostic_note
            errors = []
            def gated(identity, phase, evidence, **kwargs):
                if phase == 'driver_close':
                    entered.set()
                    if not gate.wait(10):
                        raise TimeoutError('test gate not released')
                return original(identity, phase, evidence, **kwargs)
            runtime._diagnostic_note = gated
            def drive():
                try:
                    runtime.run_once()
                except BaseException as exc:
                    errors.append(exc)
            worker = threading.Thread(target=drive)
            try:
                runtime.submit(runtime.command('echo', execution_id='execution', idempotency_key='execution',
                    correlation_id='execution', timeout_seconds=30, payload={}))
                worker.start()
                self.assertTrue(entered.wait(10))
                storage = runtime.observation_storage
                args = (storage['path'], 'execution')
                kwargs = {'kernel_path': storage['kernel_path'], 'source_id': storage['source_id'], 'timeout': 2}
                snapshot = runtime.kernel.get('execution')
                identity = {'execution_id': 'execution', 'attempt': snapshot.attempt, 'fence': snapshot.fence}
                runtime._settlement_journal.note({**identity, 'fence': snapshot.fence + 1}, 'driver_close',
                    {'telemetry_incomplete': False})
                before = inspect_execution(*args, **kwargs)
                self.assertFalse(before['complete'])
                self.assertEqual(before['unknown_reason'], 'driver_close_unobserved')
                explicit = inspect_execution(*args, **kwargs, attempt=snapshot.attempt, fence=snapshot.fence)
                self.assertFalse(explicit['complete'])
                self.assertEqual(explicit['unknown_reason'], 'driver_close_unobserved')
                # Raw collector inspection remains independent of this rule.
                raw = ObservationJournal.open_readonly(storage['path'], kernel_path=storage['kernel_path'],
                    source_id=storage['source_id']).inspect('execution', timeout=2)
                self.assertNotEqual(raw.get('unknown_reason'), 'driver_close_unobserved')
                gate.set()
                worker.join(10)
                self.assertFalse(worker.is_alive())
                self.assertEqual(errors, [])
                until = time.monotonic() + 5
                while True:
                    after = inspect_execution(*args, **kwargs)
                    facts = after.get('diagnostics', {}).get('notes', [])
                    if any(n['phase'] == 'driver_close' and n['identity'] == identity for n in facts):
                        break
                    self.assertLess(time.monotonic(), until, 'actual close receipt not delivered')
                    time.sleep(.02)
                self.assertNotEqual(after.get('unknown_reason'), 'driver_close_unobserved')
                self.assertTrue(after['complete'], after)
            finally:
                gate.set()
                if worker.ident is not None:
                    worker.join(10)
                runtime.close()
