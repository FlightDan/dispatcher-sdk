import contextlib
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.context import HandlerEffects
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.execution_kernel.settlement import SettlementBusyError
import dispatcher_sdk.execution_kernel.runtime as runtime_module
import tests.test_runtime_delivery_v8_integration as v8_helpers


class InterruptedFactIdempotencyTests(unittest.TestCase):
    def test_existing_authorized_result_is_not_reclassified_as_unknown(self):
        observed = []

        def handler(payload, context):
            raise ValueError('committed failure')

        handler.__execution_kernel_revision__ = 'committed-fact-replay-v1'
        with tempfile.TemporaryDirectory() as directory:
            runtime, activation = v8_helpers.RuntimeDeliveryV8IntegrationTests.prepare(self, Path(directory), handler)
            complete = runtime.kernel._complete_owned_handler_result

            def retain_after_commit(owner, lease, result, **kwargs):
                completed = complete(owner, lease, result, **kwargs)
                try:
                    runtime.kernel._retain_owned_handler_fact(owner, lease, {'kind': 'unrelated'})
                except Exception as error:
                    observed.append(error)
                return completed

            try:
                with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=retain_after_commit):
                    result = runtime.run_once(execution_id='job')
                self.assertEqual(result.state, 'failed')
                self.assertEqual(result.result.error.message, 'committed failure')
                self.assertEqual(len(observed), 1)
                self.assertIsInstance(observed[0], StorageIsolationError)
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_retry_of_committed_unknown_fact_is_idempotent_but_conflict_is_rejected(self):
        state = {}

        def handler(payload, context):
            state['worker'] = threading.current_thread()
            raise ValueError('original failure')

        handler.__execution_kernel_revision__ = 'interrupted-fact-retry-v1'
        original_effects = HandlerEffects.effect_ids.fget

        def interrupted(effects):
            if threading.current_thread() is state.get('worker'):
                raise KeyboardInterrupt('collection interrupted')
            return original_effects(effects)

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = v8_helpers.RuntimeDeliveryV8IntegrationTests.prepare(self, root, handler)
            retain = runtime.kernel._retain_owned_handler_fact

            def lost_ack_then_retry(owner, lease, outcome):
                # The first write really commits; the caller loses its reply.
                retain(owner, lease, outcome)
                try:
                    raise TimeoutError('injected lost acknowledgement')
                except TimeoutError:
                    try:
                        retain(owner, lease, outcome)
                    except Exception as error:
                        state['retry_error'] = error
                        raise
                changed = dict(outcome)
                changed['reason'] = 'different original fact'
                try:
                    retain(owner, lease, changed)
                except Exception as error:
                    state['conflict'] = error
                else:
                    state['conflict'] = None

            try:
                with patch.object(HandlerEffects, 'effect_ids', property(interrupted)), \
                        patch.object(runtime.kernel, '_retain_owned_handler_fact', side_effect=lost_ack_then_retry):
                    with self.assertRaisesRegex(KeyboardInterrupt, 'collection interrupted'):
                        runtime.run_once(execution_id='job')
                self.assertNotIn('retry_error', state)
                self.assertIsInstance(state.get('conflict'), StorageIsolationError)
                self.assertIsNone(runtime.kernel.get('job').result)
                with contextlib.closing(sqlite3.connect((root / 'kernel').as_uri() + '?mode=ro', uri=True)) as db, db:
                    rows = db.execute('SELECT fact_json,state,decision_json FROM kernel_completion_authority '
                                      'WHERE execution_id=?', ('job',)).fetchall()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0][1:], ('unknown', None))
                self.assertEqual(json.loads(rows[0][0])['outcome']['captured_failure']['outcome']['message'],
                                 'original failure')
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)
            deferred = runtime._settlement_journal.inspect('job', timeout_seconds=1)[0]['deferred']
            self.assertEqual(deferred['kind'], 'late_thread_fact')
            captured = deferred['outcome']['captured_failure']
            self.assertEqual(captured['outcome']['message'], 'original failure')
            self.assertTrue(captured['sample'])
