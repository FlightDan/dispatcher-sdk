"""A second live execution must retain ownership of its pending clock fact."""
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from tests import test_runtime_delivery_v8_integration as fixture


class _HandlerState:
    pass


_HANDLER_STATE = _HandlerState()


class CrossExecutionCompletionGuardTests(unittest.TestCase):
    def test_other_live_owner_acknowledges_its_exact_sample(self):
        root = Path(tempfile.mkdtemp(prefix='sdk-cross-execution-completion-'))
        b_entered, arm_b, b_armed = threading.Event(), threading.Event(), threading.Event()
        release_b, b_acked = threading.Event(), threading.Event()
        calls, candidates, errors, outcomes, evidence = [], [], [], {}, {}
        _HANDLER_STATE.data = dict(calls=calls, entered=b_entered, arm=arm_b, armed=b_armed,
                              release=release_b, acked=b_acked, evidence=evidence)
        def handler(payload, context):
            state = _HANDLER_STATE.data
            execution = context.command.execution_id
            state['calls'].append(execution)
            if execution == 'other':
                state['entered'].set()
                if not state['arm'].wait(20 if os.name == 'nt' else 8):
                    raise TimeoutError('A did not reach completion')
                capture = _KernelBudgetCapture(context._kernel, execution)
                token = context._kernel._begin_budget_sample(
                    execution, _owner=capture, _lease=context.lease,
                    timeout_seconds=2.0 if os.name == 'nt' else .1,
                )
                fact = context.budget_envelope.recheckpoint(sample=sample_clock(wall_time=time.time()))
                capture._captured(token, fact)
                state['evidence'].update(token=token, fact=fact.to_dict(), capture=capture,
                                         owner_thread=threading.get_ident())
                state['armed'].set()
                if not state['release'].wait(20 if os.name == 'nt' else 8):
                    raise TimeoutError('B sample release missing')
                capture.finish_pending(context.budget_envelope, timeout_seconds=5 if os.name == 'nt' else 2)
                state['evidence']['ack_thread'] = threading.get_ident()
                state['evidence']['published_token'] = capture._published_token
                state['acked'].set()
            return execution
        handler.__execution_kernel_revision__ = 'cross-execution-completion-guard-v1'
        exec_timeout = 30 if os.name == 'nt' else 6
        join_timeout = 35 if os.name == 'nt' else 8
        runtime, activation = fixture.RuntimeDeliveryV8IntegrationTests().prepare(root, handler, timeout_seconds=exec_timeout)
        runtime.submit(runtime.command('work', execution_id='other', idempotency_key='other',
            correlation_id='other', timeout_seconds=exec_timeout, payload={}))
        original = runtime.kernel._complete_owned_handler_result
        def complete(owner, lease, result, **kwargs):
            if lease.execution_id != 'job':
                return original(owner, lease, result, **kwargs)
            candidates.append(result.to_dict())
            if len(candidates) == 1:
                arm_b.set()
                if not b_armed.wait(15 if os.name == 'nt' else 6):
                    raise TimeoutError('B sample was not armed')
                token = evidence['token']
                with runtime.kernel._control_lock(5.0 if os.name == 'nt' else 1.0):
                    row = runtime.kernel._connection.execute(
                        'SELECT execution_id FROM kernel_budget_samples WHERE token=?', (token,)).fetchone()
                    evidence['marker_before'] = None if row is None else row[0]
                    evidence['owner_before'] = runtime.kernel._budget_sample_owners.get(token) is evidence['capture']
            try:
                return original(owner, lease, result, **kwargs)
            except Exception as error:
                evidence.setdefault('completion_errors', []).append(str(error))
                raise
            finally:
                if len(candidates) == 1:
                    try:
                        token = evidence.get('token')
                        with runtime.kernel._control_lock(5.0 if os.name == 'nt' else 1.0):
                            row = runtime.kernel._connection.execute(
                                'SELECT execution_id FROM kernel_budget_samples WHERE token=?', (token,)).fetchone()
                            evidence['marker_after'] = None if row is None else row[0]
                            evidence['owner_after'] = runtime.kernel._budget_sample_owners.get(token) is evidence.get('capture')
                    finally:
                        release_b.set()
                    b_acked.wait(15 if os.name == 'nt' else 5)
        def run(execution):
            try:
                outcomes[execution] = runtime.run_once(execution_id=execution)
            except BaseException as error:
                errors.append((execution, repr(error)))
        b = threading.Thread(target=run, args=('other',))
        a = threading.Thread(target=run, args=('job',))
        try:
            with patch.object(runtime.kernel, '_complete_owned_handler_result', side_effect=complete):
                b.start()
                self.assertTrue(b_entered.wait(20 if os.name == 'nt' else 6), f'B handler did not start: {errors}')
                a.start()
                a.join(join_timeout)
                b.join(join_timeout)
            self.assertFalse(a.is_alive())
            self.assertFalse(b.is_alive())
            self.assertFalse(errors)
            self.assertTrue(b_acked.is_set())
            self.assertEqual(evidence['marker_before'], 'other')
            self.assertEqual(evidence['marker_after'], 'other')
            self.assertTrue(evidence['owner_before'] and evidence['owner_after'])
            self.assertEqual(evidence['owner_thread'], evidence['ack_thread'])
            self.assertEqual(evidence['published_token'], evidence['token'])
            self.assertEqual(sorted(calls), ['job', 'other'])
            self.assertGreaterEqual(len(candidates), 2)
            self.assertIn('global budget sample is unresolved', evidence['completion_errors'][0])
            self.assertTrue(all(candidate == candidates[0] for candidate in candidates))
            with runtime.kernel._control_lock(5.0 if os.name == 'nt' else 1.0):
                receipt = runtime.kernel._connection.execute(
                    'SELECT input_json FROM kernel_budget_sample_receipts WHERE token=?',
                    (evidence['token'],)).fetchone()
            self.assertEqual(json.loads(receipt[0]), evidence['fact'])
            self.assertEqual(outcomes['job'].state, 'succeeded')
            self.assertEqual(outcomes['job'].result.result_id, candidates[0]['result_id'])
        finally:
            arm_b.set()
            release_b.set()
            if a.ident is not None:
                a.join(join_timeout)
            if b.ident is not None:
                b.join(join_timeout)
            saved = {k: v for k, v in evidence.items() if k != 'capture'}
            saved.update(candidates=candidates, calls=calls, errors=errors,
                         outcomes={k: v.state for k, v in outcomes.items()})
            (root / 'evidence.json').write_text(json.dumps(saved, indent=2))
            print('cross_execution_evidence=' + str(root / 'evidence.json'))
            try:
                runtime.close()
            finally:
                activation.close(deadline_at=time.monotonic() + (8 if os.name == 'nt' else 2))
