"""Actual thread return retains an unknown Kernel fact before publication."""
import contextlib
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel import runtime as runtime_module


def handler(payload, context):
    return {'real': payload}


class OwnedUnknownHandlerFactTests(unittest.TestCase):
    def test_actual_return_retains_fact_across_reopen_without_deciding(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'kernel.db'
            runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread')
            original = runtime_module._capture_completion_time
            captured = {}
            def hold_guard(outcome, context):
                captured['token'] = runtime.kernel._begin_budget_sample(context.lease.execution_id)
                captured['budget'] = context.budget_envelope
                original(outcome, context)
            try:
                runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                    correlation_id='x', timeout_seconds=10, payload={'number': 1}))
                with patch.object(runtime_module, '_capture_completion_time', side_effect=hold_guard):
                    snapshot = runtime.run_once(execution_id='x')
                self.assertEqual(snapshot.state, 'running')
                with contextlib.closing(sqlite3.connect(path)) as reader, reader:
                    state, lease_json, fact_json, decision_json, budget_json, clock_json = reader.execute(
                        'SELECT state,lease_json,fact_json,decision_json,budget_json,clock_json '
                        'FROM kernel_completion_authority WHERE execution_id=?', ('x',)).fetchone()
                fact = json.loads(fact_json)
                self.assertEqual(state, 'unknown')
                self.assertIsNone(decision_json)
                self.assertEqual(json.loads(lease_json), snapshot.lease.to_dict())
                self.assertEqual(fact['source'], 'thread_handler')
                self.assertEqual(fact['outcome']['value'], {'real': {'number': 1}})
                self.assertFalse(fact['outcome']['completion_time_known'])
                self.assertEqual(json.loads(clock_json), fact['outcome']['completion_clock_proof'])
                self.assertEqual(json.loads(budget_json)['constraints'], captured['budget'].to_dict()['constraints'])
                runtime.kernel._finish_budget_sample(captured['token'], 'x', captured['budget'])
                captured.pop('token')
            finally:
                if 'token' in captured:
                    runtime.kernel._finish_budget_sample(captured['token'], 'x', captured['budget'])
                runtime.close()
            reopened = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread')
            try:
                reopened.submit(reopened.command('work', execution_id='y', idempotency_key='y',
                    correlation_id='y', timeout_seconds=10, payload={}))
                sibling = reopened.kernel.claim_and_start('sibling', execution_id='y')
                sibling_budget = reopened.kernel.prepare_execution_budget(sibling)
                sibling_token = reopened.kernel._begin_budget_sample('y')
                try:
                    blocked = reopened.recover_completions(timeout_seconds=1)
                    self.assertTrue(any(item.get('state') == 'unknown' for item in blocked), blocked)
                    self.assertEqual(reopened.kernel.get('x').state, 'running')
                finally:
                    reopened.kernel._finish_budget_sample(sibling_token, 'y', sibling_budget)
                reports = reopened.recover_completions(timeout_seconds=1)
                self.assertTrue(any(item.get('state') == 'unknown' for item in reports), reports)
                self.assertEqual(reopened.kernel.get('x').state, 'running')
                with contextlib.closing(sqlite3.connect(path)) as reader, reader:
                    self.assertEqual(reader.execute('SELECT state,decision_json FROM kernel_completion_authority').fetchone(),
                                     ('unknown', None))
            finally:
                reopened.close()

    def test_late_upper_bound_remains_unknown_after_restart(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'kernel.db'
            clock = [time.time()]
            runtime = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', now=lambda: clock[0])
            original = runtime_module._capture_completion_time
            captured = {}
            def hold_guard(outcome, context):
                captured['token'] = runtime.kernel._begin_budget_sample(context.lease.execution_id)
                captured['budget'] = context.budget_envelope
                original(outcome, context)
            try:
                runtime.submit(runtime.command('work', execution_id='x', idempotency_key='x',
                    correlation_id='x', timeout_seconds=10, payload={'number': 1}))
                with patch.object(runtime_module, '_capture_completion_time', side_effect=hold_guard):
                    snapshot = runtime.run_once(execution_id='x')
                self.assertEqual(snapshot.state, 'running')
                with contextlib.closing(sqlite3.connect(path)) as reader, reader:
                    state, lease_json, fact_json, decision_json, budget_json, clock_json = reader.execute(
                        'SELECT state,lease_json,fact_json,decision_json,budget_json,clock_json '
                        'FROM kernel_completion_authority WHERE execution_id=?', ('x',)).fetchone()
                fact = json.loads(fact_json)
                self.assertEqual(state, 'unknown')
                self.assertIsNone(decision_json)
                self.assertEqual(json.loads(lease_json), snapshot.lease.to_dict())
                self.assertEqual(fact['source'], 'thread_handler')
                self.assertEqual(fact['outcome']['value'], {'real': {'number': 1}})
                self.assertFalse(fact['outcome']['completion_time_known'])
                self.assertEqual(json.loads(clock_json), fact['outcome']['completion_clock_proof'])
                self.assertEqual(json.loads(budget_json)['constraints'], captured['budget'].to_dict()['constraints'])
                runtime.kernel._finish_budget_sample(captured['token'], 'x', captured['budget'])
                captured.pop('token')
            finally:
                if 'token' in captured:
                    runtime.kernel._finish_budget_sample(captured['token'], 'x', captured['budget'])
                runtime.close()
            clock[0] += 20
            reopened = Kernel.open_sqlite(path, {'work': handler}, isolation_mode='thread', now=lambda: clock[0])
            try:
                reports = reopened.recover_completions(timeout_seconds=1)
                self.assertTrue(any(item.get('state') == 'unknown' for item in reports), reports)
                self.assertEqual(reopened.kernel.get('x').state, 'running')
                with contextlib.closing(sqlite3.connect(path)) as reader, reader:
                    self.assertEqual(reader.execute('SELECT state,decision_json FROM kernel_completion_authority').fetchone(),
                                     ('unknown', None))
            finally:
                reopened.close()
