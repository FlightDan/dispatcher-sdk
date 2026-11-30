"""Prelaunch abort is durable only when process creation was never attempted."""
from pathlib import Path
import os
import socket
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.native_ownership import NativeCleanupUnknownError, NativeOwnershipLedger
from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeError
from dispatcher_sdk.agents.resource_ownership import ResourceOwnershipLedger
from dispatcher_sdk.agents.runtime import RuntimeRequest
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class FaultSocket:
    def __init__(self, error):
        self.error = error
    def __getattr__(self, name):
        if name == ('socket' if os.name == 'nt' else 'socketpair'):
            def fail(*args, **kwargs):
                raise self.error
            return fail
        return getattr(socket, name)


class PrelaunchTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.store = AgentStore(self.root / 'control.sqlite3')
        row = self.store.accept('request', 'worker', 'v', agent_defaults(), 'x', 'x')
        self.identity = {'invocation_id': row['invocation_id'], 'execution_id': 'e', 'lease_id': 'l',
                         'attempt': 1, 'fence': 2, 'effect_id': 'runtime:' + row['invocation_id'],
                         'deadline': time.time() + 30}
        self.ledger = NativeOwnershipLedger(self.store, self.root / 'receipts')

    def test_exact_identity_prepared_only_and_resource_proof(self):
        operation = self.ledger.prepare(self.identity)
        with self.assertRaises(AgentConflictError):
            self.ledger.abort_prelaunch(operation['operation_id'], {**self.identity, 'fence': 3})
        with self.assertRaises(NativeCleanupUnknownError):
            self.ledger.complete(operation['operation_id'])
        receipt = self.ledger.abort_prelaunch(operation['operation_id'], self.identity)
        reopened = NativeOwnershipLedger(AgentStore(self.root / 'control.sqlite3'), self.root / 'receipts')
        self.assertEqual(reopened.complete(operation['operation_id']), receipt)
        self.assertEqual(receipt['launch'], 'not_launched')
        self.assertNotIn('tree_cleanup', receipt)
        with self.assertRaises(AgentConflictError):
            reopened.authorize(operation['operation_id'], self.identity)
        capacity = {'active': 1, 'roles': {'worker': 1}, 'memory': 10}
        resources = ResourceOwnershipLedger(self.store, reopened, 'host', capacity)
        item = {**self.identity, 'run_id': 'run', 'role': 'worker', 'session': 's', 'memory': 1}
        effect = SimpleNamespace(**{k: item[k] for k in ('effect_id', 'execution_id', 'lease_id', 'attempt', 'fence')},
                                 name='agent.runtime', request={'invocation_id': item['invocation_id']})
        kernel = SimpleNamespace(get_effect=lambda _: effect)
        self.assertEqual(resources._proof(item, kernel)['receipts'], [receipt])
        other = reopened.prepare(self.identity)
        reopened.authorize(other['operation_id'], self.identity)
        with self.assertRaises(AgentConflictError):
            reopened.abort_prelaunch(other['operation_id'], self.identity)
        # An additional uncertain operation must still prevent resource release.
        self.assertIsNone(resources._proof(item, kernel))

    def test_workdir_failure_records_abort_but_popen_failure_stays_unknown(self):
        identity, ledger = self.identity, self.ledger
        resources = []
        class Context:
            tool_endpoint = tool_token = None
            def cancelled(self): return False
            def prepare_native(self): return ledger.prepare(identity)
            def abort_native_prelaunch(self, operation_id): return ledger.abort_prelaunch(operation_id, identity)
            def register_resource(self, resource): resources.append(resource)
        request = RuntimeRequest(identity['invocation_id'], 'worker', agent_defaults(), 'p', 'i',
                                 self.root / 'workspace', self.root / 'runtime', None, identity['deadline'])
        proxy = SimpleNamespace(base_url='http://127.0.0.1:1', token='fixture')
        def execute():
            OpenCodeAdapter()._execute_metered(request, Context(), 'unused', 'p', 'm', proxy, '@ai-sdk/openai-compatible')
        with patch('dispatcher_sdk.agents.opencode._prepare_native_workdir', side_effect=OSError('workdir failure')), \
             patch('dispatcher_sdk.agents.opencode.subprocess.Popen') as popen:
            with self.assertRaisesRegex(OpenCodeError, 'process or transport') as caught:
                execute()
            self.assertEqual(str(caught.exception.__cause__), 'workdir failure')
            popen.assert_not_called()
        first = ledger.for_invocation(identity['invocation_id'])[0]
        self.assertEqual(ledger.complete(first['operation_id'])['launch'], 'not_launched')
        launch_error = OSError('uncertain launch')
        with patch('dispatcher_sdk.agents.opencode.subprocess.Popen', side_effect=launch_error) as popen:
            with self.assertRaises(NativeCleanupUnknownError) as caught:
                execute()
            popen.assert_called_once()
        evidence = caught.exception.__cause__
        self.assertIsInstance(evidence.body_error, OpenCodeError)
        self.assertIs(evidence.body_error.__cause__, launch_error)
        self.assertEqual(len(evidence.cleanup_errors), 1)
        self.assertEqual(str(evidence.cleanup_errors[0]), 'native endpoint cleanup remains unconfirmed')
        self.assertEqual(len(resources), 2)
        self.assertFalse(resources[1].cleanup_complete)
        second = ledger.for_invocation(identity['invocation_id'])[1]
        self.assertNotEqual(first['operation_id'], second['operation_id'])
        with self.assertRaises(NativeCleanupUnknownError):
            ledger.complete(second['operation_id'])

    def test_failed_abort_recording_preserves_original_error(self):
        ledger, identity = self.ledger, self.identity
        socket_error = OSError('original workdir failure')
        receipt_error = RuntimeError('ledger unavailable')
        operations = []
        class Context:
            tool_endpoint = tool_token = None
            def cancelled(self): return False
            def prepare_native(self):
                operation = ledger.prepare(identity)
                operations.append(operation)
                return operation
            def abort_native_prelaunch(self, operation_id):
                if operation_id != operations[0]['operation_id']:
                    raise AssertionError('wrong operation')
                raise receipt_error
        request = RuntimeRequest(self.identity['invocation_id'], 'worker', agent_defaults(), 'p', 'i',
                                 self.root / 'workspace', self.root / 'runtime', None, self.identity['deadline'])
        proxy = SimpleNamespace(base_url='http://127.0.0.1:1', token='fixture')
        with patch('dispatcher_sdk.agents.opencode._prepare_native_workdir', side_effect=socket_error), \
             patch('dispatcher_sdk.agents.opencode.subprocess.Popen') as popen:
            with self.assertRaises(NativeCleanupUnknownError) as caught:
                OpenCodeAdapter()._execute_metered(request, Context(), 'unused', 'p', 'm', proxy, '@ai-sdk/openai-compatible')
            popen.assert_not_called()
        evidence = caught.exception.__cause__
        self.assertIs(evidence.body_error, socket_error)
        self.assertEqual(evidence.cleanup_errors, (receipt_error,))
        self.assertEqual(len(operations), 1)
        with self.assertRaises(NativeCleanupUnknownError):
            ledger.complete(operations[0]['operation_id'])

    def test_socket_acquisition_error_cannot_prove_prelaunch_cleanup(self):
        ledger, identity = self.ledger, self.identity
        resources, aborted = [], []
        class Context:
            tool_endpoint = tool_token = None
            def cancelled(self): return False
            def prepare_native(self): return ledger.prepare(identity)
            def register_resource(self, resource): resources.append(resource)
            def abort_native_prelaunch(self, operation_id):
                aborted.append(operation_id)
                return ledger.abort_prelaunch(operation_id, identity)
        request = RuntimeRequest(identity['invocation_id'], 'worker', agent_defaults(), 'p', 'i',
                                 self.root / 'workspace', self.root / 'runtime', None, identity['deadline'])
        proxy = SimpleNamespace(base_url='http://127.0.0.1:1', token='fixture')
        original = OSError('socket acquisition unknown')
        with patch('dispatcher_sdk.agents.opencode.socket', FaultSocket(original)), \
             patch('dispatcher_sdk.agents.opencode.subprocess.Popen') as popen:
            with self.assertRaises(NativeCleanupUnknownError) as caught:
                OpenCodeAdapter()._execute_metered(request, Context(), 'unused', 'p', 'm', proxy,
                                                 '@ai-sdk/openai-compatible')
            popen.assert_not_called()
        evidence = caught.exception.__cause__
        self.assertIsInstance(evidence.body_error, OpenCodeError)
        self.assertIs(evidence.body_error.__cause__, original)
        self.assertEqual(aborted, [])
        self.assertEqual(len(resources), 1)
        self.assertTrue(resources[0].acquisition_pending)
        self.assertFalse(resources[0].cleanup_complete)
        operation = ledger.for_invocation(identity['invocation_id'])[0]
        self.assertEqual(operation['state'], 'prepared')
        with self.assertRaises(NativeCleanupUnknownError):
            ledger.complete(operation['operation_id'])
