"""Synthetic adapter with a real authenticated ToolServer callback and SDK Run."""
import json
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.files import FileTools


@unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
class ServiceCleanupTests(unittest.TestCase):
    def test_live_callback_keeps_fixed_instance_owned_after_adapter_returns(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        entered, release, callback_returned = threading.Event(), threading.Event(), threading.Event()
        second_entered = threading.Event()
        requests, client_errors = [], []
        original_read = FileTools.read

        def gated_read(files, path):
            if path == 'owned.txt':
                entered.set()
                try:
                    if not release.wait(30):
                        raise TimeoutError('callback gate timed out')
                    return original_read(files, path)
                finally:
                    callback_returned.set()
            return original_read(files, path)

        class Adapter:
            def capabilities(self):
                return {'resume': True}

            def execute(self, request, context):
                requests.append(request.invocation_id)
                context.charge_turn()
                session = request.session_id or 'synthetic:' + request.invocation_id
                context.bind_session(session)
                if request.input == 'first':
                    request_http = Request(context.tool_endpoint + '/call',
                        data=json.dumps({'name': 'file_read', 'arguments': {'path': 'owned.txt'}}).encode(),
                        headers={'Authorization': 'Bearer ' + context.tool_token,
                                 'Content-Type': 'application/json'})
                    def make_call():
                        try:
                            with urlopen(request_http, timeout=20) as response:
                                response.read()
                        except Exception as exc:
                            # Closing the server interrupts the client's socket;
                            # the SDK-owned callback itself remains gated.
                            client_errors.append(type(exc).__name__)
                    threading.Thread(target=make_call, daemon=True).start()
                    if not entered.wait(15):
                        raise TimeoutError('authenticated callback did not enter')
                else:
                    second_entered.set()
                return RuntimeResult('done', session)

        spec = ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'},
            'instance': {'mode': 'fixed'}, 'files': {'read': ['owned.txt']}}}, defaults={
            'runtime': {'model': 'synthetic/model'}, 'concurrency': {'application': 3},
            'budget': {'seconds': 120, 'agent_calls': 8, 'model_turns': 8}})
        adapter = Adapter()
        with tempfile.TemporaryDirectory() as directory, patch.object(FileTools, 'read', gated_read):
            app = AgentApp(spec, state_dir=directory, adapter=adapter)
            try:
                first = app.worker('first', request_id='first', session_key='A')
                self.assertTrue(entered.wait(30))
                second = app.worker('second', request_id='second', session_key='B')
                first_deadline = first.snapshot['deadline']
                second_deadline = second.snapshot['deadline']
                with self.assertRaises(AgentExecutionError):
                    first.run.wait(35)
                effect = app.runtime.kernel.get_effect('runtime:' + first.invocation_id)
                # The ToolServer's real bounded close fails while dispatch is
                # alive, so the outer runtime effect is genuinely unknown.
                self.assertEqual(effect.state, 'indeterminate')
                self.assertFalse(callback_returned.is_set())
                self.assertEqual(first.snapshot['instance']['instance_id'], second.snapshot['instance']['instance_id'])
                self.assertEqual(second.run.usage['agent_calls']['spent'], 0)
                self.assertEqual(second.run.usage['model_turns']['spent'], 0)
                self.assertFalse(second_entered.wait(1))
                self.assertIsNone(app.store.get(second.invocation_id)['command'])
                self.assertEqual(first.snapshot['deadline'], first_deadline)
                self.assertEqual(second.snapshot['deadline'], second_deadline)
                self.assertGreater(first_deadline, time.time())
                self.assertGreater(second_deadline, time.time())
                release.set()
                self.assertTrue(callback_returned.wait(10))
                # The callback can now end, but the business result remains
                # indeterminate; cleanup must not manufacture success.
                self.assertEqual(app.runtime.kernel.get_effect(effect.effect_id).state, 'indeterminate')
                self.assertFalse(second_entered.wait(1))
                self.assertEqual(second.run.usage['agent_calls']['spent'], 0)
                self.assertNotIn(second.invocation_id, requests)
                second.cancel()
                with self.assertRaises(AgentExecutionError):
                    second.run.wait(20)
            finally:
                release.set()
                app.close(timeout=20)

    def test_committed_effect_retains_fixed_instance_until_registered_worker_exits(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        entered, release, exited, second_entered = (threading.Event() for _ in range(4))
        requests, auth_observed = [], []
        class Adapter:
            def capabilities(self):
                return {'resume': True}
            def execute(self, request, context):
                requests.append(request.invocation_id)
                context.charge_turn()
                session = request.session_id or 'synthetic:' + request.invocation_id
                context.bind_session(session)
                http = Request(context.tool_endpoint + '/call',
                    data=json.dumps({'name': 'agent_context', 'arguments': {}}).encode(),
                    headers={'Authorization': 'Bearer ' + context.tool_token,
                             'Content-Type': 'application/json'})
                with urlopen(http, timeout=10) as response:
                    auth_observed.append(json.load(response))
                if request.input == 'first':
                    def owned_worker():
                        entered.set()
                        try:
                            if not release.wait(30):
                                raise TimeoutError('owned worker gate timed out')
                        finally:
                            exited.set()
                    worker = threading.Thread(target=owned_worker, daemon=True)
                    context.register_worker(worker)
                    worker.start()
                    if not entered.wait(10):
                        raise TimeoutError('owned worker did not start')
                else:
                    second_entered.set()
                return RuntimeResult('done', session)
        spec = ApplicationSpec({'worker': {'lifetime': 'service', 'trigger': {'mode': 'message'},
            'instance': {'mode': 'fixed'}}}, defaults={'runtime': {'model': 'synthetic/model'},
            'concurrency': {'application': 3}, 'budget': {'seconds': 120, 'agent_calls': 8, 'model_turns': 8}})
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec, state_dir=directory, adapter=Adapter())
            try:
                first = app.worker('first', request_id='first', session_key='A')
                self.assertTrue(entered.wait(30))
                second = app.worker('second', request_id='second', session_key='B')
                first_deadline, second_deadline = first.snapshot['deadline'], second.snapshot['deadline']
                with self.assertRaises(AgentExecutionError):
                    first.run.wait(35)
                row = app.store.get(first.invocation_id)
                execution = app.runtime.kernel.get(row['command']['execution_id'])
                effect = app.runtime.kernel.get_effect('runtime:' + first.invocation_id)
                receipt = app.orchestrator.get_command_receipt(row['run_id'], 'finish:' + first.invocation_id)
                self.assertEqual(effect.state, 'committed')
                self.assertEqual(effect.name, 'agent.runtime')
                self.assertEqual(effect.request, {'invocation_id': first.invocation_id})
                self.assertEqual(execution.state, 'failed')
                self.assertEqual((effect.execution_id, effect.attempt, effect.fence),
                                 (execution.execution_id, execution.attempt, execution.fence))
                self.assertIsNotNone(receipt)
                self.assertEqual(receipt['state'], 'failed')
                self.assertFalse(exited.is_set())
                self.assertEqual(first.snapshot['instance']['instance_id'], second.snapshot['instance']['instance_id'])
                with app.store.transaction() as db:
                    reserved = db.execute("SELECT state FROM agent_resource_ownership WHERE invocation_id=?",
                                          (first.invocation_id,)).fetchone()
                self.assertIsNotNone(reserved)
                self.assertEqual(reserved[0], 'reserved')
                self.assertFalse(second_entered.wait(1))
                self.assertEqual(second.run.usage['agent_calls']['spent'], 0)
                self.assertEqual(second.run.usage['model_turns']['spent'], 0)
                self.assertIsNone(app.store.get(second.invocation_id)['command'])
                self.assertEqual(first.snapshot['deadline'], first_deadline)
                self.assertEqual(second.snapshot['deadline'], second_deadline)
                self.assertGreater(min(first_deadline, second_deadline), time.time())
                release.set()
                self.assertTrue(exited.wait(10))
                self.assertEqual(second.run.wait(35), 'done')
                self.assertTrue(second_entered.is_set())
                with app.store.transaction() as db:
                    reserved = db.execute("SELECT state FROM agent_resource_ownership WHERE invocation_id=?",
                                          (first.invocation_id,)).fetchone()
                self.assertIsNotNone(reserved)
                self.assertNotEqual(reserved[0], 'reserved')
                self.assertEqual(len(requests), 2)
                self.assertTrue(all(not reply.get('isError') for reply in auth_observed))
            finally:
                release.set()
                app.close(timeout=20)


if __name__ == '__main__':
    unittest.main()
