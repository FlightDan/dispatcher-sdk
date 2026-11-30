"""AgentApp shutdown retains ownership until real child waiter threads exit."""
import json
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import _HOSTS, _HOSTS_LOCK


def call_tool(context, name, arguments):
    request = Request(context.tool_endpoint + '/call',
        data=json.dumps({'name': name, 'arguments': arguments}).encode(),
        headers={'Authorization': 'Bearer ' + context.tool_token, 'Content-Type': 'application/json'})
    with urlopen(request, timeout=30) as response:
        return json.load(response)


class AgentAppShutdownTests(unittest.TestCase):
    def test_concurrent_close_is_bounded_and_cannot_remove_replacement_host(self):
        from dispatcher_sdk.execution_kernel import ExecutionNotFoundError

        entered, release, finished = threading.Event(), threading.Event(), threading.Event()
        errors = []
        spec = ApplicationSpec({'worker': {}}, defaults={'runtime': {'model': 'synthetic/model'}})
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec, state_dir=directory, adapter=object())
            original_close = app.orchestrator.close
            def gated_close():
                original_close()
                entered.set()
                if not release.wait(20):
                    raise TimeoutError('test close gate timed out')
            def close():
                try:
                    app.close(timeout=15)
                except BaseException as exc:
                    errors.append(exc)
            first = threading.Thread(target=close)
            def waiting_close():
                close()
                finished.set()
            later = threading.Thread(target=waiting_close)
            try:
                with patch.object(app.orchestrator, 'close', side_effect=gated_close) as close_store:
                    first.start()
                    self.assertTrue(entered.wait(10))
                    with self.assertRaisesRegex(TimeoutError, 'another application close'):
                        app.close(timeout=.05)
                    later.start()
                    self.assertFalse(finished.wait(.05))
                    close_store.assert_called_once_with()
                    release.set()
                    first.join(10)
                    later.join(10)
                    self.assertFalse(first.is_alive())
                    self.assertFalse(later.is_alive())
                    self.assertEqual(errors, [])
                    close_store.assert_called_once_with()
                with AgentApp(spec, state_dir=directory, adapter=object()) as replacement:
                    app.close(timeout=1)
                    with _HOSTS_LOCK:
                        self.assertIs(_HOSTS.get(replacement.host_key), replacement)
                    self.assertIsNotNone(replacement._host_lock)
                    with self.assertRaises(ExecutionNotFoundError):
                        replacement.runtime.kernel.get('missing-execution')
            finally:
                release.set()
                first.join(10)
                if later.ident is not None:
                    later.join(10)
                if not app._closed:
                    app.close(timeout=15)

    def test_close_retains_kernel_routing_and_host_lock_until_waiter_exits(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest(f'loopback denied: {exc}')
        tail_entered, release_tail = threading.Event(), threading.Event()
        observed = {}

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                if request.agent == 'parent':
                    response = call_tool(context, 'agent_send',
                        {'agent': 'child', 'input': 'work', 'request_id': 'child'})
                    if response.get('isError'):
                        raise RuntimeError('agent_send failed')
                return RuntimeResult('DONE', 'synthetic:' + request.invocation_id)

        spec = ApplicationSpec({
            'parent': {'trigger': {'mode': 'call'}},
            'child': {'trigger': {'mode': 'call'}, 'access': {'send': ['parent']}},
        }, defaults={'runtime': {'model': 'synthetic/model'},
                     'concurrency': {'application': 2},
                     'budget': {'seconds': 90, 'agent_calls': 5, 'model_turns': 5}})
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec, state_dir=directory, adapter=Adapter())
            original_wait = app.coordination._wait
            def hold_waiter_tail(row, context):
                # Delegate the actual SDK child wait unchanged; hold only the
                # waiter thread's return after that wait and its cleanup.
                original_wait(row, context)
                if row['agent'] == 'child':
                    observed['execution_id'] = row['command']['execution_id']
                    observed['waiter'] = threading.current_thread()
                    tail_entered.set()
                    if not release_tail.wait(70):
                        raise TimeoutError('test waiter gate timed out')
            app.coordination._wait = hold_waiter_tail
            try:
                invocation = app.parent('work', request_id='shutdown-root')
                self.assertTrue(tail_entered.wait(40), 'SDK child waiter did not reach its tail')
                self.assertTrue(observed['waiter'].is_alive())
                self.assertEqual(app.runtime.kernel.get(observed['execution_id']).state, 'succeeded')
                self.assertEqual(invocation.run.wait(30), 'DONE')
                with patch.object(app.orchestrator, 'close', wraps=app.orchestrator.close) as close_store:
                    with self.assertRaisesRegex(TimeoutError, 'child waiters have not stopped'):
                        app.close(timeout=5)
                    close_store.assert_not_called()
                    self.assertTrue(observed['waiter'].is_alive())
                    self.assertIsNotNone(app._host_lock)
                    with _HOSTS_LOCK:
                        self.assertIs(_HOSTS.get(app.host_key), app)
                    # A public Kernel read and competing host acquisition show
                    # that its original storage and exclusive OS lock remain owned.
                    self.assertEqual(app.runtime.kernel.get(observed['execution_id']).state, 'succeeded')
                    try:
                        competing = AgentApp(spec, state_dir=directory, adapter=Adapter())
                    except RuntimeError as exc:
                        self.assertIn('another agent host owns', str(exc))
                    else:
                        competing.close(timeout=10)
                        self.fail('a competing host acquired the unreleased state directory')
                    release_tail.set()
                    observed['waiter'].join(10)
                    self.assertFalse(observed['waiter'].is_alive())
                    app.close(timeout=15)
                    close_store.assert_called_once_with()
                self.assertIsNone(app._host_lock)
                with _HOSTS_LOCK:
                    self.assertIsNone(_HOSTS.get(app.host_key))
                replacement = AgentApp(spec, state_dir=directory, adapter=Adapter())
                replacement.close(timeout=10)
            finally:
                release_tail.set()
                if not app._closed:
                    app.close(timeout=15)


if __name__ == '__main__':
    unittest.main()
