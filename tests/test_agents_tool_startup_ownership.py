"""A failed ToolServer call retains its product-published startup owner."""

import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents import application
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.tools import ToolServer


_RETAINED = []


class ToolStartupOwnershipTests(unittest.TestCase):
    def test_real_server_constructed_then_raises_retains_pending_owner(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except PermissionError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        fixture = {'app': None, 'server': None, 'constructed': False, 'sentinel': None,
                   'constructor_calls': 0, 'adapter_calls': 0, 'close_thread': None,
                   'close_errors': [], 'resources_at_entry': None, 'contexts_at_entry': None,
                   'dispatch_submitted': False}
        _RETAINED.append(fixture)

        def cleanup():
            app, server, sentinel = fixture['app'], fixture['server'], fixture['sentinel']
            if app is None:
                # A failed app construction may itself own partially acquired
                # resources; retain the fixture instead of assuming otherwise.
                raise RuntimeError('application construction ownership unknown')
            never_submitted = not fixture['dispatch_submitted'] and fixture['constructor_calls'] == 0
            done = threading.Event()
            def close():
                try:
                    if not never_submitted:
                        # Only the fixture knows this completed constructor's
                        # exact server identity; use the product-published
                        # owner when it already holds that same object.
                        if server is None or not fixture['constructed']:
                            raise RuntimeError('fixture cannot prove exact server ownership')
                        if sentinel is not None:
                            attached = sentinel.attached_server()
                            if attached is None:
                                sentinel.attach(server)
                            elif attached is not server:
                                raise RuntimeError('startup owner refers to a different server')
                            sentinel.close()
                        else:
                            # Missing sentinel is a failure; dispose only the
                            # exact captured server to avoid leaking it.
                            server.close()
                except BaseException as exc:
                    fixture['close_errors'].append(exc)
                try:
                    app.close(timeout=10)
                except BaseException as exc:
                    fixture['close_errors'].append(exc)
                finally:
                    done.set()
            worker = threading.Thread(target=close, daemon=True)
            fixture['close_thread'] = worker
            worker.start()
            if not done.wait(15):
                raise TimeoutError('fixture close unfinished; exact owners retained')
            worker.join(2)
            if worker.is_alive():
                raise TimeoutError('fixture close thread exit unconfirmed')
            if fixture['close_errors']:
                errors = fixture['close_errors']
                raise next((e for e in errors if not isinstance(e, Exception)), errors[0])
            if (server is not None and not server.cleanup_complete) or not app._closed:
                raise RuntimeError('fixture server or app cleanup unconfirmed')
            _RETAINED.remove(fixture)

        self.addCleanup(cleanup)

        class Adapter:
            def capabilities(self):
                return {'technical_retries': 'verified_native_prelaunch', 'resume': True}
            def execute(self, request, context):
                fixture['adapter_calls'] += 1
                return RuntimeResult('unexpected', 'synthetic')

        spec = ApplicationSpec({'worker': {'recovery': {'technical_retries': 2}}}, defaults={
            'runtime': {'model': 'synthetic/model'},
            'budget': {'seconds': 40, 'agent_calls': 5, 'model_turns': 5}})
        fixture['directory'] = tempfile.mkdtemp(prefix='agent-tool-startup-owner-')
        app = AgentApp(spec, state_dir=fixture['directory'], adapter=Adapter())
        fixture['app'] = app
        original_init = ToolServer.__init__
        original_failure = RuntimeError('injected failure after real server construction')

        def injected_init(server, *args, **kwargs):
            fixture['constructor_calls'] += 1
            with app._resources_lock:
                fixture['resources_at_entry'] = tuple(app._resources)
                fixture['contexts_at_entry'] = tuple(context for _, context in app._local_resource_owners.values())
                startup_type = getattr(application, '_ToolServerStartup', None)
                if startup_type is not None:
                    candidates = [r for r in fixture['resources_at_entry'] if isinstance(r, startup_type)]
                    if len(candidates) == 1:
                        fixture['sentinel'] = candidates[0]
            fixture['server'] = server
            original_init(server, *args, **kwargs)
            fixture['constructed'] = True
            raise original_failure

        with patch.object(ToolServer, '__init__', new=injected_init):
            fixture['dispatch_submitted'] = True
            item = app.worker('input', request_id='request')
            with self.assertRaises(AgentExecutionError):
                item.run.wait(30)
        self.assertEqual(fixture['constructor_calls'], 1)
        self.assertEqual(fixture['adapter_calls'], 0)
        self.assertTrue(fixture['constructed'])
        sentinels = [r for r in fixture['resources_at_entry']
                     if isinstance(r, application._ToolServerStartup)]
        self.assertEqual(len(sentinels), 1)
        sentinel = sentinels[0]
        fixture['sentinel'] = sentinel
        self.assertTrue(any(sentinel in context._owned_resources for context in fixture['contexts_at_entry']))
        self.assertIs(sentinel.attached_server(), fixture['server'])
        self.assertFalse(sentinel.cleanup_complete)
        sentinel.close()
        self.assertTrue(sentinel.cleanup_complete)
        self.assertTrue(fixture['server'].cleanup_complete)
        row = app.store.get(item.invocation_id)
        effect = app.runtime.kernel.get_effect('runtime:' + item.invocation_id)
        self.assertEqual(effect.execution_id, row['command']['execution_id'])
        self.assertEqual(effect.name, 'agent.runtime')
        self.assertEqual(effect.request, {'invocation_id': item.invocation_id})
        self.assertEqual(effect.state, 'indeterminate')
        self.assertIsNone(effect.committed_at)
