"""Host grants shape OpenCode configuration before native execution."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeConfigurationError
from dispatcher_sdk.agents.runtime import RuntimeRequest


class StopBeforeLaunch(Exception):
    pass


class Context:
    tool_endpoint = 'http://127.0.0.1:1234'
    tool_token = 'tool-token'

    def cancelled(self):
        return False

    def prepare_native(self):
        raise StopBeforeLaunch()


class NativeCapabilitiesTests(unittest.TestCase):
    def request(self, directory, tools):
        root = Path(directory)
        return RuntimeRequest('inv', 'agent', {'runtime': {'model': 'provider/model'}, 'tools': tools},
                              'prompt', {}, root, root / 'state', None, time.time() + 60)

    def test_grants_require_revision_and_valid_local_configuration(self):
        invalid = [
            {'allow_shell': 1}, {'allow_shell': True},
            {'mcp_servers': {'x': {'type': 'remote', 'url': 'https://example.test'}}, 'host_tools_revision': 'r'},
            {'mcp_servers': {'dispatcher_fake': {'type': 'local', 'command': ['x']}}, 'host_tools_revision': 'r'},
            {'mcp_servers': {name: {'type': 'local', 'command': ['x']} for name in ('foo', 'foo_bar')},
             'host_tools_revision': 'r'},
            {'workspace_mcp': ('missing',), 'host_tools_revision': 'r'},
            {'mcp_servers': {'dispatcher': {'type': 'local', 'command': ['x']}}, 'host_tools_revision': 'r'},
            {'mcp_servers': {'x': {'type': 'local', 'command': ['x'], 'timeout': True}}, 'host_tools_revision': 'r'},
            {'mcp_servers': {'x': {'type': 'local', 'command': ['x'], 'timeout': 300001}}, 'host_tools_revision': 'r'},
            {'mcp_servers': {'x': {'type': 'local', 'command': ['x'], 'environment': {'BAD=KEY': 'secret'}}}, 'host_tools_revision': 'r'},
            {'host_tools_revision': ' '},
        ]
        for kwargs in invalid:
            with self.subTest(kwargs=kwargs), self.assertRaises(OpenCodeConfigurationError):
                OpenCodeAdapter(**kwargs)
        adapter = OpenCodeAdapter()
        self.assertIsNone(adapter.host_tools_revision)
        with self.assertRaises(AttributeError):
            adapter.host_tools_revision = 'other'

    @unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
    def test_explicit_workspace_mcp_admission_keeps_shell_and_untrusted_servers_denied(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec
        from dispatcher_sdk.agents.application import UnsupportedAgentConfiguration

        servers = {name: {'type': 'local', 'command': ['test-command']}
                   for name in ('modport_author', 'modport_build')}
        adapter = OpenCodeAdapter(allow_shell=True, mcp_servers=servers,
                                  workspace_mcp=('modport_author',), host_tools_revision='test-1')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            work, registry = root / 'work', root / 'registry'
            work.mkdir()
            registry.mkdir(mode=0o700)
            agents = {
                'trusted': {'tools': {'mcp': ['modport_author']}},
                'untrusted': {'tools': {'mcp': ['modport_build']}},
                'shell': {'tools': {'mcp': ['modport_author'], 'shell': True}},
            }
            spec = ApplicationSpec(agents, defaults={
                'runtime': {'model': 'openai/test'},
                'workspace': {'mode': 'persistent', 'path': str(work)},
            })
            with AgentApp(spec, state_dir=root / 'state', adapter=adapter, workspace_roots=[work],
                          workspace_registry=registry) as app:
                # Check the same resolver used before invocation, without
                # requiring model credentials or starting a native process.
                self.assertEqual(app._resolve_workspace(spec.agent('trusted').to_dict())['primary'], str(work))
                for role in ('untrusted', 'shell'):
                    with self.subTest(role=role), self.assertRaises(UnsupportedAgentConfiguration):
                        app.agent(role)('must be rejected', request_id=role)

    def test_refusal_precedes_proxy_and_native_preparation(self):
        granted = OpenCodeAdapter(allow_shell=True, mcp_servers={'foo': {'type': 'local', 'command': ['cmd']}},
                                  host_tools_revision='rev')
        cases = [(OpenCodeAdapter(), {'shell': True}), (OpenCodeAdapter(), {'mcp': ['foo']}),
                 (granted, {'mcp': ['foo', 'foo']}), (granted, {'mcp': ['foo*']}),
                 (granted, {'shell': 1})]
        with tempfile.TemporaryDirectory() as directory, patch('dispatcher_sdk.agents.opencode.MeteredProxy') as proxy, \
                patch('subprocess.Popen') as popen:
            for adapter, tools in cases:
                with self.subTest(tools=tools), self.assertRaises(OpenCodeConfigurationError):
                    adapter.execute(self.request(directory, tools), Context())
            proxy.assert_not_called()
            popen.assert_not_called()

    def test_selected_config_and_isolated_environment_are_passed_to_guard(self):
        original = {'foo': {'type': 'local', 'command': ['host-command'],
                            'environment': {'TOKEN': 'private-value'}, 'timeout': 2000},
                    'bar': {'type': 'local', 'command': ['other']}}
        adapter = OpenCodeAdapter(allow_shell=True, mcp_servers=original, host_tools_revision='rev1')
        original['foo']['command'][0] = 'changed'
        original['foo']['environment']['TOKEN'] = 'changed'
        report = adapter.capabilities()
        self.assertEqual(report['mcp'], ['bar', 'foo'])
        self.assertNotIn('private-value', repr(report))
        captured = {}
        real_dumps = json.dumps
        def capture(value, *args, **kwargs):
            if isinstance(value, dict) and 'permission' in value:
                captured['config'] = value
            return real_dumps(value, *args, **kwargs)
        fake_proxy = MagicMock(base_url='http://127.0.0.1:9999', token='proxy-token')
        with tempfile.TemporaryDirectory() as directory, patch('shutil.which', return_value='/fake'), \
                patch('dispatcher_sdk.agents.opencode.MeteredProxy', return_value=fake_proxy), \
                patch('dispatcher_sdk.agents.opencode.json.dumps', side_effect=capture), \
                patch('subprocess.Popen') as popen:
            adapter.provider_config = {'provider': {'npm': '@ai-sdk/openai-compatible',
                'options': {'baseURL': 'http://127.0.0.1:1', 'apiKey': 'provider-secret'}}}
            with self.assertRaises(StopBeforeLaunch):
                adapter.execute(self.request(directory, {'shell': True, 'mcp': ['foo']}), Context())
            popen.assert_not_called()
            fake_proxy.close.assert_called_once()
        config = captured['config']
        self.assertEqual(config['permission'], {'*': 'deny', 'dispatcher_*': 'allow',
                                                'bash': 'allow', 'foo_*': 'allow'})
        self.assertEqual(set(config['mcp']), {'foo', 'dispatcher'})
        self.assertEqual(config['mcp']['foo']['command'], ['host-command'])
        self.assertEqual(config['mcp']['foo']['environment']['TOKEN'], 'private-value')
        self.assertTrue(config['mcp']['dispatcher']['enabled'])
        self.assertNotIn('external_directory', config['permission'])

    def test_granted_but_unrequested_is_not_enabled(self):
        adapter = OpenCodeAdapter(allow_shell=True, mcp_servers={'foo': {'type': 'local', 'command': ['x']}},
                                  host_tools_revision='r')
        adapter.validate_configuration({'tools': {}})
        permission, servers = adapter._tool_configuration({}, Context(), time.time() + 30)
        self.assertEqual(permission, {'*': 'deny', 'dispatcher_*': 'allow'})
        self.assertEqual(set(servers), {'dispatcher'})


if __name__ == '__main__':
    unittest.main()
