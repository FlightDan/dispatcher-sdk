"""Windows default workspace construction, without a Windows file backend."""
import os
from pathlib import Path
import tempfile
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.files import FileTools


class SyntheticAdapter:
    def capabilities(self):
        return {'resume': True}

    def execute(self, request, context):
        context.charge_turn()
        return RuntimeResult('synthetic-ok', None)


@unittest.skipUnless(os.name == 'nt', 'requires real native Windows paths')
class WindowsWorkspaceTests(unittest.TestCase):
    def test_workspace_registry_imports_but_rejects_unsupported_backend(self):
        from dispatcher_sdk.agents.workspace_ownership import WorkspaceOwnership
        with self.assertRaisesRegex(NotImplementedError, 'Linux openat2'):
            WorkspaceOwnership(workspace_roots=[], registry='unused', state_dir='unused')

    def test_empty_policy_constructs_but_file_operations_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory).resolve()
            tools = FileTools(workspace, {})
            self.assertFalse(tools.capabilities()['file_tools'])
            for operation in (lambda: tools.read('example'), lambda: tools.list('.'),
                              lambda: tools.write('example', 'value')):
                with self.subTest(operation=operation), self.assertRaises(NotImplementedError):
                    operation()
            for path in (str(workspace / '..' / 'outside'), str(workspace / '*.txt'),
                         str(workspace) + '\\bad\x00name', 'relative\\path',
                         r'C:drive-relative', r'\\server\share\directory',
                         r'\\?\C:\directory', r'\\.\C:\directory',
                         str(workspace) + ':stream', str(workspace) + '\\file:stream'):
                with self.subTest(path=path), self.assertRaises(ValueError):
                    FileTools(path, {})

    def test_basic_agent_with_default_workspace(self):
        with tempfile.TemporaryDirectory() as directory:
            spec = ApplicationSpec({'worker': {'trigger': {'mode': 'call'}}},
                defaults={'runtime': {'model': 'synthetic/model'},
                          'budget': {'seconds': 60, 'agent_calls': 2, 'model_turns': 2}})
            with AgentApp(spec, state_dir=Path(directory) / 'state', adapter=SyntheticAdapter()) as app:
                self.assertEqual(app.worker('hello', request_id='windows-basic').run.wait(40), 'synthetic-ok')


if __name__ == '__main__':
    unittest.main()
