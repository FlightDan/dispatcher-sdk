"""Real SDK admission/reopen checks; no native or model execution is started."""
import json
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.application import UnsupportedAgentConfiguration
from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeConfigurationError
from dispatcher_sdk.execution_kernel import ExecutionNotFoundError


def adapter(revision='grants-1', command='private-command'):
    return OpenCodeAdapter(allow_shell=True, host_tools_revision=revision,
        mcp_servers={'foo': {'type': 'local', 'command': [command],
                             'environment': {'PRIVATE': 'private-environment'}}})


class HostGrantsTests(unittest.TestCase):
    def spec(self):
        return ApplicationSpec({'worker': {'tools': {'shell': True, 'mcp': ['foo']}}},
            defaults={'runtime': {'model': 'test/model'}})

    def test_missing_host_grant_refuses_before_any_durable_admission(self):
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=OpenCodeAdapter()) as app:
                with patch.object(app.store, 'accept', wraps=app.store.accept) as accept, \
                        patch.object(app.orchestrator, 'create_run') as create_run, \
                        patch.object(app, 'start') as start:
                    with self.assertRaises(OpenCodeConfigurationError):
                        app.worker('work', request_id='denied')
                    accept.assert_not_called()
                    create_run.assert_not_called()
                    start.assert_not_called()
                self.assertIsNone(app.store.by_request('denied'))

    @patch.object(AgentApp, 'start', lambda self: self)
    def test_queued_plan_reopens_only_at_original_revision_without_secret_persistence(self):
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=adapter()) as app:
                with patch.object(app, 'start', return_value=app):
                    invocation = app.worker('work', request_id='queued')
                frozen = app.store.get(invocation.invocation_id)
                plan = app.store.plan(frozen['run_id'])
                self.assertEqual(plan['document']['host_tools_revision'], 'grants-1')
                with app.store.transaction() as db:
                    config = json.loads(db.execute('SELECT document FROM agent_configs WHERE version=?',
                        (frozen['config_version'],)).fetchone()[0])
                self.assertEqual(config['host_tools_revision'], 'grants-1')
                for document in (config, plan):
                    self.assertNotIn('private-command', repr(document))
                    self.assertNotIn('private-environment', repr(document))
                execution_id = frozen['command']['execution_id']
                self.assertIsNotNone(app.orchestrator.get_run(frozen['run_id']))
                with self.assertRaises(ExecutionNotFoundError):
                    app.runtime.kernel.get(execution_id)
            with patch('dispatcher_sdk.agents.application.Orchestrator.open_sqlite') as open_sdk:
                with self.assertRaisesRegex(UnsupportedAgentConfiguration, 'original host tool grants revision'):
                    AgentApp(self.spec(), state_dir=directory, adapter=adapter('grants-2'))
                open_sdk.assert_not_called()
            # This succeeds only because revisions are a trusted host contract:
            # the SDK intentionally does not identify secret-bearing commands.
            with AgentApp(self.spec(), state_dir=directory,
                          adapter=adapter(command='replacement-command')) as reopened:
                with patch.object(reopened, 'start', return_value=reopened):
                    same = reopened.worker('work', request_id='queued')
                current = reopened.store.get(same.invocation_id)
                for field in ('invocation_id', 'run_id', 'deadline', 'config_version', 'command'):
                    self.assertEqual(current[field], frozen[field])
                self.assertIsNotNone(reopened.orchestrator.get_run(frozen['run_id']))
                with self.assertRaises(ExecutionNotFoundError):
                    reopened.runtime.kernel.get(execution_id)
                self.assertEqual(reopened.budget.inspect(frozen['run_id'], 'agents', 'agent_calls')['spent'], 1)

    @patch.object(AgentApp, 'start', lambda self: self)
    def test_live_revision_drift_refuses_new_replay_and_runtime_before_effect(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = adapter()
            with AgentApp(self.spec(), state_dir=directory, adapter=runtime) as app:
                with patch.object(app, 'start', return_value=app):
                    invocation = app.worker('work', request_id='queued')
                runtime._host_tools_revision = 'grants-2'
                with patch.object(app, '_submit') as submit, patch.object(app, 'start') as start:
                    for request_id in ('queued', 'new'):
                        with self.assertRaisesRegex(UnsupportedAgentConfiguration, 'close and reopen'):
                            app.worker('work', request_id=request_id)
                    submit.assert_not_called()
                    start.assert_not_called()
                self.assertIsNone(app.store.by_request('new'))
                with patch.object(app.admission, 'acquire') as acquire, \
                        patch.object(app.resource_ownership, 'reserve') as reserve:
                    with self.assertRaisesRegex(UnsupportedAgentConfiguration, 'frozen invocation'):
                        app._execute(invocation.invocation_id, object())
                    acquire.assert_not_called()
                    reserve.assert_not_called()


if __name__ == '__main__':
    unittest.main()
