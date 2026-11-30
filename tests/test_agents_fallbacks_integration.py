"""Real Agent SDK lifecycle with synthetic OpenCode launch/provider boundaries.

These tests do not start OpenCode or send provider/model requests.
"""
import socket
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError, UnsupportedAgentConfiguration
from dispatcher_sdk.agents.opencode import OpenCodeAdapter, OpenCodeUnknownResultError


def spec():
    return ApplicationSpec({'worker': {'trigger': {'mode': 'call'}}}, defaults={
        'runtime': {'model': 'first/a', 'fallbacks': ['second/b'], 'reasoning': None},
        'budget': {'seconds': 90, 'agent_calls': 8, 'model_turns': 8}})


def adapter(revision='catalog-v1'):
    return OpenCodeAdapter(host_tools_revision=revision, unavailable_models=['first/a'], provider_config={
        'first': {'npm': '@ai-sdk/openai-compatible', 'options': {'baseURL': 'https://first.invalid/v1',
                  'apiKey': 'first-test-key'}, 'models': {'a': {}}},
        'second': {'npm': '@ai-sdk/openai-compatible', 'options': {'baseURL': 'https://second.invalid/v1',
                   'apiKey': 'second-test-key'}, 'models': {'b': {}}}})


class FallbackSDKTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

    def test_cross_provider_sdk_call_uses_only_selected_credentials(self):
        runtime = adapter()
        selected = []
        proxy = MagicMock(cleanup_complete=True)
        def launch(request, context, binary, provider, model, proxy_arg, npm):
            selected.append((request.config['runtime']['model'], provider, model, request.session_id))
            context.charge_turn()
            return RuntimeResult('synthetic-result', 'synthetic-session')
        with tempfile.TemporaryDirectory() as directory, \
             patch('shutil.which', return_value='/synthetic'), \
             patch('dispatcher_sdk.agents.opencode.MeteredProxy', return_value=proxy) as proxy_factory, \
             patch.object(runtime, '_execute_metered', side_effect=launch):
            with AgentApp(spec(), state_dir=directory, adapter=runtime) as app:
                inv = app.worker('work', request_id='selection')
                self.assertEqual(inv.wait(40), 'synthetic-result')
                self.assertEqual(selected, [('second/b', 'second', 'b', None)])
                self.assertEqual(proxy_factory.call_count, 1)
                self.assertEqual(proxy_factory.call_args.args[:2], ('https://second.invalid/v1', 'second-test-key'))
                self.assertEqual(inv.snapshot['session_id'], 'synthetic-session')
                self.assertEqual(inv.run.usage['model_turns']['spent'], 1)

    @patch.object(AgentApp, 'start', lambda self: self)
    def test_unfinished_replay_retains_frozen_selection_and_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=adapter()) as app:
                inv = app.worker('work', request_id='queued')
                frozen = app.store.get(inv.invocation_id)
                plan = app.store.plan(frozen['run_id'])['document']
                self.assertEqual(plan['host_tools_revision'], 'catalog-v1')
                self.assertEqual(frozen['config']['runtime']['model'], 'first/a')
                self.assertEqual(frozen['config']['runtime']['fallbacks'], ['second/b'])
                self.assertEqual(frozen['config']['recovery']['technical_retries'], 0)
                usage = app.budget.inspect(frozen['run_id'], 'agents', 'agent_calls')
            with self.assertRaises(UnsupportedAgentConfiguration):
                AgentApp(spec(), state_dir=directory, adapter=adapter('catalog-v2'))
            with AgentApp(spec(), state_dir=directory, adapter=adapter()) as app:
                same = app.worker('work', request_id='queued')
                current = app.store.get(same.invocation_id)
                for key in ('invocation_id', 'run_id', 'deadline', 'config_version', 'command', 'session_id'):
                    self.assertEqual(current[key], frozen[key])
                self.assertEqual(current['config']['runtime'], frozen['config']['runtime'])
                self.assertEqual(app.budget.inspect(frozen['run_id'], 'agents', 'agent_calls'), usage)

    def test_unknown_has_one_attempt_and_preserves_original_effect(self):
        runtime = adapter()
        attempts = []
        proxy = MagicMock(cleanup_complete=True)
        def unknown(request, context, binary, provider, model, proxy_arg, npm):
            attempts.append((request.invocation_id, request.config['runtime']['model'], request.deadline))
            context.bind_session('unknown-session')
            context.charge_turn()
            raise OpenCodeUnknownResultError('synthetic post-send uncertainty')
        with tempfile.TemporaryDirectory() as directory, \
             patch('shutil.which', return_value='/synthetic'), \
             patch('dispatcher_sdk.agents.opencode.MeteredProxy', return_value=proxy) as proxy_factory, \
             patch.object(runtime, '_execute_metered', side_effect=unknown):
            with AgentApp(spec(), state_dir=directory, adapter=runtime) as app:
                inv = app.worker('work', request_id='unknown')
                with self.assertRaises(AgentExecutionError):
                    inv.wait(40)
                row = app.store.get(inv.invocation_id)
                self.assertEqual(row['state'], 'recovery_required')
                self.assertEqual(row['config']['recovery']['technical_retries'], 0)
                self.assertEqual(attempts, [(inv.invocation_id, 'second/b', row['deadline'])])
                self.assertEqual(proxy_factory.call_count, 1)
                execution = app.runtime.kernel.get(row['command']['execution_id'])
                effect = app.runtime.kernel.get_effect('runtime:' + inv.invocation_id)
                self.assertEqual(execution.state, 'recovery_required')
                self.assertEqual(effect.state, 'indeterminate')
                self.assertEqual(effect.execution_id, execution.execution_id)
                same = app.worker('work', request_id='unknown')
                self.assertEqual(same.invocation_id, inv.invocation_id)
                self.assertEqual(app.store.get(inv.invocation_id)['deadline'], row['deadline'])
                self.assertEqual(len(attempts), 1)
                self.assertEqual(inv.run.usage['model_turns']['spent'], 1)
            with AgentApp(spec(), state_dir=directory, adapter=runtime) as reopened:
                same = reopened.worker('work', request_id='unknown')
                current = reopened.store.get(same.invocation_id)
                for key in ('invocation_id', 'run_id', 'deadline', 'session_id', 'command'):
                    self.assertEqual(current[key], row[key])
                self.assertEqual(current['session_id'], 'unknown-session')
                self.assertEqual(current['state'], 'recovery_required')
                self.assertEqual(same.run.usage['model_turns']['spent'], 1)
                self.assertEqual(len(attempts), 1)
                self.assertEqual(proxy_factory.call_count, 1)


if __name__ == '__main__':
    unittest.main()
