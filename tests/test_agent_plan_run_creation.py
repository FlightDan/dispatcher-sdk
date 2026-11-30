"""Commandless terminal queue intents retain their stable SDK Run outcome."""
import tempfile
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec


class PlanRunCreationTests(unittest.TestCase):
    def test_commandless_terminal_intent_still_creates_and_finishes_sdk_run(self):
        spec = ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'local/model'}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=object()) as app:
                with app._lock:
                    app._prompt_sources = {'worker': ''}
                    plan = app._plan('worker', 'input')
                    row = app.store.accept('queue-expired', 'worker', 'queue-test-config',
                        spec.to_dict()['agents']['worker'], 'input', '', plan=plan)
                    app.store.finish(row['invocation_id'], 'cancelled',
                                     {'status': 'cancelled', 'value': None})
                    self.assertIsNone(app.store.get(row['invocation_id'])['command'])
                    app._advance_run(row['run_id'])
                    self.assertEqual('cancelled', app.orchestrator.get_run(row['run_id'])['state'])
                    self.assertTrue(app.store.plan(row['run_id'])['closed'])
