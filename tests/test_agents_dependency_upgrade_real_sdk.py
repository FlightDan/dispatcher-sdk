"""Exercise an upgraded synthetic legacy plan through the real SDK runtime.

The legacy producer fact and adapter are synthetic; this is not model or
historical production-state acceptance.
"""
import socket
import unittest
from contextlib import closing

from dispatcher_sdk.application_budget import ApplicationBudget
from dispatcher_sdk.agents import AgentApp, ApplicationSpec, Invocation, RuntimeResult
from dispatcher_sdk.agents.dependency_delivery import plan_mode, upgrade_dependency_store
from dispatcher_sdk.agents.store import AgentStore
from tests._acceptance_evidence import retained_directory


class DependencyUpgradeRealSdkTests(unittest.TestCase):
    def test_upgraded_plan_runs_real_sdk_successor(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

        calls = []

        class Adapter:
            def execute(self, request, context):
                calls.append((request.agent, request.input, request.invocation_id, request.deadline))
                context.charge_turn()
                session = 'synthetic:' + request.invocation_id
                context.bind_session(session)
                return RuntimeResult(request.input['value'], session)

        spec = ApplicationSpec({
            'root': {},
            'worker': {'inputs': {'value': {'ref': 'root.output'}}},
        }, defaults={'runtime': {'model': 'synthetic/test'},
                     'budget': {'seconds': 90, 'agent_calls': 5, 'model_turns': 5}})
        source = retained_directory('agent-upgrade-source-')
        with AgentApp(spec, state_dir=source, adapter=Adapter()) as producer:
            producer._prompt_sources = {'root': 'root task', 'worker': 'worker task'}
            plan = producer._plan('root', 'input')
        state = retained_directory('agent-upgrade-real-sdk-')
        legacy = AgentStore(state / 'control.sqlite3')
        config = plan['agents']['root']['config']
        root = legacy.accept('old-request', 'root', 'old-config', config,
                             'input', 'root task', plan=plan)
        legacy.finish(root['invocation_id'], 'succeeded', {
            'status': 'succeeded', 'value': {'outcome': 'succeeded', 'output': 'PRODUCED'}})
        # Seed synthetic prior consumption through the normal budget API
        # before upgrade and capture it for an exact post-upgrade comparison.
        budget = ApplicationBudget(state / 'budget.sqlite3')
        scopes = [(owner, unit) for unit in ('agent_calls', 'model_turns')
                  for owner in ('agents', 'invocation:' + root['invocation_id'])]
        for owner, unit in scopes:
            budget.create(root['run_id'], owner, unit,
                          allowance=config['budget'][unit], deadline=root['deadline'])
            budget.reserve(root['run_id'], owner, unit, 'synthetic-legacy', amount=1)
            budget.settle(root['run_id'], owner, unit, 'synthetic-legacy', actual=1)
        def frozen_budget():
            return {(owner, unit): {key: record[key] for key in ('allowance', 'deadline', 'spent', 'reserved')}
                    for owner, unit in scopes
                    for record in (budget.inspect(root['run_id'], owner, unit),)}
        before = frozen_budget()
        upgrade_dependency_store(state, from_version=1)
        self.assertEqual(frozen_budget(), before)

        with closing(AgentApp(spec, state_dir=state, adapter=Adapter())) as app:
            invocation = Invocation(app, root['invocation_id'])
            app.start()
            invocation.run.wait(30)
            rows = app.store.run_rows(root['run_id'])
            worker = [row for row in rows if row['agent'] == 'worker']
            self.assertEqual(len(worker), 1)
            self.assertEqual(worker[0]['state'], 'succeeded')
            self.assertEqual(worker[0]['run_id'], root['run_id'])
            self.assertIsNone(worker[0]['parent_invocation_id'])
            self.assertEqual(worker[0]['input'], {'value': 'PRODUCED'})
            self.assertEqual(worker[0]['bindings'][0]['invocation_id'], root['invocation_id'])
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][:3], ('worker', {'value': 'PRODUCED'}, worker[0]['invocation_id']))
            self.assertLessEqual(calls[0][3], root['deadline'])
            for unit in ('agent_calls', 'model_turns'):
                for owner, spent in (('agents', 2), ('invocation:' + root['invocation_id'], 1)):
                    usage = app.budget.inspect(root['run_id'], owner, unit)
                    self.assertEqual(usage['spent'], spent)
                    self.assertEqual(usage['reserved'], 0)
                    self.assertEqual(usage['allowance'], config['budget'][unit])
                    self.assertEqual(usage['deadline'], root['deadline'])
            with app.store.transaction() as db:
                self.assertEqual(plan_mode(db, root['run_id'], root['invocation_id']),
                                 {'mode': 'legacy_scan', 'ended': True})
                self.assertEqual(db.execute('SELECT count(*) FROM agent_dependency_events').fetchone()[0], 0)


if __name__ == '__main__':
    unittest.main()
