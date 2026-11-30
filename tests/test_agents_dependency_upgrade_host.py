"""Host continuation after explicit upgrade; SDK submission is mocked here."""
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.dependency_delivery import plan_mode, upgrade_dependency_store
from dispatcher_sdk.agents.store import AgentStore


class DependencyUpgradeHostTests(unittest.TestCase):
    def test_legacy_scan_close_new_event_plan_and_reopen(self):
        spec = ApplicationSpec({
            'root': {'runtime': {'model': 'test/model'}},
            'worker': {'runtime': {'model': 'test/model'}, 'dependencies': ['root'],
                       'inputs': {'task': 'perform work'}},
        })
        # Generate the frozen plan through AgentApp in an independent fresh
        # host; no SDK execution or model call is performed.
        with tempfile.TemporaryDirectory() as source:
            producer = AgentApp(spec, state_dir=source, adapter=object())
            try:
                producer._prompt_sources = {'root': 'root task', 'worker': 'worker task'}
                plan = producer._plan('root', 'input')
            finally:
                producer.close()
        config = spec.to_dict()['agents']['root']
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'control.sqlite3'
            legacy = AgentStore(path)
            old = legacy.accept('old-request', 'root', 'old-config', config,
                                'input', 'root task', plan=plan)
            legacy.finish(old['invocation_id'], 'succeeded',
                          {'status': 'succeeded', 'value': {'outcome': 'succeeded'}})
            upgrade_dependency_store(directory, from_version=1)
            # Constructor and store transactions are real; SDK submissions and
            # finish receipts are isolated because this test targets routing.
            app = AgentApp(spec, state_dir=directory, adapter=object())
            try:
                app._prompt_sources = {'root': 'root task', 'worker': 'worker task'}
                with app.store.transaction() as db:
                    self.assertEqual(plan_mode(db, old['run_id'], old['invocation_id']),
                                     {'mode': 'legacy_scan', 'ended': False})
                with patch.object(app.orchestrator, 'create_run'), \
                     patch.object(app.orchestrator, 'get_command_receipt', return_value=None), \
                     patch.object(app, '_submit') as submit, \
                     patch.object(app, '_finish_sdk', return_value=True):
                    app._advance_run(old['run_id'])
                    self.assertEqual(submit.call_count, 1)
                    submitted = submit.call_args.args[0]
                    self.assertEqual(submitted['agent'], 'worker')
                    self.assertEqual(submitted['bindings'][0]['invocation_id'], old['invocation_id'])
                    app.store.finish(submitted['invocation_id'], 'succeeded',
                                     {'status': 'succeeded', 'value': {'outcome': 'succeeded'}})
                    app._advance_run(old['run_id'])
                with app.store.transaction() as db:
                    self.assertEqual(plan_mode(db, old['run_id'], old['invocation_id']),
                                     {'mode': 'legacy_scan', 'ended': True})
                    self.assertEqual(db.execute('SELECT count(*) FROM agent_dependency_events').fetchone()[0], 0)
                new_plan = app._plan('root', 'next input')
                new = app.store.accept('new-request', 'root', 'new-config', config,
                                       'next input', 'root task', plan=new_plan)
                with app.store.transaction() as db:
                    self.assertEqual(plan_mode(db, new['run_id'], new['invocation_id']),
                                     {'mode': 'event', 'ended': False})
                epoch = app._dependency_epoch
            finally:
                app.close()
            reopened = AgentApp(spec, state_dir=directory, adapter=object())
            try:
                self.assertNotEqual(reopened._dependency_epoch, epoch)
                with reopened.store.transaction() as db:
                    self.assertEqual(plan_mode(db, old['run_id'], old['invocation_id']),
                                     {'mode': 'legacy_scan', 'ended': True})
                    self.assertEqual(plan_mode(db, new['run_id'], new['invocation_id']),
                                     {'mode': 'event', 'ended': False})
            finally:
                reopened.close()


if __name__ == '__main__':
    unittest.main()
