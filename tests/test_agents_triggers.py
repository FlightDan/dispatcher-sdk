"""Actual SDK integration with synthetic runtime; no native model acceptance."""
import socket
from contextlib import closing
import tempfile
import threading
import time
import unittest
from pathlib import Path

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.spec import AgentConfigurationError


class TriggerIntegrationTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))

    @staticmethod
    def spec(trigger=None, **target):
        agents = {'source': {'trigger': {'mode': 'call'}}}
        if trigger is not None:
            agents['target'] = {'trigger': trigger, **target}
        return ApplicationSpec(agents, defaults={'runtime': {'model': 'synthetic/model'},
            'budget': {'seconds': 60}})

    @staticmethod
    def occurrences(app):
        with app.store.transaction() as db:
            return [dict(row) for row in db.execute('SELECT * FROM agent_trigger_occurrences ORDER BY rowid')]

    @staticmethod
    def until(app, predicate):
        end = time.monotonic() + 35
        while time.monotonic() < end:
            app._pump()
            value = predicate()
            if value:
                return value
            time.sleep(.05)
        raise TimeoutError('trigger condition was not met')

    def test_active_source_transition_deduplicates_and_downtime_event_survives(self):
        started, release = threading.Event(), threading.Event()
        calls = []
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                session = 'synthetic:' + request.invocation_id
                context.bind_session(session)
                calls.append((request.agent, request.input))
                if request.agent == 'source' and request.input == 'held':
                    started.set()
                    release.wait(30)
                return RuntimeResult(request.input, session)
        spec = self.spec({'mode': 'state', 'events': ['source.succeeded']})
        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(self.spec(), state_dir=directory, adapter=Adapter())
            try:
                old = app.source('past', request_id='past')
                old.run.wait(25)
                active = app.source('held', request_id='active-before-subscription')
                self.assertTrue(started.wait(15))
                app.update_config(spec)
                self.assertEqual(self.occurrences(app), [])
                # The source started before subscription but finishes after it.
                release.set()
                active.run.wait(25)
                first = self.until(app, lambda: self.occurrences(app))[0]
                emitted = app.invocation(first['invocation_id'])
                result = emitted.run.wait(25)
                self.assertEqual(result['trigger']['source']['run_id'], active.run.run_id)
                self.assertNotEqual(emitted.run.run_id, active.run.run_id)
                self.assertEqual(emitted.run.usage['agent_calls']['spent'], 1)
                for _ in range(3):
                    app._pump()
                self.assertEqual(len(self.occurrences(app)), 1)
                # Pause automatic admission, not source execution, then close.
                app.pause_triggers()
                late = app.source('finished-while-paused', request_id='late')
                late.run.wait(25)
                self.assertEqual(len(self.occurrences(app)), 1)
            finally:
                release.set()
                app.close()
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as reopened:
                reopened.start()
                self.assertTrue(reopened.triggers_status()['paused'])
                reopened._pump()
                self.assertEqual(len(self.occurrences(reopened)), 1)
                reopened.resume_triggers()
                rows = self.until(reopened, lambda: self.occurrences(reopened)
                    if len(self.occurrences(reopened)) == 2 else None)
                resumed = reopened.invocation(rows[-1]['invocation_id'])
                value = resumed.run.wait(25)
                self.assertEqual(value['trigger']['source']['run_id'], late.run.run_id)
                self.assertEqual(len([c for c in calls if c[0] == 'target']), 2)

    def test_schedule_occurrence_root_atomicity_and_original_budget(self):
        calls = []
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                calls.append(request.invocation_id)
                return RuntimeResult('scheduled', None)
        spec = self.spec({'mode': 'schedule', 'interval_seconds': 3600})
        with tempfile.TemporaryDirectory() as directory:
            with closing(AgentApp(spec, state_dir=directory, adapter=Adapter())) as app:
                app.pause_triggers()
                # Install a genuine old epoch through its public journal API;
                # no global clock or SDK storage is changed.
                version, _ = app._capture_version(spec)
                with app.store.transaction() as db:
                    app.triggers.install_epoch(db, 'target', version,
                        spec.agent('target').to_dict()['trigger'], now=time.time() - 7200)
                app.start()
                with app._lock:
                    app.resume_triggers()
                    app.pause_triggers()
                    submit = app._submit
                    def fault(row):
                        raise RuntimeError('after durable intent, before SDK submit')
                    app._submit = fault
                    app._triggers_paused = False
                    try:
                        with self.assertRaisesRegex(RuntimeError, 'after durable intent'):
                            app._pump_triggers()
                    finally:
                        app._triggers_paused = True
                        app._submit = submit
                    rows = self.occurrences(app)
                    self.assertEqual(len(rows), 1)
                    root = app.store.get(rows[0]['invocation_id'])
                    original = (root['run_id'], root['deadline'], root['created'])
                    self.assertEqual(root['deadline'] - root['created'], 60)
                invocation = app.invocation(root['invocation_id'])
                self.assertEqual(invocation.run.wait(30), 'scheduled')
                app.resume_triggers()
                for _ in range(3):
                    app._pump()
                self.assertEqual(len(self.occurrences(app)), 1)
                same = app.store.get(root['invocation_id'])
                self.assertEqual((same['run_id'], same['deadline'], same['created']), original)
                self.assertEqual(calls, [root['invocation_id']])
                self.assertEqual(invocation.run.usage['agent_calls']['spent'], 1)
                self.assertEqual(invocation.run.usage['model_turns']['spent'], 1)
                with self.assertRaisesRegex(ValueError, 'reserved'):
                    app.target('forged', request_id=rows[0]['request_id'])

    def test_invalid_trigger_update_keeps_previous_configuration(self):
        class Adapter:
            def capabilities(self):
                return {'resume': True}
            def execute(self, request, context):
                return RuntimeResult('unused', None)
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=Adapter()) as app:
                app.start()
                before = app.spec.to_dict()
                invalid = self.spec({'mode': 'schedule', 'interval_seconds': 60},
                    instance={'mode': 'keyed', 'key': 'tenant'})
                with self.assertRaisesRegex(AgentConfigurationError, 'automatic task triggers'):
                    app.update_config(invalid)
                self.assertEqual(app.spec.to_dict(), before)
                self.assertEqual(app.triggers_status()['targets'], [])

    def test_paused_restart_recovers_frozen_command_without_future_prompt_file(self):
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                return RuntimeResult(request.input, None)
        with tempfile.TemporaryDirectory() as directory:
            prompt = Path(directory) / 'future-prompt.txt'
            prompt.write_text('Future scheduled work.', encoding='utf-8')
            spec = self.spec({'mode': 'schedule', 'interval_seconds': 3600}, prompt=str(prompt))
            state = Path(directory) / 'state'
            app = AgentApp(spec, state_dir=state, adapter=Adapter())
            try:
                # Stage the original SDK command without starting workers,
                # modeling an accepted pre-launch command left by the host.
                version, sources = app._capture_version(spec)
                app.config_version, app._prompt_sources = version, sources
                plan = app._plan('source', 'frozen input')
                row = app.store.accept('frozen-source', 'source', version,
                    spec.agent('source').to_dict(), 'frozen input', '', plan=plan)
                app._submit(row)
                original = (row['run_id'], row['deadline'], row['created'])
                app.pause_triggers()
            finally:
                app.close()
            prompt.unlink()
            with AgentApp(spec, state_dir=state, adapter=Adapter()) as reopened:
                reopened.start()
                self.assertTrue(reopened.triggers_status()['paused'])
                invocation = reopened.invocation(row['invocation_id'])
                self.assertEqual(invocation.run.wait(30), 'frozen input')
                saved = reopened.store.get(row['invocation_id'])
                self.assertEqual((saved['run_id'], saved['deadline'], saved['created']), original)
                self.assertEqual(invocation.run.usage['model_turns']['spent'], 1)
                with self.assertRaises(FileNotFoundError):
                    reopened.resume_triggers()
                self.assertTrue(reopened.triggers_status()['paused'])


if __name__ == '__main__':
    unittest.main()
