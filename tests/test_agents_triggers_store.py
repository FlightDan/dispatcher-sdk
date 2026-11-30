"""Trigger schema and atomic Agent-store journal tests; no SDK table writes."""
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.agents import ApplicationSpec
from dispatcher_sdk.agents.spec import AgentConfigurationError
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore
from dispatcher_sdk.agents.triggers import TriggerError, TriggerJournal


class TriggerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = AgentStore(Path(self.tmp.name) / 'control.sqlite')
        self.journal = TriggerJournal(self.store)
        self.policy = {'mode': 'schedule', 'events': [], 'interval_seconds': 10, 'session_key': None}

    def insert_root(self, db, request, invocation, run, role='timer', version='v1'):
        db.execute('''INSERT INTO agent_requests(request_id,invocation_id,run_id,content,agent,config_version,
            config,input,prompt,created,deadline,state) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',
            (request, invocation, run, '{}', role, version, '{}', '{}', '', 101, 200, 'accepted'))

    def test_slot_coalescing_reopen_and_atomic_root_binding(self):
        with self.store.transaction() as db:
            epoch = self.journal.install_epoch(db, 'timer', 'v1', self.policy, now=101)
            self.assertEqual(epoch, 1)
            self.assertEqual(self.journal.get_epoch(db, 'timer', epoch)['created'], 101)
            self.assertIsNone(self.journal.due(db, 'timer', epoch, now=109.9))
            self.assertEqual(self.journal.due(db, 'timer', epoch, now=110), 110)
            self.assertEqual(self.journal.due(db, 'timer', epoch, now=135), 130)
        with self.assertRaisesRegex(RuntimeError, 'rollback'):
            with self.store.transaction() as db:
                self.insert_root(db, 'agent-trigger:r', 'i', 'run')
                self.journal.bind(db, 'timer', epoch, '130', {'slot': 130}, 'agent-trigger:r', 'i', 'run', slot=130, now=135)
                raise RuntimeError('rollback')
        with self.store.transaction() as db:
            self.assertIsNone(db.execute('SELECT * FROM agent_requests WHERE invocation_id=?', ('i',)).fetchone())
            self.assertIsNone(self.journal.lookup(db, 'timer', epoch, '130', {'slot': 130}))
            self.assertEqual(self.journal.due(db, 'timer', epoch, now=135), 130)
            self.insert_root(db, 'agent-trigger:r', 'i', 'run')
            first = self.journal.bind(db, 'timer', epoch, '130', {'slot': 130}, 'agent-trigger:r', 'i', 'run', slot=130, now=135)
            self.assertEqual(self.journal.lookup(db, 'timer', epoch, '130', {'slot': 130}), first)
            with self.assertRaises(AgentConflictError):
                self.journal.lookup(db, 'timer', epoch, '130', {'slot': 131})
        reopened = TriggerJournal(AgentStore(Path(self.tmp.name) / 'control.sqlite'))
        with self.store.transaction() as db:
            self.assertEqual(reopened.install_epoch(db, 'timer', 'v1', self.policy, now=999), epoch)
            self.assertEqual(reopened.get_epoch(db, 'timer', epoch)['created'], 101)
            self.assertEqual(reopened.due(db, 'timer', epoch, now=145), 140)

    def test_epoch_switch_and_exact_binding(self):
        with self.store.transaction() as db:
            old = self.journal.install_epoch(db, 'timer', 'v1', self.policy, now=101)
            new = self.journal.install_epoch(db, 'timer', 'v2', self.policy, now=125)
            self.assertEqual((old, new), (1, 2))
            self.assertIsNone(self.journal.due(db, 'timer', old, now=150))
            self.assertIsNone(self.journal.due(db, 'timer', new, now=129))
            self.insert_root(db, 'agent-trigger:old', 'old', 'old-run')
            with self.assertRaises(TriggerError):
                self.journal.bind(db, 'timer', old, '130', {}, 'agent-trigger:old', 'old', 'old-run', slot=130, now=130)
            with self.assertRaises(AgentConflictError):
                self.journal.bind(db, 'timer', new, '130', {}, 'agent-trigger:old', 'old', 'old-run', slot=130, now=130)
            self.insert_root(db, 'agent-trigger:new', 'new', 'new-run', version='v2')
            with self.assertRaises(TriggerError):
                self.journal.bind(db, 'timer', new, '140', {}, 'agent-trigger:new', 'new', 'new-run', slot=140, now=130)
            self.journal.bind(db, 'timer', new, '130', {}, 'agent-trigger:new', 'new', 'new-run', slot=130, now=130)
            with self.assertRaises(AgentConflictError):
                self.journal.bind(db, 'timer', new, '130', {}, 'other', 'new', 'new-run', slot=130, now=130)
            self.journal.deactivate_missing(db, set())
            third = self.journal.install_epoch(db, 'timer', 'v2', self.policy, now=200)
            self.assertEqual(third, 3)
            self.assertEqual(self.journal.get_epoch(db, 'timer', third)['created'], 200)
            self.assertIsNone(self.journal.due(db, 'timer', third, now=209))
            self.assertEqual(self.journal.lookup(db, 'timer', new, '130', {})['invocation_id'], 'new')

    def test_state_replay_is_bound_to_exact_payload(self):
        state = {'mode': 'state', 'events': ['source.succeeded'], 'interval_seconds': None, 'session_key': None}
        with self.store.transaction() as db:
            epoch = self.journal.install_epoch(db, 'timer', 'v1', state, now=100)
            self.insert_root(db, 'agent-trigger:s', 's', 'run-s')
            provenance = {'source_run': 'source-run', 'state': 'succeeded', 'revision': 4}
            self.journal.bind(db, 'timer', epoch, 'source:4', provenance, 'agent-trigger:s', 's', 'run-s')
            self.assertEqual(self.journal.lookup(db, 'timer', epoch, 'source:4', provenance)['invocation_id'], 's')
            with self.assertRaises(AgentConflictError):
                self.journal.lookup(db, 'timer', epoch, 'source:4', {**provenance, 'state': 'failed'})

    def test_pause_persists_without_changing_epochs_or_cursor(self):
        with self.store.transaction() as db:
            epoch = self.journal.install_epoch(db, 'timer', 'v1', self.policy, now=101)
            self.assertFalse(self.journal.get_paused(db))
            self.journal.set_paused(db, True)
        with self.assertRaisesRegex(RuntimeError, 'rollback'):
            with self.store.transaction() as db:
                self.journal.set_paused(db, False)
                raise RuntimeError('rollback')
        reopened = TriggerJournal(AgentStore(Path(self.tmp.name) / 'control.sqlite'))
        with self.store.transaction() as db:
            self.assertTrue(reopened.get_paused(db))
            self.assertEqual(reopened.install_epoch(db, 'timer', 'v1', self.policy, now=500), epoch)
            self.assertEqual(reopened.due(db, 'timer', epoch, now=145), 140)
            with self.assertRaises(TriggerError):
                reopened.set_paused(db, 1)
            reopened.set_paused(db, False)
            self.assertFalse(reopened.get_paused(db))

    def test_state_baseline_is_atomic_durable_and_epoch_scoped(self):
        state = {'mode': 'state', 'events': ['source.succeeded'], 'interval_seconds': None, 'session_key': None}
        with self.assertRaisesRegex(RuntimeError, 'rollback'):
            with self.store.transaction() as db:
                epoch = self.journal.install_epoch(db, 'timer', 'v1', state, now=100)
                self.journal.baseline(db, 'timer', epoch, ['old-finish'])
                raise RuntimeError('rollback')
        with self.store.transaction() as db:
            with self.assertRaises(KeyError):
                self.journal.get_epoch(db, 'timer', epoch)
            self.assertFalse(self.journal.excluded(db, 'timer', epoch, 'old-finish'))
            epoch = self.journal.install_epoch(db, 'timer', 'v1', state, now=101)
            self.journal.baseline(db, 'timer', epoch, ['old-finish', 'old-finish'])
            self.assertFalse(self.journal.excluded(db, 'timer', epoch, 'running-at-install'))
        reopened = TriggerJournal(AgentStore(Path(self.tmp.name) / 'control.sqlite'))
        with self.store.transaction() as db:
            self.assertTrue(reopened.excluded(db, 'timer', epoch, 'old-finish'))
            next_epoch = reopened.install_epoch(db, 'timer', 'v2', state, now=102)
            self.assertFalse(reopened.excluded(db, 'timer', next_epoch, 'old-finish'))
            with self.assertRaises(TriggerError):
                reopened.baseline(db, 'timer', epoch, ['stale'])
            reopened.baseline(db, 'timer', next_epoch, [])
        reopened = TriggerJournal(AgentStore(Path(self.tmp.name) / 'control.sqlite'))
        with self.store.transaction() as db:
            reopened.baseline(db, 'timer', next_epoch, ['completed-during-downtime'])
            self.assertFalse(reopened.excluded(db, 'timer', next_epoch, 'completed-during-downtime'))

    def test_schema_modes_sources_and_state_cycles(self):
        invalid = [
            {'trigger': {'mode': 'schedule'}},
            {'trigger': {'mode': 'state'}},
            {'trigger': {'mode': 'call', 'interval_seconds': 5}},
            {'trigger': {'mode': 'state', 'events': ['missing.succeeded']}},
            {'trigger': {'mode': 'state', 'events': ['a.succeeded']}},
            {'trigger': {'mode': 'state', 'events': ['b.running']}},
            {'trigger': {'mode': 'schedule', 'interval_seconds': 1, 'session_key': 'x'}},
            {'lifetime': 'service', 'trigger': {'mode': 'schedule', 'interval_seconds': 1}},
        ]
        for config in invalid:
            with self.subTest(config=config), self.assertRaises(AgentConfigurationError):
                ApplicationSpec({'a': config, 'b': {}})
        with self.assertRaises(AgentConfigurationError):
            ApplicationSpec({'a': {'trigger': {'mode': 'state', 'events': ['b.failed']}},
                             'b': {'trigger': {'mode': 'state', 'events': ['a.succeeded']}}})
        ApplicationSpec({'a': {'trigger': {'mode': 'state', 'events': ['b.failed']}}, 'b': {}})
        ApplicationSpec({'a': {'lifetime': 'service', 'trigger': {'mode': 'schedule',
                         'interval_seconds': 10, 'session_key': 'service'}}})
