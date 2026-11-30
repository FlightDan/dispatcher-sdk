import sqlite3
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.agents.permissions import (PermissionJournal, PermissionRevokedError,
    assert_permissions, initialize_permissions, invocation_revocation, permissions_status)
from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class PermissionStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'control.sqlite3'
        self.store = AgentStore(self.path)
        self.journal = PermissionJournal(self.store)
        self.config = {'budget': {'seconds': 300}}

    def root(self, key, agent='planner'):
        return self.store.accept(key, agent, 'v', self.config, {}, 'prompt', plan={})

    def node(self, root, key, agent, parent):
        return self.store.node(root, key=key, agent=agent, config=self.config, input={}, prompt='work',
            bindings=[], parent_invocation_id=parent['invocation_id'], depth=1)

    def test_default_legacy_and_ordered_decisions_survive_reopen(self):
        with self.store.transaction() as db:
            self.assertEqual(permissions_status(db, 'writer'), {'agent': 'writer', 'denied': False, 'generation': 0})
            self.assertIsNone(invocation_revocation(db, 'missing'))
            assert_permissions(db, 'writer')
        first = self.journal.decide('writer', action='revoke', request_id='one', reason='host decision')
        restored = self.journal.decide('writer', action='restore', request_id='two')
        third = self.journal.decide('writer', action='revoke', request_id='three')
        self.assertEqual([first['generation'], restored['generation'], third['generation']], [1, 2, 3])
        reopened = PermissionJournal(AgentStore(self.path))
        self.assertEqual(reopened.decide('writer', action='restore', request_id='two'), restored)
        self.assertEqual(reopened.decide('writer', action='revoke', request_id='one', reason='host decision'), first)
        with self.store.transaction() as db:
            self.assertEqual(permissions_status(db, 'writer')['generation'], 3)
            with self.assertRaises(PermissionRevokedError) as error:
                assert_permissions(db, 'writer')
            self.assertEqual(error.exception.code, 'agent_permissions_revoked')
        with self.assertRaises(AgentConflictError):
            reopened.decide('other', action='restore', request_id='two')
        with self.store.transaction() as db:
            self.assertTrue(permissions_status(db, 'writer')['denied'])

    def test_completed_parent_live_descendants_and_unknown_only_open_run(self):
        root = self.root('root')
        parent = self.node(root, 'parent', 'writer', root)
        child = self.node(root, 'child', 'worker', parent)
        unknown = self.node(root, 'unknown', 'worker', child)
        sibling = self.node(root, 'sibling', 'worker', root)
        self.store.finish(parent['invocation_id'], 'succeeded', {'output': 'kept'})
        self.store.finish(unknown['invocation_id'], 'recovery_required', {'status': 'recovery_required'})
        closed = self.root('closed', 'writer')
        self.store.close_plan(closed['run_id'])
        receipt = self.journal.decide('writer', action='revoke', request_id='rev', reason='blocked')
        self.assertEqual(set(receipt['invocation_ids']), {child['invocation_id'], unknown['invocation_id']})
        self.assertEqual(self.store.get(parent['invocation_id'])['result'], {'output': 'kept'})
        self.assertFalse(self.store.get(parent['invocation_id'])['cancel_requested'])
        self.assertFalse(self.store.get(sibling['invocation_id'])['cancel_requested'])
        self.assertFalse(self.store.get(closed['invocation_id'])['cancel_requested'])
        self.assertEqual(self.store.get(unknown['invocation_id'])['state'], 'recovery_required')
        for item in (child, unknown):
            self.assertTrue(self.store.get(item['invocation_id'])['cancel_requested'])
            with self.store.transaction() as db:
                self.assertEqual(invocation_revocation(db, item['invocation_id']),
                    {'request_id': 'rev', 'agent': 'writer', 'generation': 1, 'reason': 'blocked'})
        self.journal.decide('writer', action='restore', request_id='restore')
        self.assertTrue(self.store.get(child['invocation_id'])['cancel_requested'])
        with self.store.transaction() as db:
            self.assertEqual(invocation_revocation(db, child['invocation_id'])['request_id'], 'rev')
            assert_permissions(db, 'writer')

    def test_root_revocation_does_not_affect_another_run(self):
        root = self.root('owned', 'writer')
        child = self.node(root, 'child', 'worker', root)
        other = self.root('other', 'worker')
        receipt = self.journal.decide('writer', action='revoke', request_id='root-revoke')
        self.assertEqual(set(receipt['invocation_ids']), {root['invocation_id'], child['invocation_id']})
        self.assertTrue(self.store.get(root['invocation_id'])['cancel_requested'])
        self.assertTrue(self.store.get(child['invocation_id'])['cancel_requested'])
        self.assertFalse(self.store.get(other['invocation_id'])['cancel_requested'])

    def test_revocation_includes_legacy_planless_roots_without_changing_terminal_results(self):
        def legacy(request, role='writer'):
            return self.store.accept(request, role, 'v', self.config, {}, 'prompt')
        accepted = legacy('legacy-accepted')
        submitted = legacy('legacy-submitted')
        self.store.stage(submitted['invocation_id'], {'execution_id': 'legacy'}, 0)
        self.store.mark_submitted(submitted['invocation_id'])
        unknown = legacy('legacy-unknown')
        unknown_result = {'status': 'recovery_required'}
        self.store.finish(unknown['invocation_id'], 'recovery_required', unknown_result)
        completed = legacy('legacy-completed')
        self.store.finish(completed['invocation_id'], 'succeeded', {'output': 'retained'})
        other = legacy('legacy-other', 'other')
        closed = self.root('closed-planned', 'writer')
        self.store.close_plan(closed['run_id'])

        receipt = self.journal.decide('writer', action='revoke', request_id='revoke-legacy', reason='host')
        self.assertEqual(set(receipt['invocation_ids']),
                         {accepted['invocation_id'], submitted['invocation_id'], unknown['invocation_id']})
        for item in (accepted, submitted, unknown):
            row = self.store.get(item['invocation_id'])
            self.assertTrue(row['cancel_requested'])
            with self.store.transaction() as db:
                self.assertEqual(invocation_revocation(db, item['invocation_id'])['request_id'], 'revoke-legacy')
        self.assertEqual(self.store.get(unknown['invocation_id'])['result'], unknown_result)
        self.assertEqual(self.store.get(unknown['invocation_id'])['state'], 'recovery_required')
        self.assertEqual(self.store.get(completed['invocation_id'])['result'], {'output': 'retained'})
        for item in (completed, other, closed):
            self.assertFalse(self.store.get(item['invocation_id'])['cancel_requested'])
        reopened = PermissionJournal(AgentStore(self.path))
        self.assertEqual(reopened.decide('writer', action='revoke', request_id='revoke-legacy', reason='host'), receipt)
        with reopened.store.transaction() as db:
            self.assertTrue(permissions_status(db, 'writer')['denied'])

    def test_failure_rolls_back_role_decision_and_all_targets(self):
        root = self.root('root', 'writer')
        child = self.node(root, 'child', 'worker', root)
        with self.store.transaction() as db:
            initialize_permissions(db)
            db.execute("""CREATE TRIGGER permission_test_abort BEFORE INSERT ON agent_permission_invocations
                BEGIN SELECT RAISE(ABORT,'injected failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.journal.decide('writer', action='revoke', request_id='rollback')
        with self.store.transaction() as db:
            self.assertFalse(permissions_status(db, 'writer')['denied'])
            self.assertEqual(permissions_status(db, 'writer')['generation'], 0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM agent_permission_decisions').fetchone()[0], 0)
            db.execute('DROP TRIGGER permission_test_abort')
        self.assertFalse(self.store.get(root['invocation_id'])['cancel_requested'])
        self.assertFalse(self.store.get(child['invocation_id'])['cancel_requested'])
        self.assertEqual(self.journal.decide('writer', action='revoke', request_id='rollback')['generation'], 1)


if __name__ == '__main__':
    unittest.main()
