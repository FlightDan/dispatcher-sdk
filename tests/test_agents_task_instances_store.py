import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.agents import ApplicationSpec
from dispatcher_sdk.agents.store import AgentStore, AgentConflictError
from dispatcher_sdk.agents.task_instances import TaskRegistry, TaskInstanceError


class TaskRegistryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = AgentStore(Path(self.tmp.name) / 'agent.sqlite')
        self.registry = TaskRegistry(self.store)
        self.config = ApplicationSpec({'worker': {'instance': {'mode': 'fixed'},
            'session': {'mode': 'keyed', 'key': 'thread'}, 'budget': {'seconds': 100}}}).agent('worker').to_dict()

    def freeze(self, version):
        plan = {'agents': {'worker': {'config': self.config, 'prompt': 'task'}}}
        with self.store.transaction() as db:
            return self.registry.freeze_plan(db, plan, version)['task_epochs']['worker']

    def root(self, name, epoch, *, version='v1', value=None, config=None):
        row = self.store.accept(name, 'worker', version, config or self.config,
            value or {'thread': 'one'}, 'task', plan={})
        with self.store.transaction() as db:
            meta = self.registry.attach(db, row, frozen_epoch=epoch)
        return row, meta

    def test_roots_nodes_fifo_session_and_quarantine(self):
        epoch = self.freeze('v1')
        first, fm = self.root('first', epoch)
        second, sm = self.root('second', epoch, value={'thread': 'two'})
        child = self.store.node(first, key='child', agent='worker', config=self.config,
            input={'thread': 'one'}, prompt='task', bindings=[], parent_invocation_id=first['invocation_id'])
        with self.store.transaction() as db:
            cm = self.registry.attach(db, child, frozen_epoch=epoch)
        self.assertEqual(fm['instance_id'], sm['instance_id'])
        self.assertEqual(fm['session_scope_id'], cm['session_scope_id'])
        self.assertNotEqual(fm['session_scope_id'], sm['session_scope_id'])
        self.assertFalse(self.registry.claim(second))
        self.assertTrue(self.registry.claim(first))
        self.registry.bind_native(first['invocation_id'], 'native-one')
        self.registry.settle(first['invocation_id'], False)
        self.assertFalse(self.registry.claim(second))
        self.registry.settle(first['invocation_id'], True)
        self.assertTrue(self.registry.claim(second))
        self.registry.settle(second['invocation_id'], True)
        self.assertTrue(self.registry.claim(child))
        with self.store.transaction() as db:
            self.assertEqual(self.registry.metadata(db, child['invocation_id'])['native_session_id'], 'native-one')
        self.assertEqual(len(self.registry.pending()), 1)

    def test_epochs_replay_and_key_validation(self):
        a = self.freeze('v1')
        row, meta = self.root('first', a)
        self.assertEqual(self.freeze('v1'), a)
        b = self.freeze('v2')
        aa = self.freeze('v1')
        self.assertEqual((a, b, aa), (1, 2, 3))
        newer, other = self.root('new', aa)
        self.assertNotEqual(meta['instance_id'], other['instance_id'])
        self.assertEqual(self.registry.validate_replay(row, frozen_epoch=a)['instance_id'], meta['instance_id'])
        with self.assertRaises(AgentConflictError):
            self.registry.validate_replay(row, 'different', frozen_epoch=a)
        with self.assertRaises(AgentConflictError):
            self.registry.validate_replay(row, frozen_epoch=aa)
        bad = self.store.accept('bad', 'worker', 'v1', self.config, {}, 'task', plan={})
        with self.store.transaction() as db:
            with self.assertRaises(TaskInstanceError): self.registry.attach(db, bad, frozen_epoch=a)

    def test_replace_and_ambiguous_child_do_not_bypass_authority(self):
        epoch = self.freeze('v1')
        root, _ = self.root('root', epoch)
        self.assertTrue(self.registry.claim(root))
        child = self.store.node(root, key='pending', agent='worker', config=self.config,
            input={'thread': 'one'}, prompt='task', bindings=[], parent_invocation_id=root['invocation_id'],
            origin={'identity': {}, 'request': {}})
        with self.store.transaction() as db: self.registry.attach(db, child, frozen_epoch=epoch)
        replacement = dict(self.config, mailbox={'policy': 'replace_pending', 'capacity': 100})
        row = self.store.accept('replacement', 'worker', 'v1', replacement, {'thread': 'one'}, 'task', plan={})
        with self.assertRaises(TaskInstanceError):
            with self.store.transaction() as db: self.registry.attach(db, row, frozen_epoch=epoch)
        self.registry.settle(root['invocation_id'], True)
        self.assertFalse(self.registry.claim(child, authorized_nodes={child['invocation_id']}))
        self.store.admit_node(child['invocation_id'])
        self.assertFalse(self.registry.claim(child))
        self.assertTrue(self.registry.claim(child, authorized_nodes={child['invocation_id']}))

    def test_replace_pending_and_per_task_key_scope(self):
        epoch = self.freeze('v1')
        first, _ = self.root('one', epoch)
        pending, _ = self.root('pending', epoch)
        replacement = dict(self.config, mailbox={'policy': 'replace_pending', 'capacity': 100})
        newest, _ = self.root('newest', epoch, config=replacement)
        self.assertEqual(self.store.get(first['invocation_id'])['state'], 'cancelled')
        self.assertEqual(self.store.get(pending['invocation_id'])['state'], 'cancelled')
        self.assertTrue(self.registry.claim(newest))
        per_task = dict(self.config, instance={'mode': 'per_task', 'key': None})
        left, lm = self.root('left', epoch, config=per_task)
        right, rm = self.root('right', epoch, config=per_task)
        self.assertNotEqual(lm['instance_id'], rm['instance_id'])
        self.assertNotEqual(lm['session_scope_id'], rm['session_scope_id'])

    def test_child_replacement_waits_for_exact_authority(self):
        epoch = self.freeze('v1')
        owner, _ = self.root('owner', epoch)
        self.assertTrue(self.registry.claim(owner))
        sibling, _ = self.root('sibling', epoch)
        parent = self.store.accept('parent', 'worker', 'v1', self.config, {'thread': 'one'}, 'task', plan={})
        config = dict(self.config, mailbox={'policy': 'cancel_and_replace', 'capacity': 100})
        child = self.store.node(parent, key='replace', agent='worker', config=config,
            input={'thread': 'one'}, prompt='task', bindings=[], parent_invocation_id=parent['invocation_id'],
            origin={'identity': {}, 'request': {}})
        with self.store.transaction() as db:
            attached = self.registry.attach(db, child, frozen_epoch=epoch)
        self.assertEqual(attached['state'], 'unadmitted')
        self.assertFalse(self.store.get(owner['invocation_id'])['cancel_requested'])
        self.assertEqual(self.store.get(sibling['invocation_id'])['state'], 'accepted')
        self.assertFalse(self.registry.claim(child, authorized_nodes={child['invocation_id']}))
        self.store.admit_node(child['invocation_id'])
        self.assertFalse(self.registry.claim(child))
        self.assertFalse(self.store.get(owner['invocation_id'])['cancel_requested'])
        self.assertFalse(self.registry.claim(child, authorized_nodes={child['invocation_id']}))
        self.assertTrue(self.store.get(owner['invocation_id'])['cancel_requested'])
        self.assertEqual(self.store.get(sibling['invocation_id'])['state'], 'cancelled')
        with self.store.transaction() as db:
            self.assertEqual(self.registry.metadata(db, child['invocation_id'])['state'], 'queued')
        self.assertFalse(self.registry.claim(child))
        self.registry.settle(owner['invocation_id'], True)
        self.assertTrue(self.registry.claim(child, authorized_nodes={child['invocation_id']}))

    def test_expiry_is_pruned_while_owner_is_active(self):
        epoch = self.freeze('v1')
        owner, _ = self.root('owner-live', epoch)
        self.assertTrue(self.registry.claim(owner))
        expired_config = dict(self.config, budget={**self.config['budget'], 'seconds': -1})
        expired, _ = self.root('expired-waiter', epoch, config=expired_config)
        self.assertFalse(self.registry.claim(expired))
        self.assertEqual(self.store.get(expired['invocation_id'])['state'], 'cancelled')
        self.assertFalse(self.store.get(owner['invocation_id'])['cancel_requested'])
        with self.store.transaction() as db:
            self.assertEqual(self.registry.metadata(db, owner['invocation_id'])['owner'], owner['invocation_id'])

    def test_rejected_authorized_child_is_discarded_without_blocking_fifo(self):
        epoch = self.freeze('v1')
        owner, _ = self.root('owner-reject', epoch)
        self.assertTrue(self.registry.claim(owner))
        parent = self.store.accept('reject-parent', 'worker', 'v1', self.config, {'thread': 'one'}, 'task', plan={})
        config = dict(self.config, mailbox={'policy': 'reject', 'capacity': 100})
        child = self.store.node(parent, key='reject', agent='worker', config=config,
            input={'thread': 'one'}, prompt='task', bindings=[], parent_invocation_id=parent['invocation_id'],
            origin={'identity': {}, 'request': {}})
        with self.store.transaction() as db: self.registry.attach(db, child, frozen_epoch=epoch)
        with self.assertRaises(TaskInstanceError): self.registry.discard_unstarted(child, 'mailbox_rejected')
        self.store.admit_node(child['invocation_id'])
        with self.assertRaises(TaskInstanceError):
            self.registry.claim(child, authorized_nodes={child['invocation_id']})
        with self.assertRaises(TaskInstanceError): self.registry.discard_unstarted(child, 'mailbox_rejected')
        self.registry.discard_unstarted(child, 'mailbox_rejected', authorized_nodes={child['invocation_id']})
        self.assertEqual(self.store.get(child['invocation_id'])['state'], 'cancelled')
        self.assertFalse(self.store.get(owner['invocation_id'])['cancel_requested'])
        later, _ = self.root('later', epoch)
        self.registry.settle(owner['invocation_id'], True)
        self.assertTrue(self.registry.claim(later))

    def test_uncertain_admission_blocks_dispatch_but_not_later_expiry(self):
        epoch = self.freeze('v1')
        owner, _ = self.root('owner-with-unknown-child', epoch)
        self.assertTrue(self.registry.claim(owner))
        child = self.store.node(owner, key='unknown', agent='worker', config=self.config,
            input={'thread': 'one'}, prompt='task', bindings=[], parent_invocation_id=owner['invocation_id'],
            origin={'identity': {}, 'request': {}})
        with self.store.transaction() as db:
            self.registry.attach(db, child, frozen_epoch=epoch)
        before = self.store.get(child['invocation_id'])
        expired_config = dict(self.config, budget={**self.config['budget'], 'seconds': -1})
        expired, _ = self.root('expired-independent-root', epoch, config=expired_config,
                               value={'thread': 'two'})
        self.assertFalse(self.registry.claim(expired))
        self.assertEqual(self.store.get(expired['invocation_id'])['state'], 'cancelled')
        self.assertEqual(self.store.get(child['invocation_id']), before)
        with self.store.transaction() as db:
            self.assertEqual(self.registry.metadata(db, owner['invocation_id'])['owner'], owner['invocation_id'])
            self.assertEqual(self.registry.metadata(db, child['invocation_id'])['state'], 'unadmitted')
        good, _ = self.root('live-independent-root', epoch, value={'thread': 'three'})
        self.registry.settle(owner['invocation_id'], True)
        self.assertFalse(self.registry.claim(good))
        self.assertEqual(self.store.get(child['invocation_id'])['state'], 'admission_pending')

    def test_expired_head_skipped_and_reopen(self):
        epoch = self.freeze('v1')
        expired_config = dict(self.config, budget={**self.config['budget'], 'seconds': -1})
        expired, _ = self.root('expired', epoch, config=expired_config)
        good, _ = self.root('good', epoch)
        reopened = TaskRegistry(AgentStore(Path(self.tmp.name) / 'agent.sqlite'))
        self.assertTrue(reopened.claim(good))
        self.assertEqual(self.store.get(expired['invocation_id'])['state'], 'cancelled')


if __name__ == '__main__': unittest.main()
