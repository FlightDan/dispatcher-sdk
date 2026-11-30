"""Terminal hooks participate in mailbox cancellation transactions."""
import tempfile
import unittest
from pathlib import Path

from dispatcher_sdk.agents import ApplicationSpec
from dispatcher_sdk.agents.defaults import agent_defaults
from dispatcher_sdk.agents.services import ServiceRegistry
from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.agents.task_instances import TaskRegistry


class MailboxHookTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = AgentStore(Path(self.temp.name) / 'control.sqlite3')

    def exercise(self, registry, displaced, action, message_table, reason):
        identity = displaced['invocation_id']
        seen = []

        def hook(db, actual, *, observed_result, replay):
            row = db.execute('SELECT state,result FROM agent_requests WHERE invocation_id=?', (actual,)).fetchone()
            message = db.execute(f'SELECT state FROM {message_table} WHERE invocation_id=?', (actual,)).fetchone()
            seen.append((actual, db.in_transaction, row['state'], message['state'], observed_result, replay))
            if len(seen) == 1:
                raise RuntimeError('injected hook failure')

        self.store._terminal_hook = hook
        with self.assertRaisesRegex(RuntimeError, 'injected hook failure'):
            action()
        row = self.store.get(identity)
        self.assertEqual((row['state'], row['result'], row['cancel_requested']), ('accepted', None, 0))
        with self.store.transaction() as db:
            self.assertEqual(registry.metadata(db, identity)['state'], 'queued')
        action()
        row = self.store.get(identity)
        self.assertEqual(row['state'], 'cancelled')
        self.assertEqual(row['result']['value']['failure']['code'], reason)
        with self.store.transaction() as db:
            self.assertEqual(registry.metadata(db, identity)['state'], 'cancelled')
        self.assertEqual(seen, [(identity, True, 'cancelled', 'cancelled', None, False)] * 2)

    def service(self, *, expired=False):
        registry = ServiceRegistry(self.store)
        config = agent_defaults()
        config['lifetime'] = 'service'
        config['session']['mode'] = 'keyed'
        config['mailbox'] = {'policy': 'queue', 'capacity': 5}
        if expired:
            config['budget']['seconds'] = -1
        row = self.store.accept('old', 'worker', 'v1', config, 'task', 'prompt')
        with self.store.transaction() as db:
            registry.attach(db, row, 'session')
        return registry, config, row

    def test_service_replacement_rolls_back_and_retries_exact_displaced_request(self):
        registry, config, old = self.service()
        replacement_config = {**config, 'mailbox': {'policy': 'replace_pending', 'capacity': 5}}
        replacement = self.store.accept('new', 'worker', 'v1', replacement_config, 'task', 'prompt')

        def replace():
            with self.store.transaction() as db:
                registry.attach(db, replacement, 'session')

        self.exercise(registry, old, replace, 'agent_service_messages', 'mailbox_replaced')

    def test_service_expiry_rolls_back_and_retries_exact_queued_request(self):
        registry, _, expired = self.service(expired=True)
        self.exercise(registry, expired, lambda: registry.claim(expired),
                      'agent_service_messages', 'service_expired_or_cancelled')

    def task(self, *, expired=False):
        registry = TaskRegistry(self.store)
        config = ApplicationSpec({'worker': {'instance': {'mode': 'fixed'},
            'session': {'mode': 'keyed', 'key': 'thread'}, 'budget': {'seconds': 100}}}).agent('worker').to_dict()
        with self.store.transaction() as db:
            epoch = registry.freeze_plan(db, {'agents': {'worker': {'config': config, 'prompt': 'task'}}}, 'v1')['task_epochs']['worker']
        if expired:
            config = {**config, 'budget': {**config['budget'], 'seconds': -1}}
        row = self.store.accept('old', 'worker', 'v1', config, {'thread': 'one'}, 'task', plan={})
        with self.store.transaction() as db:
            registry.attach(db, row, frozen_epoch=epoch)
        return registry, config, epoch, row

    def test_task_replacement_rolls_back_and_retries_exact_displaced_request(self):
        registry, config, epoch, old = self.task()
        replacement_config = {**config, 'mailbox': {'policy': 'replace_pending', 'capacity': 5}}
        replacement = self.store.accept('new', 'worker', 'v1', replacement_config,
                                        {'thread': 'one'}, 'task', plan={})

        def replace():
            with self.store.transaction() as db:
                registry.attach(db, replacement, frozen_epoch=epoch)

        self.exercise(registry, old, replace, 'agent_task_messages', 'mailbox_replaced')

    def test_task_expiry_rolls_back_and_retries_exact_queued_request(self):
        registry, _, _, expired = self.task(expired=True)
        self.exercise(registry, expired, lambda: registry.claim(expired),
                      'agent_task_messages', 'task_expired_or_cancelled')


if __name__ == '__main__':
    unittest.main()
