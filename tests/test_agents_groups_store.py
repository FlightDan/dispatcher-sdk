import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dispatcher_sdk.agents.store import AgentConflictError, AgentStore


class GroupStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'store.sqlite'
        self.store = AgentStore(self.path)
        self.config = {'budget': {'seconds': 300}}
        self.root = self.store.accept('root', 'planner', 'v', self.config, {}, 'prompt', plan={})
        self.origin = {'identity': {'fence': 1}, 'request': 'open'}

    def add(self, group, key, **changes):
        args = dict(key=key, agent='coder', config=self.config, input=key, prompt='work',
                    bindings=[], parent_invocation_id=self.root['invocation_id'], depth=1, group_id=group)
        args.update(changes)
        return self.store.node(self.root, **args)

    def test_order_replay_close_and_reopen(self):
        g = self.store.group_open(self.root, 'open', self.origin)
        self.assertEqual(g, self.store.group_open(self.root, 'open', self.origin))
        with self.assertRaises(AgentConflictError):
            self.store.group_open(self.root, 'open', {'different': 1})
        a, b = self.add(g['group_id'], 'a'), self.add(g['group_id'], 'b')
        closed = self.store.group_close(self.root, g['group_id'], 'close', {'fence': 2})
        self.assertEqual(closed['members'], [a['invocation_id'], b['invocation_id']])
        self.assertEqual(closed, self.store.group_close(self.root, g['group_id'], 'close', {'fence': 2}))
        self.assertEqual(self.add(g['group_id'], 'a')['invocation_id'], a['invocation_id'])
        with self.assertRaises(AgentConflictError): self.add(g['group_id'], 'later')
        with self.assertRaises(AgentConflictError): self.add(g['group_id'], 'a', input='changed')
        with self.assertRaises(AgentConflictError): self.store.group_close(self.root, g['group_id'], 'different', {'fence': 2})
        self.assertEqual(AgentStore(self.path).group_get(g['group_id']), closed)

    def test_owner_scope_cancel_expiry_and_strict_origin(self):
        g = self.store.group_open(self.root, 'open', {})
        other = self.store.accept('other', 'planner', 'v', self.config, {}, 'prompt', plan={})
        with self.assertRaises(PermissionError): self.store.group_close(other, g['group_id'], 'close', {})
        with self.assertRaises(AgentConflictError): self.add(g['group_id'], 'bad', parent_invocation_id=other['invocation_id'])
        with self.assertRaises(PermissionError): self.add(g['group_id'], 'wrong-round', round=1)
        with self.assertRaises(AgentConflictError): self.store.group_open({**self.root, 'problem_id': 'fake'}, 'bad', {})
        for invalid in ({'x': (1,)}, {'x': float('nan')}, {1: 'value'}):
            with self.assertRaises(ValueError): self.store.group_open(self.root, 'bad', invalid)
        self.store.cancel(self.root['invocation_id'])
        with self.assertRaises(PermissionError): self.store.group_open(self.root, 'new', {})
        with self.assertRaises(PermissionError): self.store.group_close(self.root, g['group_id'], 'close', {})
        expired = self.store.accept('expired', 'planner', 'v', {'budget': {'seconds': -1}}, {}, 'prompt', plan={})
        with self.assertRaises(PermissionError): self.store.group_open(expired, 'open', {})

    def test_close_and_add_are_atomic(self):
        g = self.store.group_open(self.root, 'open', {})['group_id']
        barrier = threading.Barrier(2)
        def add():
            barrier.wait()
            try: return self.add(g, 'raced')['invocation_id']
            except AgentConflictError: return None
        def close():
            barrier.wait()
            return self.store.group_close(self.root, g, 'close', {})
        with ThreadPoolExecutor(max_workers=2) as pool:
            a, b = pool.submit(add), pool.submit(close)
            member, closed = a.result(), b.result()
        self.assertEqual(closed['members'], [] if member is None else [member])
        self.assertEqual(self.store.group_get(g)['members'], closed['members'])
        self.assertEqual(len(self.store.run_rows(self.root['run_id'])), 1 + (member is not None))


if __name__ == '__main__': unittest.main()
