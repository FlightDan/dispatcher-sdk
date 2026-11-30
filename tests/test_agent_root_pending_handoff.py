"""Pending root handoffs fence admission, failure and physical shutdown."""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import traceback
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.execution_kernel.host import RuntimeHost


class _Runtime:
    def __init__(self):
        self.close_count = 0
    def run_once(self):
        return False
    def reap(self):
        return 0
    def close(self):
        self.close_count += 1


class _Bridge:
    def pump(self, **kwargs):
        return None
    def sweep(self, **kwargs):
        return None


class PendingHandoffTests(unittest.TestCase):
    def _host(self):
        runtime = _Runtime()
        return RuntimeHost(runtime, _Bridge()), runtime

    def _store(self, directory):
        store = object.__new__(AgentStore)
        store.path = Path(directory) / 'pending-fixture.sqlite'
        db = sqlite3.connect(store.path)
        try:
            db.execute('CREATE TABLE fixture(value TEXT)')
            db.commit()
        finally:
            db.close()
        return store

    def _thread(self, operation):
        outcome = []
        def run():
            try:
                outcome.append(('return', operation()))
            except BaseException as error:
                outcome.append(('error', error))
        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        return thread, outcome

    def _assert_owner(self, host, owner, identity):
        with host._lock:
            self.assertIn(owner, host._root_commit_owners)
            self.assertEqual(host._root_commit_owners[owner], identity)
        self.assertFalse(host._root_commits_settled.is_set())

    def _rows(self, store):
        db = sqlite3.connect(store.path, timeout=1)
        try:
            return db.execute('SELECT value FROM fixture ORDER BY value').fetchall()
        finally:
            db.close()

    def _begin_cleanup_interrupted(self, directory):
        host, runtime = self._host()
        store = self._store(directory)
        owner = []
        identity = ('root', 'original')
        interruption = KeyboardInterrupt('begin return interrupted')
        cleanup_error = RuntimeError('cleanup interrupted before host lock')
        begin = host._begin_root_commit
        def begin_then_interrupt(value=None, **kwargs):
            owner.append(begin(value, **kwargs))
            raise interruption
        def cleanup_then_interrupt(*args, **kwargs):
            raise cleanup_error
        with patch.object(host, '_begin_root_commit', side_effect=begin_then_interrupt):
            with patch.object(host, '_root_commit_begin_failed', side_effect=cleanup_then_interrupt):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    with store.transaction(_commit_gate=host, _commit_identity=identity) as db:
                        db.execute('INSERT INTO fixture VALUES(?)', ('original',))
        self.assertIs(caught.exception, interruption)
        self.assertEqual(len(owner), 1)
        self._assert_owner(host, owner[0], identity)
        self.assertEqual(self._rows(store), [])
        waiting = threading.Event()
        def second():
            waiting.set()
            with store.transaction(_commit_gate=host, _commit_identity=('root', 'second')) as db:
                db.execute('INSERT INTO fixture VALUES(?)', ('second',))
        thread, outcome = self._thread(second)
        self.assertTrue(waiting.wait(3))
        thread.join(.2)
        self.assertTrue(thread.is_alive(), 'second admission did not wait for pending handoff')
        # Stop must fence and wake a concurrent admission even though the
        # original handoff cleanup never acquired the host lock.
        self.assertFalse(host.stop(timeout=.2))
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(outcome[0][0], 'error')
        self.assertEqual(self._rows(store), [])
        self._assert_owner(host, owner[0], identity)
        self.assertEqual(runtime.close_count, 0)

    def _ack_interrupted(self, directory, after_ack):
        host, runtime = self._host()
        store = self._store(directory)
        reached, release = threading.Event(), threading.Event()
        ack = host._ack_root_commit
        seen = []
        error = KeyboardInterrupt('ack interrupted')
        def blocked_ack(owner, **kwargs):
            seen.append(owner)
            if after_ack:
                ack(owner, **kwargs)
            reached.set()
            if not release.wait(8):
                raise TimeoutError('test did not release ack')
            raise error
        identity = ('root', 'ack')
        def transaction():
            with store.transaction(_commit_gate=host, _commit_identity=identity) as db:
                db.execute('INSERT INTO fixture VALUES(?)', ('ack',))
        with patch.object(host, '_ack_root_commit', side_effect=blocked_ack):
            thread, outcome = self._thread(transaction)
            try:
                self.assertTrue(reached.wait(4))
                self.assertEqual(len(seen), 1)
                self._assert_owner(host, seen[0], identity)
                self.assertFalse(host.stop(timeout=.2))
                self.assertEqual(runtime.close_count, 0)
            finally:
                release.set()
                thread.join(4)
            self.assertFalse(thread.is_alive())
            self.assertEqual(outcome[0][0], 'error')
            self.assertIs(outcome[0][1], error)
            self.assertEqual(self._rows(store), [])

    def _waiting_stop(self, directory):
        host, runtime = self._host()
        store = self._store(directory)
        first_attempt = object()
        first_identity = ('root', 'pending')
        first_owner = host._begin_root_commit(first_identity, _attempt=first_attempt)
        entered = threading.Event()
        begin = host._begin_root_commit
        def observe_begin(identity=None, **kwargs):
            entered.set()
            return begin(identity, **kwargs)
        def second():
            with store.transaction(_commit_gate=host, _commit_identity=('root', 'waiting')) as db:
                db.execute('INSERT INTO fixture VALUES(?)', ('waiting',))
        with patch.object(host, '_begin_root_commit', side_effect=observe_begin):
            thread, outcome = self._thread(second)
            self.assertTrue(entered.wait(4))
            thread.join(.2)
            self.assertTrue(thread.is_alive(), 'admission did not wait for pending handoff')
            self.assertFalse(host.stop(timeout=.2))
            thread.join(4)
            self.assertFalse(thread.is_alive())
        self.assertEqual(outcome[0][0], 'error')
        self.assertEqual(self._rows(store), [])
        self._assert_owner(host, first_owner, first_identity)
        self.assertEqual(runtime.close_count, 0)

    def _same_thread_reentry(self, directory):
        host, runtime = self._host()
        first_attempt = object()
        identity = ('root', 'outer')
        first_owner = host._begin_root_commit(identity, _attempt=first_attempt)
        # A synchronous nested begin must reject rather than wait for itself.
        with self.assertRaises(RuntimeError):
            host._begin_root_commit(('root', 'inner'), _attempt=object())
        self._assert_owner(host, first_owner, identity)
        host._ack_root_commit(first_owner, _attempt=first_attempt)
        host._end_root_commit(first_owner, complete=True)
        self.assertTrue(host.stop(timeout=3))
        self.assertEqual(runtime.close_count, 1)

    def test_pending_handoff_interleavings(self):
        for scenario in ('begin_cleanup', 'ack_before', 'ack_after', 'waiting_stop', 'reentry'):
            with self.subTest(scenario=scenario):
                directory = tempfile.mkdtemp(prefix='root-pending-handoff-evidence-')
                result = subprocess.run([sys.executable, __file__, '--pending-child', directory, scenario],
                                        capture_output=True, text=True, timeout=20)
                self.assertEqual(result.returncode, 0, (directory, scenario, result.stdout, result.stderr))
                with (Path(directory) / 'handoff-evidence.json').open(encoding='utf-8') as stream:
                    evidence = json.load(stream)
                self.assertTrue(evidence['ok'], (directory, evidence))


if __name__ == '__main__' and len(sys.argv) == 4 and sys.argv[1] == '--pending-child':
    directory, scenario = Path(sys.argv[2]), sys.argv[3]
    try:
        case = PendingHandoffTests()
        if scenario == 'begin_cleanup':
            case._begin_cleanup_interrupted(directory)
        elif scenario == 'ack_before':
            case._ack_interrupted(directory, False)
        elif scenario == 'ack_after':
            case._ack_interrupted(directory, True)
        elif scenario == 'waiting_stop':
            case._waiting_stop(directory)
        elif scenario == 'reentry':
            case._same_thread_reentry(directory)
        else:
            raise ValueError('unknown scenario')
        evidence, code = {'ok': True, 'scenario': scenario}, 0
    except BaseException:
        evidence, code = {'ok': False, 'scenario': scenario, 'traceback': traceback.format_exc()}, 1
    try:
        with (directory / 'handoff-evidence.json').open('w', encoding='utf-8') as stream:
            json.dump(evidence, stream, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        # Unresolved owners deliberately retain shutdown threads. Do not
        # convert process exit into an assertion of resource cleanup.
        os._exit(code)
