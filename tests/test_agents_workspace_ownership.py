"""Whole-root Agent workspace ownership across independent hosts."""
import multiprocessing
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest

from dispatcher_sdk.agents.application import AgentApp
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.store import AgentConflictError
from dispatcher_sdk.agents.workspace_ownership import WorkspaceBusyError, WorkspaceOwnership


def identity(name, deadline):
    return {'run_id': 'run-' + name, 'invocation_id': name, 'role': 'worker', 'session': None,
            'memory': None, 'execution_id': 'execution-' + name, 'lease_id': 'lease-' + name,
            'attempt': 1, 'fence': 1, 'effect_id': 'runtime:' + name, 'deadline': deadline}


def crash_owner(root, registry, state, owner, signal):
    ledger = WorkspaceOwnership(workspace_roots=[root], registry=registry, state_dir=state)
    resolved = ledger.resolve({'mode': 'persistent', 'path': root, 'shared': []})
    ledger.reserve(owner, resolved, active=lambda: True)
    signal.send('reserved')
    signal.close()
    os._exit(0)


def live_owner(root, registry, state, owner, signal):
    ledger = WorkspaceOwnership(workspace_roots=[root], registry=registry, state_dir=state)
    ledger.reserve(owner, ledger.resolve({'mode': 'persistent', 'path': root, 'shared': []}),
                   active=lambda: True)
    signal.send('reserved')
    if signal.poll(5) and signal.recv() == 'release':
        ledger.release(owner, {'clean': True}, verify=lambda *_: True)
        signal.send('released')
    ledger.close()


# A failed cleanup leaves the exact test-owned resources reachable.
_UNCONFIRMED_CONTENTION_FIXTURES = {}


@unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
class WorkspaceWriterContentionTests(unittest.TestCase):
    def check_writer_contention(self, *, release_before_deadline=False, cancel=False):
        directory = tempfile.mkdtemp(prefix='sdk-workspace-writer-')
        resources = {'directory': directory, 'ledger': None, 'writer': None, 'worker': None}
        _UNCONFIRMED_CONTENTION_FIXTURES[directory] = resources
        writer_close_attempted = False
        writer_closed = False
        worker_started = False
        owner_released = False
        owner_release_attempted = False
        results = []
        busy, finished = threading.Event(), threading.Event()
        active = threading.Event()
        active.set()
        try:
            base = Path(directory)
            root, registry, state = (base / name for name in ('root', 'registry', 'state'))
            for path in (root, registry, state):
                path.mkdir(mode=0o700)
            ledger = WorkspaceOwnership(workspace_roots=[root], registry=registry, state_dir=state)
            resources['ledger'] = ledger
            resolved = ledger.resolve({'mode': 'persistent', 'path': str(root), 'shared': []})
            writer = sqlite3.connect(ledger._db_path)
            resources['writer'] = writer
            writer.execute('BEGIN IMMEDIATE')
            original_busy = ledger._sqlite_busy

            def observed_busy(error):
                is_busy = original_busy(error)
                if is_busy:
                    busy.set()
                return is_busy

            ledger._sqlite_busy = observed_busy
            duration = 3.0 if release_before_deadline or cancel else .8
            start_wall, start_mono = time.time(), time.monotonic()
            owner = identity('contended', start_wall + duration)

            def reserve():
                try:
                    ledger.reserve(owner, resolved, active=active.is_set)
                    results.append(('success', time.time(), time.monotonic()))
                except BaseException as error:
                    results.append((error, time.time(), time.monotonic()))
                finally:
                    finished.set()

            worker = threading.Thread(target=reserve, daemon=True)
            resources['worker'] = worker
            worker_started = True
            worker.start()
            self.assertTrue(busy.wait(.6), 'admission did not encounter the SQLite writer')
            self.assertFalse(finished.is_set())
            if release_before_deadline:
                writer_close_attempted = True
                writer.rollback()
                writer.close()
                writer_closed = True
                self.assertTrue(finished.wait(3), 'admission did not finish after writer release')
                self.assertEqual(results[0][0], 'success')
                self.assertLess(results[0][1], owner['deadline'])
                self.assertEqual(ledger.pending_own()[0]['identity'], owner)
                owner_release_attempted = True
                ledger.release(owner, {'clean': True}, verify=lambda *_: True)
                owner_released = True
            elif cancel:
                active.clear()
                self.assertTrue(finished.wait(1), 'cancellation did not end contended admission')
                self.assertIsInstance(results[0][0], WorkspaceBusyError)
                self.assertLess(results[0][1], owner['deadline'])
                writer_close_attempted = True
                writer.rollback()
                writer.close()
                writer_closed = True
                self.assertEqual(ledger.pending_own(), [])
            else:
                self.assertTrue(finished.wait(2), 'admission exceeded its original deadline')
                self.assertIsInstance(results[0][0], WorkspaceBusyError)
                self.assertGreaterEqual(results[0][1], owner['deadline'] - .05)
                self.assertGreaterEqual(results[0][2] - start_mono, duration - .1)
                self.assertLess(results[0][2] - start_mono, duration + 1)
                writer_close_attempted = True
                writer.rollback()
                writer.close()
                writer_closed = True
                self.assertEqual(ledger.pending_own(), [])
        finally:
            if resources['writer'] is not None and not writer_close_attempted:
                writer_close_attempted = True
                resources['writer'].rollback()
                resources['writer'].close()
                writer_closed = True
            worker = resources['worker']
            if worker_started:
                worker.join(2)
            if (writer_closed and (not worker_started or not worker.is_alive())
                    and resources['ledger'] is not None):
                # If admission succeeded before an assertion failed, release
                # that exact owner once before closing its local ledger.
                if results and results[0][0] == 'success' and not owner_release_attempted:
                    owner_release_attempted = True
                    resources['ledger'].release(owner, {'clean': True}, verify=lambda *_: True)
                    owner_released = True
                if not results or results[0][0] != 'success' or owner_released:
                    resources['ledger'].close()
                    _UNCONFIRMED_CONTENTION_FIXTURES.pop(directory)
                    shutil.rmtree(directory)
            elif resources['writer'] is None and resources['ledger'] is None and not worker_started:
                _UNCONFIRMED_CONTENTION_FIXTURES.pop(directory)
                shutil.rmtree(directory)

    def test_writer_release_before_deadline_allows_original_admission(self):
        self.check_writer_contention(release_before_deadline=True)

    def test_writer_held_through_deadline_denies_without_owner(self):
        self.check_writer_contention(release_before_deadline=False)

    def test_cancel_after_writer_contention_denies_without_owner(self):
        self.check_writer_contention(cancel=True)


@unittest.skipUnless(FileTools._supported(), 'Linux openat2 required')
class WorkspaceOwnershipTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        base = Path(self.temp.name)
        self.root, self.root2 = base / 'workspace', base / 'workspace2'
        self.registry, self.state, self.other = base / 'registry', base / 'state', base / 'other'
        for path in (self.root, self.root2, self.registry, self.state, self.other):
            path.mkdir(mode=0o700)
        self.ledgers = []
        self.addCleanup(self.close_ledgers)

    def close_ledgers(self):
        for ledger in self.ledgers:
            ledger.close()

    def ledger(self, state=None, roots=None):
        value = WorkspaceOwnership(workspace_roots=roots or [self.root], registry=self.registry,
                                   state_dir=state or self.state)
        self.ledgers.append(value)
        return value

    def resolved(self, ledger, root=None):
        return ledger.resolve({'mode': 'persistent', 'path': str(root or self.root), 'shared': []})

    def test_reconciliation_snapshot_does_not_race_local_release(self):
        ledger = self.ledger()
        owner = identity('a', time.time() + 30)
        ledger.reserve(owner, self.resolved(ledger), active=lambda: True)
        underlying_lock = threading.Lock()
        entering, proceed = threading.Event(), threading.Event()

        class PausedLock:
            def __enter__(inner):
                entering.set()
                if not proceed.wait(5):
                    raise RuntimeError('release coordination timed out')
                underlying_lock.acquire()

            def __exit__(inner, *args):
                underlying_lock.release()

        app = SimpleNamespace(workspace_ownership=ledger, _resources_lock=PausedLock(),
                              _local_resource_owners={'a': (owner, None)})
        errors = []

        def reconcile():
            try:
                AgentApp._reconcile_workspaces(app)
            except Exception as exc:
                errors.append(exc)

        thread = threading.Thread(target=reconcile)
        thread.start()
        try:
            self.assertTrue(entering.wait(5), 'reconciliation did not reach the resource lock')
            with underlying_lock:
                ledger.release(owner, {'clean': True}, verify=lambda *_: True)
                del app._local_resource_owners['a']
        finally:
            proceed.set()
            thread.join(5)
        self.assertFalse(thread.is_alive(), 'reconciliation did not finish')
        self.assertEqual(errors, [])
        self.assertEqual(ledger.pending_own(), [])

    def test_crashed_owner_blocks_foreign_until_same_state_exact_proof(self):
        owner = identity('a', time.time() + 15)
        parent, child = multiprocessing.get_context('spawn').Pipe(duplex=False)
        process = multiprocessing.get_context('spawn').Process(target=crash_owner,
            args=(str(self.root), str(self.registry), str(self.state), owner, child))
        process.start()
        child.close()
        self.assertTrue(parent.poll(5))
        self.assertEqual(parent.recv(), 'reserved')
        process.join(5)
        self.assertEqual(process.exitcode, 0)
        foreign = self.ledger(self.other)
        self.assertEqual(foreign.pending_own(), [])
        with self.assertRaises(WorkspaceBusyError):
            foreign.reserve(identity('b', time.time() + 2), self.resolved(foreign), active=lambda: True)
        with self.assertRaises(AgentConflictError):
            foreign.reconcile(owner, proof_callback=lambda _: {'clean': True})
        reopened = self.ledger()
        self.assertEqual(reopened.pending_own()[0]['identity'], owner)
        with self.assertRaises(WorkspaceBusyError):
            reopened.reconcile(owner, proof_callback=lambda _: None)
        reopened.reconcile(owner, proof_callback=lambda original: {'exact_cleanup': original['effect_id']})
        self.assertEqual(reopened.pending_own(), [])
        other_owner = identity('b', time.time() + 2)
        foreign.reserve(other_owner, self.resolved(foreign), active=lambda: True)
        foreign.release(other_owner, {'clean': True}, verify=lambda actual, proof: proof == {'clean': True})

    def test_two_live_hosts_serialize_and_original_deadline_applies(self):
        first, second = self.ledger(), self.ledger(self.other)
        original = identity('a', time.time() + 10)
        first.reserve(original, self.resolved(first), active=lambda: True)
        first.reserve(original, self.resolved(first), active=lambda: True)
        before = time.monotonic()
        with self.assertRaises(WorkspaceBusyError):
            second.reserve(identity('b', time.time() + .15), self.resolved(second), active=lambda: True)
        self.assertLess(time.monotonic() - before, 1)
        with self.assertRaises(WorkspaceBusyError):
            first.release(original, {'clean': False}, verify=lambda *_: False)
        first.release(original, {'clean': True}, verify=lambda actual, proof: actual == original and proof['clean'])
        with self.assertRaises(AgentConflictError):
            first.reserve(original, self.resolved(first), active=lambda: True)

    def test_live_independent_process_excludes_other_state(self):
        owner = identity('process', time.time() + 10)
        parent, child = multiprocessing.get_context('spawn').Pipe()
        process = multiprocessing.get_context('spawn').Process(target=live_owner,
            args=(str(self.root), str(self.registry), str(self.state), owner, child))
        process.start()
        child.close()
        try:
            self.assertTrue(parent.poll(5))
            self.assertEqual(parent.recv(), 'reserved')
            foreign = self.ledger(self.other)
            with self.assertRaises(WorkspaceBusyError):
                foreign.reserve(identity('other', time.time() + .15), self.resolved(foreign), active=lambda: True)
            parent.send('release')
            self.assertTrue(parent.poll(5))
            self.assertEqual(parent.recv(), 'released')
            other = identity('other', time.time() + 2)
            foreign.reserve(other, self.resolved(foreign), active=lambda: True)
            foreign.release(other, {'clean': True}, verify=lambda *_: True)
        finally:
            process.join(5)
            if process.is_alive():
                process.terminate()
                process.join(5)
        self.assertEqual(process.exitcode, 0)

    def test_validation_sorted_roots_cancellation_and_no_partial_record(self):
        ledger = self.ledger(roots=[self.root2, self.root])
        resolved = ledger.resolve({'mode': 'shared', 'path': None,
                                   'shared': [str(self.root2), str(self.root)]})
        self.assertEqual(resolved['roots'], tuple(sorted((str(self.root), str(self.root2)))))
        with self.assertRaises(WorkspaceBusyError):
            ledger.reserve(identity('cancelled', time.time() + 2), resolved, active=lambda: False)
        self.assertEqual(ledger.pending_own(), [])
        owner = identity('a', time.time() + 5)
        ledger.reserve(owner, resolved, active=lambda: True)
        with self.assertRaises(AgentConflictError):
            ledger.reserve(owner, self.resolved(ledger), active=lambda: True)
        ledger.release(owner, {'clean': True}, verify=lambda *_: True)
        link = self.temp.name + '/link'
        os.symlink(self.root, link)
        with self.assertRaises(ValueError):
            ledger.resolve({'mode': 'persistent', 'path': link, 'shared': []})
        with self.assertRaises(ValueError):
            self.ledger(roots=[self.root, self.root / '.'])
        with self.assertRaises(ValueError):
            ledger.resolve({'mode': 'persistent', 'path': str(self.state), 'shared': []})

    def test_same_host_wait_does_not_block_owner_release(self):
        ledger = self.ledger()
        first = identity('first', time.time() + 4)
        second = identity('second', time.time() + 4)
        ledger.reserve(first, self.resolved(ledger), active=lambda: True)
        started = threading.Event()
        errors = []
        def wait_for_root():
            started.set()
            try:
                ledger.reserve(second, self.resolved(ledger), active=lambda: True)
            except BaseException as exc:
                errors.append(exc)
        worker = threading.Thread(target=wait_for_root)
        worker.start()
        self.assertTrue(started.wait(1))
        ledger.release(first, {'clean': True}, verify=lambda *_: True)
        worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])
        ledger.release(second, {'clean': True}, verify=lambda *_: True)

    def test_partial_multi_root_acquisition_releases_first_lock(self):
        holder = self.ledger(roots=[self.root, self.root2])
        contender = self.ledger(self.other, roots=[self.root, self.root2])
        occupied = identity('occupied', time.time() + 5)
        holder.reserve(occupied, self.resolved(holder, self.root2), active=lambda: True)
        both = contender.resolve({'mode': 'shared', 'path': None,
                                   'shared': [str(self.root), str(self.root2)]})
        with self.assertRaises(WorkspaceBusyError):
            contender.reserve(identity('waiting', time.time() + .15), both, active=lambda: True)
        self.assertEqual(contender.pending_own(), [])
        free = identity('free', time.time() + 2)
        contender.reserve(free, self.resolved(contender), active=lambda: True)
        contender.release(free, {'clean': True}, verify=lambda *_: True)
        holder.release(occupied, {'clean': True}, verify=lambda *_: True)

    def test_cancel_while_registry_writer_is_busy(self):
        ledger = self.ledger()
        allowed = threading.Event()
        allowed.set()
        started = threading.Event()
        completed = threading.Event()
        errors = []
        writer = sqlite3.connect(ledger._db_path)
        writer.execute('BEGIN IMMEDIATE')
        def reserve():
            started.set()
            try:
                ledger.reserve(identity('blocked', time.time() + 5), self.resolved(ledger), active=allowed.is_set)
            except BaseException as exc:
                errors.append(exc)
            finally:
                completed.set()
        worker = threading.Thread(target=reserve)
        worker.start()
        try:
            self.assertTrue(started.wait(1))
            self.assertFalse(completed.wait(.1))
            allowed.clear()
            self.assertTrue(completed.wait(.5), 'cancellation did not interrupt registry admission')
            self.assertEqual(len(errors), 1)
            self.assertIsInstance(errors[0], WorkspaceBusyError)
        finally:
            writer.rollback()
            writer.close()
            worker.join(2)
        self.assertEqual(ledger.pending_own(), [])

    def test_cancel_while_local_ownership_mutex_is_busy(self):
        ledger = self.ledger()
        allowed = threading.Event()
        allowed.set()
        started = threading.Event()
        completed = threading.Event()
        errors = []
        resolved = self.resolved(ledger)
        def reserve():
            started.set()
            try:
                ledger.reserve(identity('blocked', time.time() + 5), resolved, active=allowed.is_set)
            except BaseException as exc:
                errors.append(exc)
            finally:
                completed.set()
        ledger._mutex.acquire()
        worker = threading.Thread(target=reserve)
        worker.start()
        try:
            self.assertTrue(started.wait(1))
            self.assertFalse(completed.wait(.1))
            allowed.clear()
            self.assertTrue(completed.wait(.5), 'cancellation did not interrupt mutex admission')
            self.assertEqual(len(errors), 1)
            self.assertIsInstance(errors[0], WorkspaceBusyError)
        finally:
            ledger._mutex.release()
            worker.join(2)
        self.assertEqual(ledger.pending_own(), [])


if __name__ == '__main__':
    unittest.main()
