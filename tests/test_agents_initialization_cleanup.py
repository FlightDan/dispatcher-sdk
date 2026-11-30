"""Constructor cleanup tests; fixture recovery applies only to known injections.

Constructor cleanup itself is synchronous and has no fixture-enforced timeout.
"""
from contextlib import contextmanager
from pathlib import Path
import shutil
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents import application
from dispatcher_sdk.agents.resource_ownership import ResourceOwnershipLedger


class AgentInitializationCleanupTests(unittest.TestCase):
    def spec(self):
        return ApplicationSpec({'worker': {}}, defaults={'runtime': {'model': 'synthetic/model'}})

    @contextmanager
    def state_directory(self):
        # Failure leaves the directory intact: a worker or SDK resource may
        # still own it. No TemporaryDirectory finalizer may delete it later.
        state = {'path': tempfile.mkdtemp(prefix='agent-init-cleanup-'), 'safe_to_remove': False}
        try:
            yield state
        finally:
            if state['safe_to_remove']:
                shutil.rmtree(state['path'])

    def owner_for(self, state):
        with application._INITIALIZING_APPS_LOCK:
            owners = [owner for owner in application._INITIALIZING_APPS.values()
                      if owner.host_key == str(Path(state).absolute())]
        self.assertEqual(len(owners), 1)
        return owners[0]

    def assert_retained_and_blocks(self, state, owner):
        with application._INITIALIZING_APPS_LOCK:
            self.assertIs(application._INITIALIZING_APPS.get(id(owner)), owner)
        self.assertIsNotNone(owner._host_lock)
        with application._HOSTS_LOCK:
            self.assertIsNot(application._HOSTS.get(owner.host_key), owner)
        with self.assertRaisesRegex(RuntimeError, 'another agent host'):
            AgentApp(self.spec(), state_dir=state, adapter=object())
        with application._INITIALIZING_APPS_LOCK:
            self.assertIs(application._INITIALIZING_APPS.get(id(owner)), owner)

    def bounded_close(self, close):
        # A timeout or interruption leaves ownership unknown and is never
        # followed by a second close or by removal of the retained directory.
        finished = threading.Event()
        result = []
        def work():
            try:
                close()
            except BaseException as exc:
                result.append(exc)
            finally:
                finished.set()
        worker = threading.Thread(target=work, daemon=True)
        worker.start()
        if not finished.wait(5):
            self.fail('fixture close timed out; resource and state retained')
        worker.join(1)
        if worker.is_alive():
            self.fail('fixture close thread exit unknown; resource and state retained')
        if result:
            raise result[0]

    def capture_owner(self, state, entries, *, real_open_started):
        owner = self.owner_for(state)
        entry = {'owner': owner, 'orchestrator': None, 'patch': None,
                 'real_open_started': real_open_started, 'real_close_started': False, 'real_close_done': False,
                 'release_started': False, 'release_done': False, 'release_patch': None,
                 'real_release': owner._release_host_lock}
        entries.append(entry)
        def release():
            entry['release_started'] = True
            entry['real_release']()
            entry['release_done'] = True
        owner_patch = patch.object(owner, '_release_host_lock', side_effect=release)
        entry['release_patch'] = owner_patch
        owner_patch.start()
        return entry

    def open_fixture(self, state, opened, real_open, args, kwargs, cleanup_error=None):
        entry = self.capture_owner(state, opened, real_open_started=True)
        orchestrator = real_open(*args, **kwargs)
        entry['orchestrator'] = orchestrator
        real_close = orchestrator.close
        def close():
            if cleanup_error is not None:
                # This injection is known to occur before the real close.
                raise cleanup_error
            entry['real_close_started'] = True
            real_close()
            entry['real_close_done'] = True
        closer = patch.object(orchestrator, 'close', side_effect=close)
        entry['patch'] = closer
        entry['spy'] = closer.start()
        return orchestrator

    def release_fixture(self, entry):
        closer = entry.get('patch')
        if closer is not None:
            closer.stop()
        release_patch = entry.get('release_patch')
        if release_patch is not None:
            release_patch.stop()
        owner, orchestrator = entry['owner'], entry['orchestrator']
        if entry['release_started'] and not entry['release_done']:
            self.fail('fixture lock release outcome unknown; owner and state retained')
        if entry['release_done'] and owner._host_lock is not None:
            self.fail('fixture completed release left lock; owner and state retained')
        if orchestrator is None and entry['real_open_started']:
            self.fail('fixture open outcome unknown; owner and state retained')
        if orchestrator is not None:
            if entry['real_close_started'] and not entry['real_close_done']:
                self.fail('fixture real close outcome unknown; owner and state retained')
            if not entry['real_close_started']:
                entry['real_close_started'] = True
                self.bounded_close(orchestrator.close)
                entry['real_close_done'] = True
        with application._HOSTS_LOCK:
            if application._HOSTS.get(owner.host_key) is owner:
                self.fail('fixture owner remains dispatchable; owner and state retained')
        if owner.workspace_ownership is not None:
            self.fail('unexpected workspace ownership; owner and state retained')
        if getattr(owner, 'store', None) is not None:
            self.bounded_close(owner.store.close)
        if getattr(owner, 'budget', None) is not None:
            self.bounded_close(owner.budget.close)
        if not entry['release_started']:
            entry['release_started'] = True
            self.bounded_close(entry['real_release'])
            entry['release_done'] = True
        if owner._host_lock is not None:
            self.fail('fixture lock release not confirmed; owner and state retained')
        with application._INITIALIZING_APPS_LOCK:
            retained = application._INITIALIZING_APPS.get(id(owner))
            if retained is not None:
                self.assertIs(retained, owner)
                application._INITIALIZING_APPS.pop(id(owner))

    def reopen_and_close(self, state):
        reopened = AgentApp(self.spec(), state_dir=state['path'], adapter=object())
        self.bounded_close(reopened.close)
        state['safe_to_remove'] = True

    def test_restore_failure_closes_real_orchestrator_and_releases_lock(self):
        with self.state_directory() as state:
            directory = state['path']; real_open = application.Orchestrator.open_sqlite
            opened = []; original = RuntimeError('fixture restore failure')
            def open_and_observe(*args, **kwargs):
                return self.open_fixture(directory, opened, real_open, args, kwargs)
            try:
                with patch.object(application.Orchestrator, 'open_sqlite', side_effect=open_and_observe), \
                     patch.object(ResourceOwnershipLedger, 'restore', side_effect=original):
                    with self.assertRaises(RuntimeError) as caught:
                        AgentApp(self.spec(), state_dir=directory, adapter=object())
                self.assertIs(caught.exception, original)
                self.assertEqual(len(opened), 1)
                entry = opened[0]; owner = entry['owner']; orchestrator = entry['orchestrator']
                entry['spy'].assert_called_once_with()
                self.assertTrue(entry['real_close_done'])
                self.assertTrue(orchestrator.runtime._kernel_storage_closed)
                self.assertTrue(orchestrator.kernel._connection_closed)
                self.assertIsNone(owner._host_lock)
                with application._INITIALIZING_APPS_LOCK:
                    self.assertNotIn(id(owner), application._INITIALIZING_APPS)
                with application._HOSTS_LOCK:
                    self.assertIsNot(application._HOSTS.get(owner.host_key), owner)
            finally:
                for entry in opened:
                    self.release_fixture(entry)
            self.reopen_and_close(state)

    def run_close_failure(self, cleanup_error, registration=False):
        with self.state_directory() as state:
            directory = state['path']; real_open = application.Orchestrator.open_sqlite
            opened = []; registered = []
            original = RuntimeError('fixture registration failure' if registration else 'fixture restore failure')
            previous_cause = ValueError('fixture previous cause'); cleanup_error.__cause__ = previous_cause
            registry_type = type(application._HOSTS); real_register = registry_type.__setitem__
            def open_and_break_close(*args, **kwargs):
                return self.open_fixture(directory, opened, real_open, args, kwargs, cleanup_error)
            def register_then_fail(registry, key, owner):
                real_register(registry, key, owner); registered.append((key, owner)); raise original
            injection = (patch.object(registry_type, '__setitem__', autospec=True, side_effect=register_then_fail)
                         if registration else patch.object(ResourceOwnershipLedger, 'restore', side_effect=original))
            try:
                with patch.object(application.Orchestrator, 'open_sqlite', side_effect=open_and_break_close), injection:
                    with self.assertRaises(BaseException) as caught:
                        AgentApp(self.spec(), state_dir=directory, adapter=object())
                self.assertEqual(len(opened), 1)
                entry = opened[0]; owner = entry['owner']; orchestrator = entry['orchestrator']
                entry['spy'].assert_called_once_with()
                expected = cleanup_error if not isinstance(cleanup_error, Exception) else original
                self.assertIs(caught.exception, expected)
                evidence = caught.exception.__cause__
                self.assertIsInstance(evidence, application._InitializationCleanupError)
                self.assertIs(evidence.original_error, original); self.assertIs(evidence.cleanup_error, cleanup_error)
                if expected is cleanup_error:
                    self.assertIs(evidence.previous_cause, previous_cause)
                self.assertIs(owner._initialization_orchestrator, orchestrator)
                if registration:
                    self.assertEqual(registered, [(owner.host_key, owner)])
                    with application._HOSTS_LOCK:
                        self.assertIsNone(application._HOSTS.get(owner.host_key))
                self.assert_retained_and_blocks(directory, owner)
            finally:
                for entry in opened:
                    self.release_fixture(entry)
            self.reopen_and_close(state)

    def test_close_failure_retains_owner_and_original_error(self):
        self.run_close_failure(RuntimeError('fixture close failure'))

    def test_close_interrupt_has_priority_and_preserves_prior_cause(self):
        self.run_close_failure(KeyboardInterrupt('fixture close interrupt'))

    def test_registration_commit_then_failure_with_close_failure_withdraws_route(self):
        self.run_close_failure(RuntimeError('fixture close failure'), registration=True)

    def test_unknown_open_retains_owner_and_lock(self):
        with self.state_directory() as state:
            directory = state['path']; original = RuntimeError('fixture open failure before opening'); entries = []
            def fail_before_open(*args, **kwargs):
                self.capture_owner(directory, entries, real_open_started=False)
                raise original
            try:
                with patch.object(application.Orchestrator, 'open_sqlite', side_effect=fail_before_open):
                    with self.assertRaises(RuntimeError) as caught:
                        AgentApp(self.spec(), state_dir=directory, adapter=object())
                self.assertIs(caught.exception, original); self.assertEqual(len(entries), 1)
                owner = entries[0]['owner']; evidence = caught.exception.__cause__
                self.assertIsInstance(evidence, application._InitializationCleanupError)
                self.assertIs(evidence.original_error, original)
                self.assertIsInstance(evidence.cleanup_error, RuntimeError)
                self.assertEqual(str(evidence.cleanup_error), 'orchestrator initialization cleanup is unconfirmed')
                self.assert_retained_and_blocks(directory, owner)
            finally:
                for entry in entries:
                    self.release_fixture(entry)
            self.reopen_and_close(state)


if __name__ == '__main__':
    unittest.main()
