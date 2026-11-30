"""Exercise actual Agent SQLite commits while host failure and stop race them."""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec


_RETAINED = []


class _CleanupEvidence(RuntimeError):
    def __init__(self, primary, errors):
        super().__init__('fixture cleanup is unconfirmed')
        self.primary, self.errors = primary, tuple(errors)


class _Adapter:
    def execute(self, request, context):
        raise AssertionError('adapter execution is not authorized in this fixture')


class CommitBoundaryTests(unittest.TestCase):
    def _fixture(self, trigger, directory=None):
        directory = directory or tempfile.mkdtemp(prefix='agent-commit-boundary-')
        fixture = {'directory': directory, 'threads': [], 'release': threading.Event(),
                   'fail': threading.Event(), 'failing': threading.Event(),
                   'waiting': threading.Event()}
        _RETAINED.append(fixture)
        policy = {'mode': 'schedule', 'interval_seconds': 3600} if trigger else {'mode': 'call'}
        spec = ApplicationSpec({'worker': {'trigger': policy}}, defaults={
            'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60}})
        app = AgentApp(spec, state_dir=directory, adapter=_Adapter())
        fixture['app'] = app
        return fixture, app

    def _thread(self, fixture, target):
        result = []
        def run():
            try:
                result.append(('return', target()))
            except BaseException as error:
                result.append(('error', error))
        thread = threading.Thread(target=run, daemon=True)
        fixture['threads'].append((thread, result))
        thread.start()
        return thread, result

    def _dispose(self, fixture):
        primary = sys.exc_info()[1]
        fixture['release'].set()
        errors = []
        for thread, result in fixture['threads']:
            try:
                if thread.ident is None:
                    raise RuntimeError('fixture thread start is unconfirmed')
                thread.join(6)
                if thread.is_alive():
                    raise TimeoutError('fixture thread cleanup is unconfirmed')
                errors.extend(value for kind, value in result
                              if kind == 'error' and not isinstance(value, Exception))
            except BaseException as error:
                errors.append(error)
        app = fixture.get('app')
        if app is not None and not errors:
            try:
                thread, result = self._thread(fixture, lambda: app.close(timeout=5))
                thread.join(6)
                if thread.is_alive():
                    raise TimeoutError('application cleanup is unconfirmed')
                if not result or result[0][0] == 'error':
                    raise result[0][1] if result else RuntimeError('missing close outcome')
                if not app._closed:
                    raise RuntimeError('application close returned without confirmed closure')
            except BaseException as error:
                errors.append(error)
        if not errors and app is not None:
            try:
                shutil.rmtree(fixture['directory'])
                _RETAINED.remove(fixture)
            except BaseException as error:
                errors.append(error)
        if errors:
            fixture['cleanup_errors'] = errors
            interrupt = next((error for error in errors if not isinstance(error, Exception)), None)
            if interrupt is not None and (primary is None or isinstance(primary, Exception)):
                raise interrupt from _CleanupEvidence(primary, errors)
            if primary is not None:
                raise primary.with_traceback(primary.__traceback__) from _CleanupEvidence(primary, errors)
            raise errors[0]

    def _setup(self, fixture, app, trigger):
        host = app.host.runtime_host
        original_wait = host._wait
        def wait_then_fail(*args, **kwargs):
            fixture['waiting'].set()
            while not host._stop_event.wait(.01):
                if fixture['fail'].is_set():
                    fixture['failing'].set()
                    raise SystemExit('injected coordinator failure')
            return original_wait(*args, **kwargs)
        if trigger:
            app.pause_triggers()
            app.config_version, app._prompt_sources = app._capture_version(app.spec)
            with app.store.transaction() as db:
                app.triggers.install_epoch(db, 'worker', app.config_version,
                    app.spec.agent('worker').to_dict()['trigger'], now=time.time() - 7200)
            app._activate_triggers()
        return patch.object(host, '_wait', side_effect=wait_then_fail)

    def _admission(self, app, trigger):
        if not trigger:
            return lambda: app.worker({'text': 'exact input'}, request_id='commit-boundary-request'), None
        target = app._active_triggers['worker']
        with app.store.transaction() as db:
            slot = app.triggers.due(db, 'worker', target['epoch'])
        self.assertIsNotNone(slot)
        source = str(slot)
        payload = {'trigger': {'mode': 'schedule', 'scheduled_at': slot, 'interval_seconds': 3600}}
        def accept():
            with app._lock:
                return app._accept_trigger('worker', target, source, payload, slot=slot)
        return accept, (target['epoch'], source, slot, payload)

    def _commit_hook(self, fixture, app, trigger_info, *, fail_commit=False, fail_after_commit=False):
        entered = threading.Event()
        captured = []
        original_connect = sqlite3.connect
        admission_thread = [None]
        class Connection(sqlite3.Connection):
            def commit(self):
                if threading.current_thread() is admission_thread[0] and not captured:
                    if trigger_info:
                        epoch, source, _, _ = trigger_info
                        binding = self.execute('SELECT * FROM agent_trigger_occurrences WHERE role=? AND epoch=? AND source_id=?',
                                               ('worker', epoch, source)).fetchone()
                        row = None if binding is None else self.execute(
                            'SELECT * FROM agent_requests WHERE request_id=?', (binding['request_id'],)).fetchone()
                    else:
                        binding = None
                        row = self.execute('SELECT * FROM agent_requests WHERE request_id=?',
                                           ('commit-boundary-request',)).fetchone()
                    if row is not None:
                        captured.append((dict(row), None if binding is None else dict(binding)))
                        entered.set()
                        if not fixture['release'].wait(10):
                            raise TimeoutError('commit gate was not released')
                        if fail_commit:
                            raise sqlite3.OperationalError('injected commit failure')
                        if fail_after_commit:
                            super().commit()
                            raise sqlite3.OperationalError('injected error after commit')
                return super().commit()
        def connect(*args, **kwargs):
            if threading.current_thread() is admission_thread[0] and str(args[0]) == str(app.store.path):
                kwargs['factory'] = Connection
            return original_connect(*args, **kwargs)
        return patch('dispatcher_sdk.agents.store.sqlite3.connect', side_effect=connect), admission_thread, entered, captured

    def _committed(self, app, snapshot, trigger_info):
        request, binding = snapshot
        row = app.store.by_request(request['request_id'])
        self.assertIsNotNone(row)
        self.assertEqual((row['request_id'], row['invocation_id'], row['run_id']),
                         (request['request_id'], request['invocation_id'], request['run_id']))
        self.assertEqual(row['input'], json.loads(request['input']))
        if trigger_info:
            epoch, source, slot, payload = trigger_info
            with app.store.transaction() as db:
                persisted = db.execute('SELECT * FROM agent_trigger_occurrences WHERE role=? AND epoch=? AND source_id=?',
                                       ('worker', epoch, source)).fetchone()
            self.assertEqual(dict(persisted), binding)
            self.assertEqual((binding['request_id'], binding['invocation_id'], binding['run_id'], binding['slot']),
                             (request['request_id'], request['invocation_id'], request['run_id'], slot))
            self.assertEqual(json.loads(binding['payload']), payload)

    def test_failure_racing_commit_preserves_exact_accepted_identity_and_trigger(self):
        for trigger in (False, True):
            with self.subTest(trigger=trigger):
                fixture, app = self._fixture(trigger)
                try:
                    with self._setup(fixture, app, trigger):
                        app.start()
                        self.assertTrue(fixture['waiting'].wait(3))
                        admit, info = self._admission(app, trigger)
                        hook, owner, entered, captured = self._commit_hook(fixture, app, info)
                        with hook:
                            def run():
                                owner[0] = threading.current_thread()
                                return admit()
                            thread, outcome = self._thread(fixture, run)
                            self.assertTrue(entered.wait(5))
                            fixture['fail'].set()
                            self.assertTrue(fixture['failing'].wait(3))
                            host = app.host.runtime_host
                            deadline = time.monotonic() + 5
                            pending = False
                            while time.monotonic() < deadline:
                                with host._lock:
                                    pending = host._root_failure_pending
                                    state = host._state
                                if pending:
                                    break
                                threading.Event().wait(.01)
                            self.assertTrue(pending, 'host did not observe failure while commit was held')
                            self.assertEqual(state, 'stopping')
                            self.assertEqual(host.health().state, 'stopping')
                            fixture['release'].set()
                            thread.join(6)
                            self.assertFalse(thread.is_alive())
                            self.assertEqual(len(outcome), 1)
                            deadline = time.monotonic() + 5
                            while app.host.runtime_host.health().state != 'failed' and time.monotonic() < deadline:
                                threading.Event().wait(.01)
                            self.assertEqual(app.host.runtime_host.health().state, 'failed')
                        self._committed(app, captured[0], info)
                finally:
                    self._dispose(fixture)

    def _unknown_commit_child(self, trigger, directory, after_commit):
        fixture, app = self._fixture(trigger, directory)
        with self._setup(fixture, app, trigger):
            app.start()
            self.assertTrue(fixture['waiting'].wait(3))
            admit, info = self._admission(app, trigger)
            hook, owner, entered, captured = self._commit_hook(
                fixture, app, info, fail_commit=not after_commit, fail_after_commit=after_commit)
            host = app.host.runtime_host
            with patch.object(host.runtime, 'close', wraps=host.runtime.close) as physical_close:
                with patch.object(app, '_submit', wraps=app._submit) as submit:
                    with hook:
                        def run():
                            owner[0] = threading.current_thread()
                            return admit()
                        thread, outcome = self._thread(fixture, run)
                        self.assertTrue(entered.wait(5))
                        fixture['release'].set()
                        thread.join(6)
                        self.assertFalse(thread.is_alive())
                        self.assertEqual(outcome[0][0], 'error')
                        self.assertIsInstance(outcome[0][1], sqlite3.OperationalError)
                    with host._lock:
                        self.assertTrue(host._root_commit_unknown)
                        self.assertTrue(host._root_commit_owners)
                    if after_commit:
                        self._committed(app, captured[0], info)
                    self.assertFalse(host.stop(timeout=.2))
                    if trigger and after_commit:
                        self.assertIsNone(admit())
                    else:
                        with self.assertRaises(RuntimeError):
                            admit()
                    self.assertEqual(submit.call_count, 0)
                    self.assertEqual(physical_close.call_count, 0)
                    if after_commit:
                        self._committed(app, captured[0], info)
                        with app.store.transaction() as db:
                            self.assertEqual(db.execute(
                                'SELECT count(*) FROM agent_requests WHERE invocation_id=? OR run_id=?',
                                (captured[0][0]['invocation_id'], captured[0][0]['run_id'])).fetchone()[0], 1)
                            if info:
                                self.assertEqual(db.execute(
                                    'SELECT count(*) FROM agent_trigger_occurrences WHERE role=? AND epoch=? AND source_id=?',
                                    ('worker', info[0], info[1])).fetchone()[0], 1)
                    with host._lock:
                        self.assertTrue(host._root_commit_unknown)
                        self.assertTrue(host._root_commit_owners)
                    self.assertFalse(host._root_commits_settled.is_set())
                    return {'request': captured[0][0], 'trigger': captured[0][1]}

    def test_unknown_commit_result_retains_owner_and_prevents_replay_and_close(self):
        for trigger, after_commit in ((False, False), (True, False), (False, True), (True, True)):
            with self.subTest(trigger=trigger, after_commit=after_commit):
                directory = tempfile.mkdtemp(prefix='agent-unknown-commit-evidence-')
                # The child deliberately retains an unresolved commit owner.
                # Keep its directory and evidence even after the child exits.
                result = subprocess.run([sys.executable, __file__, '--unknown-commit-child',
                                         directory, str(int(trigger)), str(int(after_commit))],
                                        capture_output=True, text=True, timeout=25)
                self.assertEqual(result.returncode, 0, (directory, result.stdout, result.stderr))
                with open(os.path.join(directory, 'commit-evidence.json'), encoding='utf-8') as evidence:
                    facts = json.load(evidence)
                self.assertTrue(facts['ok'], (directory, facts))
                self.assertEqual(facts['captured']['request']['agent'], 'worker')
                if trigger:
                    self.assertIsNotNone(facts['captured']['trigger'])

    def test_runtime_host_stop_is_bounded_during_blocked_commit(self):
        fixture, app = self._fixture(False)
        try:
            with self._setup(fixture, app, False):
                app.start()
                self.assertTrue(fixture['waiting'].wait(3))
                admit, info = self._admission(app, False)
                hook, owner, entered, captured = self._commit_hook(fixture, app, info)
                with hook, patch.object(app.host.runtime_host.runtime, 'close',
                                        wraps=app.host.runtime_host.runtime.close) as physical_close:
                    def run():
                        owner[0] = threading.current_thread()
                        return admit()
                    thread, _ = self._thread(fixture, run)
                    self.assertTrue(entered.wait(5))
                    started = time.monotonic()
                    stop_thread, stop = self._thread(fixture, lambda: app.host.runtime_host.stop(timeout=.2))
                    stop_thread.join(2)
                    elapsed = time.monotonic() - started
                    self.assertFalse(stop_thread.is_alive(), 'stop exceeded its bounded wait')
                    self.assertLess(elapsed, 2)
                    self.assertEqual(stop, [('return', False)])
                    self.assertEqual(physical_close.call_count, 0)
                    fixture['release'].set()
                    thread.join(6)
                    self.assertFalse(thread.is_alive())
                self._committed(app, captured[0], info)
        finally:
            self._dispose(fixture)


if __name__ == '__main__' and len(sys.argv) == 5 and sys.argv[1] == '--unknown-commit-child':
    evidence_directory = sys.argv[2]
    evidence_path = os.path.join(evidence_directory, 'commit-evidence.json')
    try:
        case = CommitBoundaryTests()
        captured = case._unknown_commit_child(bool(int(sys.argv[3])), evidence_directory,
                                              bool(int(sys.argv[4])))
        evidence = {'ok': True, 'captured': captured}
        exit_code = 0
    except BaseException:
        evidence = {'ok': False, 'traceback': traceback.format_exc()}
        exit_code = 1
    try:
        with open(evidence_path, 'w', encoding='utf-8') as stream:
            json.dump(evidence, stream, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        # This process intentionally owns an unresolved, non-daemon shutdown
        # thread. Preserve its SQLite files; do not pretend teardown succeeded.
        os._exit(exit_code)
