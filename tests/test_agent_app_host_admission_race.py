"""Durable admission is ordered against published host failure."""

import shutil
import sys
import tempfile
import threading
import time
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
        raise AssertionError('this fixture does not authorize adapter execution')


class HostAdmissionRaceTests(unittest.TestCase):
    def _fixture(self, *, scheduled=False):
        directory = tempfile.mkdtemp(prefix='host-admission-race-')
        fixture = {'directory': directory, 'threads': [], 'release': threading.Event(),
                   'fail_host': threading.Event(), 'wait_entered': threading.Event()}
        _RETAINED.append(fixture)
        trigger = {'mode': 'schedule', 'interval_seconds': 3600} if scheduled else {'mode': 'call'}
        spec = ApplicationSpec({'worker': {'trigger': trigger}},
            defaults={'runtime': {'model': 'synthetic/model'}, 'budget': {'seconds': 60}})
        app = AgentApp(spec, state_dir=directory, adapter=_Adapter())
        fixture['app'] = app
        return fixture, app

    def _thread(self, fixture, target):
        outcome = []
        def run():
            try:
                outcome.append(('return', target()))
            except BaseException as error:
                outcome.append(('error', error))
        thread = threading.Thread(target=run, daemon=True)
        fixture['threads'].append((thread, outcome))
        thread.start()
        return thread, outcome

    def _dispose(self, fixture):
        primary = sys.exc_info()[1]
        errors = []
        fixture['primary'] = primary
        fixture['release'].set()
        fixture['fail_host'].set()
        for thread, outcome in fixture['threads']:
            try:
                if thread.ident is None:
                    raise RuntimeError('fixture thread start is unconfirmed')
                thread.join(5)
                if thread.is_alive():
                    raise TimeoutError('fixture owner remains active')
                errors.extend(value for kind, value in outcome
                              if kind == 'error' and not isinstance(value, Exception))
            except BaseException as error:
                errors.append(error)
        app = fixture.get('app')
        if app is not None and not errors:
            try:
                thread, outcome = self._thread(fixture, lambda: app.close(timeout=5))
                thread.join(6)
                if thread.is_alive():
                    errors.append(TimeoutError('application cleanup remains active'))
                elif not outcome or outcome[0][0] == 'error':
                    errors.append(outcome[0][1] if outcome else RuntimeError('cleanup has no outcome'))
            except BaseException as error:
                errors.append(error)
        if not errors and app is not None and app._closed:
            try:
                shutil.rmtree(fixture['directory'])
                _RETAINED.remove(fixture)
            except BaseException as error:
                errors.append(error)
        fixture['cleanup_errors'] = tuple(errors)
        interrupt = next((error for error in errors if not isinstance(error, Exception)), None)
        if interrupt is not None and (primary is None or isinstance(primary, Exception)):
            raise interrupt from _CleanupEvidence(primary, errors)
        if primary is not None and errors:
            raise primary.with_traceback(primary.__traceback__) from _CleanupEvidence(primary, errors)
        if primary is None and errors:
            raise errors[0]

    def _published_failure(self, fixture, app):
        fixture['fail_host'].set()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if app.host.runtime_host.health().state == 'failed':
                return
            threading.Event().wait(.01)
        self.fail('coordinator did not publish its failure')

    def _race(self, *, trigger):
        fixture, app = self._fixture(scheduled=trigger)
        host = app.host.runtime_host
        failure = SystemExit('injected coordinator failure')
        original_wait = host._wait
        def wait_then_fail(*args, **kwargs):
            fixture['wait_entered'].set()
            if not fixture['fail_host'].wait(5):
                return original_wait(*args, **kwargs)
            raise failure

        try:
            with patch.object(host, '_wait', side_effect=wait_then_fail):
                if trigger:
                    # Install an actually due epoch but pause automatic pumping;
                    # the test invokes the same admission path explicitly.
                    app.pause_triggers()
                    app.config_version, app._prompt_sources = app._capture_version(app.spec)
                    with app.store.transaction() as db:
                        app.triggers.install_epoch(db, 'worker', app.config_version,
                            app.spec.agent('worker').to_dict()['trigger'], now=time.time() - 7200)
                    app._activate_triggers()
                app.start()
                self.assertTrue(fixture['wait_entered'].wait(3))
                before_accept = threading.Event()
                if trigger:
                    target = app._active_triggers['worker']
                    with app.store.transaction() as db:
                        slot = app.triggers.due(db, 'worker', target['epoch'])
                    self.assertIsNotNone(slot)
                    source_id = str(slot)
                    lookup = app.triggers.lookup
                    def blocked_lookup(*args, **kwargs):
                        result = lookup(*args, **kwargs)
                        before_accept.set()
                        if not fixture['release'].wait(5):
                            raise TimeoutError('trigger admission was not released')
                        return result
                    def admit():
                        with app._lock:
                            return app._accept_trigger('worker', target, source_id,
                                {'trigger': {'mode': 'schedule', 'scheduled_at': slot,
                                             'interval_seconds': 3600}}, slot=slot)
                    blocker = patch.object(app.triggers, 'lookup', side_effect=blocked_lookup)
                else:
                    activate = app._activate_triggers
                    def blocked_activation():
                        activate()
                        before_accept.set()
                        if not fixture['release'].wait(5):
                            raise TimeoutError('invocation admission was not released')
                    def admit():
                        return app.worker('input', request_id='host-failure-race')
                    blocker = patch.object(app, '_activate_triggers', side_effect=blocked_activation)
                with blocker:
                    thread, outcome = self._thread(fixture, admit)
                    self.assertTrue(before_accept.wait(3))
                    self._published_failure(fixture, app)
                    fixture['release'].set()
                    thread.join(5)
                    self.assertFalse(thread.is_alive())
                    self.assertEqual(len(outcome), 1)
                    self.assertEqual(outcome[0][0], 'error')
                    self.assertIsInstance(outcome[0][1], RuntimeError)
                if trigger:
                    with app.store.transaction() as db:
                        rows = db.execute('SELECT * FROM agent_trigger_occurrences WHERE source_id=?',
                                          (source_id,)).fetchall()
                    self.assertEqual(rows, [])
                else:
                    self.assertIsNone(app.store.by_request('host-failure-race'))
        finally:
            self._dispose(fixture)

    def test_invoke_does_not_commit_after_published_failure(self):
        self._race(trigger=False)

    def test_trigger_does_not_commit_after_published_failure(self):
        self._race(trigger=True)

    def test_commit_before_failure_remains_a_valid_durable_acceptance(self):
        fixture, app = self._fixture()
        host = app.host.runtime_host
        failure = SystemExit('injected coordinator failure')
        original_wait = host._wait
        def wait_then_fail(*args, **kwargs):
            fixture['wait_entered'].set()
            if not fixture['fail_host'].wait(5):
                return original_wait(*args, **kwargs)
            raise failure
        try:
            with patch.object(host, '_wait', side_effect=wait_then_fail):
                app.start()
                self.assertTrue(fixture['wait_entered'].wait(3))
                invocation = app.worker('input', request_id='accepted-before-failure')
                row = app.store.by_request('accepted-before-failure')
                self.assertIsNotNone(row)
                self.assertEqual(row['invocation_id'], invocation.invocation_id)
                identity = (row['invocation_id'], row['run_id'])
                self._published_failure(fixture, app)
                row = app.store.by_request('accepted-before-failure')
                self.assertEqual((row['invocation_id'], row['run_id']), identity)
        finally:
            self._dispose(fixture)

    def test_start_activates_trigger_before_host_start(self):
        fixture, app = self._fixture(scheduled=True)
        try:
            start = app.host.start
            def check_then_start():
                self.assertIn('worker', app._active_triggers)
                self.assertFalse(app._started)
                return start()
            with patch.object(app.host, 'start', side_effect=check_then_start) as called:
                app.start()
                self.assertEqual(called.call_count, 1)
        finally:
            self._dispose(fixture)
