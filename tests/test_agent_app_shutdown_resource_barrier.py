"""Application shutdown observes cooperative adapter-owned cleanup."""
import shutil
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.application import _InvocationContext
from dispatcher_sdk.orchestrator.host import OrchestratorHostTimeoutError


_RETAINED = []


class _CleanupEvidence(RuntimeError):
    def __init__(self, primary, errors):
        super().__init__('application fixture cleanup is unconfirmed')
        self.primary, self.errors = primary, tuple(errors)


class _Resource:
    """No close has been attempted before registration in these tests."""
    def __init__(self):
        self.lock = threading.Lock()
        self.entered = threading.Event()
        self.release = threading.Event()
        self.done = threading.Event()
        self.calls = 0
        self.owners = []

    @property
    def cleanup_complete(self):
        return self.done.is_set()

    def close(self):
        with self.lock:
            if self.done.is_set():
                return
            self.calls += 1
            self.owners.append(threading.current_thread())
            self.entered.set()
        if not self.release.wait(10):
            raise TimeoutError('resource fixture was not released')
        self.done.set()

    def settle_unstarted_fixture(self):
        # This synthetic object owns no external resource. This fallback is
        # used only if the implementation never started its close at all.
        with self.lock:
            if self.calls == 0:
                self.done.set()


class AgentAppShutdownBarrierTests(unittest.TestCase):
    def _app(self):
        directory = tempfile.mkdtemp(prefix='agent-barrier-test-')
        fixture = {'directory': directory, 'threads': [], 'errors': []}
        _RETAINED.append(fixture)
        spec = ApplicationSpec({'worker': {}}, defaults={'runtime': {'model': 'local/model'}})
        app = AgentApp(spec, state_dir=directory)
        fixture['app'] = app
        return fixture, app

    def _close_thread(self, fixture, app, timeout, *, expected_timeout=False):
        outcome = []
        def run():
            try:
                app.close(timeout=timeout)
            except BaseException as error:
                outcome.append(error)
        thread = threading.Thread(target=run, daemon=True)
        fixture['threads'].append((thread, outcome, expected_timeout))
        thread.start()
        return thread, outcome

    def _dispose(self, fixture, app, resource=None):
        primary = sys.exc_info()[1]
        errors = fixture['errors']
        fixture['primary'] = primary
        if resource is not None:
            resource.release.set()
            resource.settle_unstarted_fixture()
        for thread, outcome, expected_timeout in fixture['threads']:
            try:
                if thread.ident is None:
                    raise RuntimeError('close thread start is unconfirmed')
                thread.join(4)
                if thread.is_alive():
                    raise TimeoutError('application close remains active')
                for error in outcome:
                    if not (expected_timeout
                            and type(error) is OrchestratorHostTimeoutError
                            and error.report.status == 'timed_out'):
                        errors.append(error)
            except BaseException as error:
                errors.append(error)
        if not errors and not app._closed:
            try:
                thread, outcome = self._close_thread(fixture, app, 3)
                thread.join(4)
                if thread.is_alive():
                    raise TimeoutError('fixture application close remains active')
                if outcome:
                    raise outcome[0]
            except BaseException as error:
                errors.append(error)
        if not errors and app._closed:
            try:
                shutil.rmtree(fixture['directory'])
                _RETAINED.remove(fixture)
            except BaseException as error:
                errors.append(error)
        interrupt = next((error for error in errors if not isinstance(error, Exception)), None)
        if interrupt is not None and (primary is None or isinstance(primary, Exception)):
            raise interrupt from _CleanupEvidence(primary, errors)
        if primary is None and errors:
            raise errors[0]

    def test_registered_resource_cleanup_remains_adapter_owned(self):
        fixture, app = self._app()
        resource = _Resource()
        fixture['resource'] = resource
        context = _InvocationContext(app, {}, object())
        fixture['context'] = context
        try:
            context.register_resource(resource)
            closer, outcome = self._close_thread(fixture, app, .5, expected_timeout=True)
            closer.join(2)
            self.assertFalse(closer.is_alive())
            self.assertEqual(len(outcome), 1)
            self.assertIs(type(outcome[0]), OrchestratorHostTimeoutError)
            self.assertEqual(outcome[0].report.status, 'timed_out')
            self.assertTrue(app._closing.is_set())
            self.assertFalse(app._closed)
            self.assertEqual(resource.calls, 0)
            self.assertFalse(resource.entered.is_set())
            with patch.object(app.store, 'accept', side_effect=AssertionError('unexpected admission')) as accept:
                with self.assertRaises(RuntimeError):
                    app.worker('input')
                accept.assert_not_called()
            closer2, outcome2 = self._close_thread(fixture, app, .2, expected_timeout=True)
            closer2.join(2)
            self.assertFalse(closer2.is_alive())
            self.assertEqual(len(outcome2), 1)
            self.assertIs(type(outcome2[0]), OrchestratorHostTimeoutError)
            self.assertEqual(outcome2[0].report.status, 'timed_out')
            self.assertEqual(resource.calls, 0)
            self.assertFalse(resource.cleanup_complete)

            adapter_outcome = []
            def adapter_cleanup():
                try:
                    resource.close()
                except BaseException as error:
                    adapter_outcome.append(error)
            adapter = threading.Thread(target=adapter_cleanup, daemon=True)
            fixture['threads'].append((adapter, adapter_outcome, False))
            adapter.start()
            self.assertTrue(resource.entered.wait(2), 'adapter cleanup did not start')
            resource.release.set()
            adapter.join(2)
            self.assertFalse(adapter.is_alive())
            self.assertEqual(adapter_outcome, [])
            self.assertTrue(resource.cleanup_complete)
            self.assertEqual(resource.calls, 1)
            self.assertEqual(resource.owners, [adapter])

            closer3, outcome3 = self._close_thread(fixture, app, 3)
            closer3.join(4)
            self.assertFalse(closer3.is_alive())
            self.assertEqual(outcome3, [])
            self.assertTrue(app._closed)
            self.assertEqual(resource.calls, 1)
        finally:
            self._dispose(fixture, app, resource)

    def test_failed_host_start_fences_next_admission_synchronously(self):
        fixture, app = self._app()
        failure = RuntimeError('synthetic host startup failure')
        try:
            with patch.object(app.host, 'start', side_effect=[failure, None]) as start, \
                 patch.object(app.store, 'accept', side_effect=AssertionError('unexpected admission')) as accept:
                with self.assertRaises(RuntimeError) as caught:
                    app.start()
                self.assertIs(caught.exception, failure)
                fenced = app._closing.is_set()
                try:
                    app.worker('input')
                except BaseException as error:
                    admission_error = error
                else:
                    admission_error = None
                self.assertTrue(fenced, 'startup failure did not synchronously fence admission')
                self.assertIsInstance(admission_error, RuntimeError)
                self.assertEqual(start.call_count, 1)
                accept.assert_not_called()
        finally:
            self._dispose(fixture, app)

