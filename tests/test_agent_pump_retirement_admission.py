"""A pump defers maintenance while exact resource retirement owns its I/O."""
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents.application import _InvocationContext
from tests.test_agents_resource_ownership import identity

_RETAINED = []


class PumpRetirementAdmissionTests(unittest.TestCase):
    def test_pump_defers_without_releasing_capacity_during_durable_cleanup(self):
        directory = tempfile.TemporaryDirectory()
        app = AgentApp(ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'local/model'}}), state_dir=directory.name)
        owner = identity()
        context = _InvocationContext(app, {}, object())
        context._seal_workers()
        context._runtime_unwound = True
        app.resource_ownership.reserve(owner)
        app.admission.acquire(owner['invocation_id'], 'worker', session=owner['session'],
                              deadline=time.monotonic() + 1, active=lambda: True)
        app._local_resource_owners[owner['invocation_id']] = (owner, context)
        entered, release, pumped = threading.Event(), threading.Event(), threading.Event()
        outcomes, errors = [], []
        original = app.resource_ownership.release

        def durable_release(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test cleanup gate was not released')
            return original(*args, **kwargs)

        def retire():
            try:
                outcomes.append(app._release_local_resources(owner, context))
            except BaseException as error:
                errors.append(error)

        def pump():
            try:
                outcomes.append(app._pump())
            except BaseException as error:
                errors.append(error)
            finally:
                pumped.set()

        worker = threading.Thread(target=retire, daemon=True)
        caller = threading.Thread(target=pump, daemon=True)
        try:
            with patch.object(app.resource_ownership, 'release', side_effect=durable_release) as cleanup:
                worker.start()
                self.assertTrue(entered.wait(2))
                with patch.object(app.coordination, 'project_controls', wraps=app.coordination.project_controls) as controls:
                    caller.start()
                    self.assertTrue(pumped.wait(.5), 'pump waited behind durable resource cleanup')
                    caller.join(1)
                    self.assertFalse(caller.is_alive())
                    self.assertEqual(outcomes, [False])
                    controls.assert_not_called()
                    # A skipped pump must drop app admission and preserve the
                    # exact local/persisted reservation until cleanup confirms.
                    self.assertTrue(app._lock.acquire(timeout=.1))
                    app._lock.release()
                    self.assertIn(owner['invocation_id'], app._local_resource_owners)
                    self.assertTrue(app.resource_ownership.locally_reserved(owner))
                    with app.admission._condition:
                        self.assertIn(owner['invocation_id'], app.admission._entries)
                    release.set()
                    worker.join(2)
                    self.assertFalse(worker.is_alive())
                    self.assertEqual(errors, [])
                    self.assertEqual(outcomes, [False, True])
                    cleanup.assert_called_once()
                    self.assertNotIn(owner['invocation_id'], app._local_resource_owners)
                    self.assertFalse(app.resource_ownership.locally_reserved(owner))
                    with app.admission._condition:
                        self.assertNotIn(owner['invocation_id'], app.admission._entries)
                    app._pump()
                    controls.assert_called_once()
        finally:
            release.set()
            for thread in (worker, caller):
                if thread.ident is not None:
                    thread.join(3)
            if any(thread.is_alive() for thread in (worker, caller)):
                _RETAINED.append((directory, app, worker, caller, errors))
                raise RuntimeError('cleanup fixture retained with live producer')
            try:
                app.close(timeout=3)
            except BaseException:
                _RETAINED.append((directory, app, worker, caller, errors))
                raise
            directory.cleanup()

    def test_pump_releases_retirement_gate_on_base_exception(self):
        with tempfile.TemporaryDirectory() as directory, AgentApp(ApplicationSpec({'worker': {}},
                defaults={'runtime': {'model': 'local/model'}}), state_dir=directory) as app:
            error = KeyboardInterrupt('test-only pump interruption')
            with patch.object(app, '_pump_with_retirement_admitted', side_effect=error):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    app._pump()
                self.assertIs(caught.exception, error)
            acquired = []
            def observe():
                result = app._resource_retirement_lock.acquire(timeout=.1)
                acquired.append(result)
                if result:
                    app._resource_retirement_lock.release()
            observer = threading.Thread(target=observe)
            observer.start()
            observer.join(1)
            self.assertFalse(observer.is_alive())
            self.assertEqual(acquired, [True])
