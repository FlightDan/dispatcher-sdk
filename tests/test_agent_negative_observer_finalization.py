"""No-model checks for verifier observer-finalization failure priority."""

import tempfile
import json
import shutil
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts import verify_agent_groups_negatives_native as verifier

_REAL_APP_OWNERS = []


class _App:
    def __init__(self):
        self._closed = False
        self.close_calls = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False

    def close(self):
        self.close_calls += 1
        self._closed = True


class ObserverFinalizationTests(unittest.TestCase):
    def test_fallback_write_failure_with_real_app_exit_error(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec

        class NoModel:
            def execute(self, request, context):
                raise AssertionError('no model call is expected')

        for has_primary in (False, True):
            for fallback_interrupt in (False, True):
                with self.subTest(primary_interrupt=has_primary, fallback_interrupt=fallback_interrupt):
                    directory = Path(tempfile.mkdtemp(prefix='negative-observer-exit-'))
                    fixture = {'directory': directory}
                    _REAL_APP_OWNERS.append(fixture)
                    app = AgentApp(ApplicationSpec({'worker': {}}, defaults={
                        'runtime': {'model': 'synthetic/model'}}),
                        state_dir=directory / 'state', adapter=NoModel())
                    fixture['app'] = app
                    original_close = app.close
                    close_error = RuntimeError('private close error')
                    primary = KeyboardInterrupt('primary') if has_primary else None
                    primary_cause = ValueError('prior cause')
                    if primary is not None:
                        primary.__cause__ = primary_cause
                    finalization = RuntimeError('private observer error')
                    fallback = (KeyboardInterrupt('private fallback') if fallback_interrupt
                                else OSError('private fallback'))
                    fixture.update(close_error=close_error, primary=primary,
                                   finalization=finalization, fallback=fallback)

                    def close_then_fail(*args, **kwargs):
                        original_close(*args, **kwargs)
                        raise close_error

                    def finalize():
                        self.assertTrue(app._closed)
                        raise finalization

                    real_write = verifier.write
                    def write(path, value):
                        if path.name == 'observer-finalization-failure.json':
                            raise fallback
                        return real_write(path, value)

                    facts = {}
                    observer = SimpleNamespace(finalize_observer=finalize,
                        observer_after_shutdown=None, case_facts=facts,
                        evidence_failed=False, entries=[], exceptions=[])
                    fixture['observer'] = observer
                    caught = None
                    try:
                        with patch.object(app, 'close', side_effect=close_then_fail), \
                                patch.object(verifier, 'write', side_effect=write):
                            try:
                                with verifier.capture_app(app, directory, observer):
                                    if primary is not None:
                                        raise primary
                            except BaseException as error:
                                caught = error
                        self.assertTrue(app._closed)
                        self.assertTrue(observer.evidence_failed)
                        self.assertFalse(facts['observer_after_shutdown']['quiescent'])
                        self.assertEqual(facts['observer_after_shutdown']['exception_type'], 'RuntimeError')
                        self.assertIs(observer.observer_finalization_error, finalization)
                        self.assertIs(observer.observer_failure_evidence_error, fallback)
                        self.assertFalse((directory / 'observer-finalization-failure.json').exists())
                        active = observer.observer_primary_error
                        if has_primary:
                            self.assertIs(active, primary)
                            self.assertIs(caught, primary)
                            self.assertIs(primary.__cause__.body_error, primary)
                            self.assertIs(primary.__cause__.close_error, close_error)
                            self.assertIs(primary.__cause__.previous_cause, primary_cause)
                        else:
                            self.assertIsInstance(active, verifier.CaseFailure)
                            self.assertIs(active.__cause__, close_error)
                            self.assertIs(caught, fallback if fallback_interrupt else active)
                            self.assertTrue((directory / 'close-failure.json').exists())
                    finally:
                        if app._closed:
                            shutil.rmtree(directory)
                            _REAL_APP_OWNERS.remove(fixture)

    def test_real_agent_app_closes_before_observer_and_writes_evidence(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec

        class NoModel:
            def execute(self, request, context):
                raise AssertionError('no model call is expected')

        directory = Path(tempfile.mkdtemp(prefix='negative-observer-app-'))
        fixture = {'directory': directory}
        _REAL_APP_OWNERS.append(fixture)
        app = AgentApp(ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'synthetic/model'}}), state_dir=directory / 'state', adapter=NoModel())
        fixture['app'] = app
        facts = {}
        def finalize():
            self.assertTrue(app._closed)
            return {'quiescent': True, 'write_failures': []}
        observer = SimpleNamespace(finalize_observer=finalize, observer_after_shutdown=None,
                                   case_facts=facts, evidence_failed=False, entries=[], exceptions=[])
        fixture['observer'] = observer
        with verifier.capture_app(app, directory, observer):
            self.assertFalse(app._closed)
        self.assertTrue(app._closed)
        self.assertEqual(json.loads((directory / 'observer-after-shutdown.json').read_text()),
                         {'quiescent': True, 'write_failures': []})
        shutil.rmtree(directory)
        _REAL_APP_OWNERS.remove(fixture)

    def _run(self, primary, finalization, write_error=None):
        app = _App()
        facts = {}
        observer = SimpleNamespace(finalize_observer=None, observer_after_shutdown=None,
                                   observer_primary_error=None, observer_finalization_error=None,
                                   case_facts=facts, evidence_failed=False, entries=[], exceptions=[])

        def finalize():
            if finalization is not None:
                raise finalization
            return {'quiescent': True, 'write_failures': []}

        observer.finalize_observer = finalize
        caught = None
        real_write = verifier.write
        def write(path, value):
            if path.name == 'observer-after-shutdown.json' and write_error is not None:
                raise write_error
            return real_write(path, value)

        with tempfile.TemporaryDirectory() as directory, patch.object(verifier, 'write', side_effect=write):
            try:
                with verifier.capture_app(app, Path(directory), observer):
                    if primary is not None:
                        raise primary
            except BaseException as error:
                caught = error
            evidence = Path(directory) / 'observer-finalization-failure.json'
            observer.persisted_failure = json.loads(evidence.read_text()) if evidence.exists() else None
            normal = Path(directory) / 'observer-after-shutdown.json'
            observer.persisted_normal = json.loads(normal.read_text()) if normal.exists() else None
        self.assertEqual(app.close_calls, 1)
        self.assertTrue(app._closed)
        return observer, facts, caught

    def test_success(self):
        observer, facts, caught = self._run(None, None)
        self.assertIsNone(caught)
        self.assertFalse(observer.evidence_failed)
        self.assertTrue(facts['observer_after_shutdown']['quiescent'])
        self.assertEqual(observer.persisted_normal, facts['observer_after_shutdown'])

    def test_observer_interrupt_with_success_or_ordinary_primary(self):
        for primary in (None, RuntimeError('primary')):
            with self.subTest(primary=type(primary).__name__):
                interrupt = KeyboardInterrupt('observer')
                prior_cause = ValueError('observer prior cause')
                interrupt.__cause__ = prior_cause
                observer, facts, caught = self._run(primary, interrupt)
                self.assertIs(caught, interrupt)
                self.assertIs(interrupt.__cause__, prior_cause)
                self.assertIs(observer.observer_finalization_error, interrupt)
                if primary is None:
                    self.assertIsNone(observer.observer_primary_error)
                else:
                    self.assertIsInstance(observer.observer_primary_error, verifier.CaseFailure)
                    self.assertIs(observer.observer_primary_error.__cause__, primary)
                self.assertTrue(observer.evidence_failed)
                self.assertFalse(facts['observer_after_shutdown']['quiescent'])
                self.assertEqual(observer.persisted_failure, facts['observer_after_shutdown'])
                self.assertEqual(observer.persisted_failure['exception_type'], 'KeyboardInterrupt')

    def test_existing_interrupt_keeps_priority_and_cause(self):
        for finalization in (RuntimeError('observer'), KeyboardInterrupt('observer')):
            with self.subTest(finalization=type(finalization).__name__):
                primary = KeyboardInterrupt('primary')
                prior_cause = ValueError('primary prior cause')
                primary.__cause__ = prior_cause
                observer, facts, caught = self._run(primary, finalization)
                self.assertIs(caught, primary)
                self.assertIs(primary.__cause__, prior_cause)
                self.assertIs(observer.observer_primary_error, primary)
                self.assertIs(observer.observer_finalization_error, finalization)
                self.assertTrue(observer.evidence_failed)
                self.assertFalse(facts['observer_after_shutdown']['quiescent'])
                self.assertEqual(observer.persisted_failure, facts['observer_after_shutdown'])

    def test_ordinary_finalization_failure_is_fail_closed(self):
        for primary in (None, RuntimeError('primary')):
            with self.subTest(primary=type(primary).__name__):
                finalization = RuntimeError('observer')
                observer, facts, caught = self._run(primary, finalization)
                self.assertTrue(observer.evidence_failed)
                self.assertEqual(facts['observer_after_shutdown'],
                                 {'quiescent': False, 'finalization_failed': True,
                                  'failure_stage': 'observer_finalization', 'exception_type': 'RuntimeError'})
                self.assertEqual(observer.persisted_failure, facts['observer_after_shutdown'])
                self.assertIs(observer.observer_finalization_error, finalization)
                if primary is None:
                    self.assertIsNone(caught)
                else:
                    self.assertIsInstance(caught, verifier.CaseFailure)
                    self.assertIs(caught.__cause__, primary)
                    self.assertIs(observer.observer_primary_error, caught)

    def test_observer_evidence_write_failure_is_recorded_separately(self):
        for failure in (OSError('private details'), KeyboardInterrupt('private details')):
            with self.subTest(failure=type(failure).__name__):
                observer, facts, caught = self._run(None, None, write_error=failure)
                self.assertIs(observer.observer_finalization_error, failure)
                self.assertEqual(observer.persisted_failure, {
                    'quiescent': False, 'finalization_failed': True,
                    'failure_stage': 'observer_evidence_write',
                    'exception_type': type(failure).__name__,
                })
                self.assertNotIn('private details', json.dumps(observer.persisted_failure))
                self.assertEqual(facts['observer_after_shutdown'], observer.persisted_failure)
                if isinstance(failure, Exception):
                    self.assertIsNone(caught)
                else:
                    self.assertIs(caught, failure)


if __name__ == '__main__':
    unittest.main()
