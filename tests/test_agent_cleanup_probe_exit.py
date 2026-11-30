"""Probe failures retain safe evidence and the original exception identity."""
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location('cleanup_probe',
    Path(__file__).resolve().parents[1] / 'scripts/verify_agent_cleanup_unknown_native.py')
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class WorkerExitTests(unittest.TestCase):
    def test_return_observer_preserves_arguments_failure_and_cleanup(self):
        spec = importlib.util.spec_from_file_location('rework_probe',
            Path(__file__).resolve().parents[1] / 'scripts/verify_agent_rework_route_native.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        error, marker, seen = RuntimeError('private return input'), object(), []
        def fail(*args, **kwargs):
            seen.append((args, kwargs))
            raise error
        kernel = SimpleNamespace(_capture_owned_return=fail)
        with tempfile.TemporaryDirectory() as directory:
            with module.observe_return_failure(kernel, Path(directory)):
                with self.assertRaises(RuntimeError) as caught:
                    kernel._capture_owned_return(marker, _work_deadline=7)
                self.assertIs(caught.exception, error)
            self.assertIs(kernel._capture_owned_return, fail)
            self.assertEqual(seen, [((marker,), {'_work_deadline': 7})])
            paths = list(Path(directory).glob('return-failure-*.json'))
            self.assertEqual(len(paths), 1)
            self.assertNotIn('private return input', paths[0].read_text())
            facts = json.loads(paths[0].read_text())
            self.assertIsInstance(facts['original_work_seconds_remaining'], float)
            self.assertLess(facts['original_work_seconds_remaining'], 0)
            with module.observe_return_failure(kernel, Path(directory)):
                with self.assertRaises(RuntimeError):
                    kernel._capture_owned_return(marker)
            self.assertEqual(len(list(Path(directory).glob('return-failure-*.json'))), 2)
        with module.observe_return_failure(kernel, Path('/missing/evidence/parent')):
            with self.assertRaises(RuntimeError) as caught:
                kernel._capture_owned_return()
            self.assertIs(caught.exception, error)
        self.assertIs(kernel._capture_owned_return, fail)

    def test_owned_completion_observer_preserves_failure_and_restores_method(self):
        spec = importlib.util.spec_from_file_location('redelivery_probe',
            Path(__file__).resolve().parents[1] / 'scripts/verify_agent_dependency_redelivery_native.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        error = RuntimeError('private completion input')
        def fail(*args, **kwargs):
            raise error
        runtime = SimpleNamespace(_complete_live_owned_candidate=fail)
        with tempfile.TemporaryDirectory() as directory:
            with module.observe_completion_failure(runtime, Path(directory)):
                with self.assertRaises(RuntimeError) as caught:
                    runtime._complete_live_owned_candidate('owner', deadline=1)
                self.assertIs(caught.exception, error)
            self.assertIs(runtime._complete_live_owned_candidate, fail)
            paths = list(Path(directory).glob('completion-failure-*.json'))
            self.assertEqual(1, len(paths))
            self.assertNotIn('private completion input', paths[0].read_text())
        with module.observe_completion_failure(runtime, Path('/missing/evidence/parent')):
            with self.assertRaises(RuntimeError) as caught:
                runtime._complete_live_owned_candidate()
            self.assertIs(caught.exception, error)
        self.assertIs(runtime._complete_live_owned_candidate, fail)

    def test_original_exception_and_private_message(self):
        error = RuntimeError('private credential and session')
        def fail(args):
            raise error
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(state=directory, worker='recover')
            with self.assertRaises(RuntimeError) as caught:
                probe.observe_worker_exit(args, fail)
            self.assertIs(caught.exception, error)
            paths = list(Path(directory).glob('worker-exit-*.json'))
            self.assertEqual(1, len(paths))
            facts = json.loads(paths[0].read_text())
            self.assertEqual('recover', facts['mode'])
            self.assertEqual('RuntimeError', facts['failure_locations'][0]['type'])
            self.assertNotIn('private credential', paths[0].read_text())

    def test_evidence_failure_preserves_original_exception(self):
        error = ValueError('original')
        def fail(args):
            raise error
        with patch.object(probe, 'load', side_effect=OSError('write failed')):
            with self.assertRaises(ValueError) as caught:
                probe.observe_worker_exit(SimpleNamespace(state='/unused', worker='recover'), fail)
        self.assertIs(caught.exception, error)

    def test_success_does_not_create_failure_evidence(self):
        marker = object()
        with patch.object(probe, 'load') as load:
            self.assertIs(marker, probe.observe_worker_exit(None, lambda args: marker))
        load.assert_not_called()
