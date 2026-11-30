"""Ownership after a Runtime has been assigned by open_sqlite."""

import gc
import tempfile
import unittest
import weakref
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.orchestrator.engine import (
    Orchestrator,
    _FAILED_INITIALIZATION_RUNTIMES,
    _RuntimeInitializationCleanupError,
)


class InitializationCleanupTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "new.sqlite"

    def open_failing(self, original, cleanup=None):
        class Runtime:
            kernel = object()

            def close(self):
                if cleanup is not None:
                    raise cleanup

        runtime = Runtime()
        key = id(runtime)
        self.addCleanup(_FAILED_INITIALIZATION_RUNTIMES.pop, key, None)

        class FailingOrchestrator(Orchestrator):
            def __init__(self, *args, **kwargs):
                raise original

        with patch("dispatcher_sdk.execution_kernel.Runtime", return_value=runtime):
            try:
                FailingOrchestrator.open_sqlite(self.path, {})
            except BaseException as error:
                return error, runtime, key
        self.fail("construction should fail")

    def test_successful_cleanup_reraises_original_without_retention(self):
        original = ValueError("construction")
        error, runtime, key = self.open_failing(original)
        self.assertIs(error, original)
        self.assertNotIn(key, _FAILED_INITIALIZATION_RUNTIMES)

    def test_failed_cleanup_retains_exact_runtime_and_both_errors(self):
        original = ValueError("construction")
        previous_cause = LookupError("prior cause")
        previous_context = OSError("prior context")
        original.__cause__ = previous_cause
        original.__context__ = previous_context
        cleanup = RuntimeError("close")
        error, runtime, key = self.open_failing(original, cleanup)
        self.assertIs(error, original)
        evidence = error.__cause__
        self.assertIsInstance(evidence, _RuntimeInitializationCleanupError)
        self.assertIs(evidence.original_error, original)
        self.assertIs(evidence.cleanup_error, cleanup)
        self.assertIs(evidence.previous_cause, previous_cause)
        self.assertIs(evidence.previous_context, previous_context)
        reference = weakref.ref(runtime)
        # Exception tracebacks can themselves retain the constructor frame and
        # Runtime. Drop every evidence reference before checking the registry.
        del runtime, error, evidence, original, cleanup, previous_cause, previous_context
        gc.collect()
        self.assertIs(reference(), _FAILED_INITIALIZATION_RUNTIMES[key])
        # This is a fake owner with no live resources, so removal is safe here.
        _FAILED_INITIALIZATION_RUNTIMES.pop(key)
        gc.collect()
        self.assertIsNone(reference())

    def test_cleanup_interrupt_takes_priority_and_retains_original(self):
        original = ValueError("construction")
        interrupt = KeyboardInterrupt("close interrupted")
        previous_cause = LookupError("interrupt cause")
        interrupt.__cause__ = previous_cause
        error, runtime, key = self.open_failing(original, interrupt)
        self.assertIs(error, interrupt)
        self.assertIs(error.__cause__.original_error, original)
        self.assertIs(error.__cause__.cleanup_error, interrupt)
        self.assertIs(error.__cause__.previous_cause, previous_cause)
        self.assertIs(_FAILED_INITIALIZATION_RUNTIMES[key], runtime)

    def test_original_interrupt_retains_priority(self):
        original = KeyboardInterrupt("construction interrupted")
        cleanup = SystemExit("close interrupted")
        error, runtime, key = self.open_failing(original, cleanup)
        self.assertIs(error, original)
        self.assertIs(error.__cause__.cleanup_error, cleanup)
        self.assertIs(_FAILED_INITIALIZATION_RUNTIMES[key], runtime)
