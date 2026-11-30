"""Cleanup of an assigned connection during Kernel initialization."""

import gc
import unittest
import weakref
from unittest.mock import patch

from dispatcher_sdk.execution_kernel._sqlite_base import (
    SQLiteBase,
    _FAILED_SQLITE_INITIALIZATIONS,
    _SQLiteInitializationCleanupError,
)


class FakeConnection:
    def __init__(self, setup_error, close_error=None, *, fail_row_factory=True):
        self.setup_error = setup_error
        self.close_error = close_error
        self.fail_row_factory = fail_row_factory
        self.close_calls = 0

    @property
    def row_factory(self):
        return None

    @row_factory.setter
    def row_factory(self, value):
        if self.fail_row_factory:
            raise self.setup_error

    def execute(self, sql):
        raise self.setup_error

    def close(self):
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error


class SQLiteInitializationCleanupTests(unittest.TestCase):
    def construct_failing(self, setup_error, close_error=None, *, fail_row_factory=True):
        owner = SQLiteBase.__new__(SQLiteBase)
        connection = FakeConnection(setup_error, close_error, fail_row_factory=fail_row_factory)
        key = id(owner)
        self.addCleanup(_FAILED_SQLITE_INITIALIZATIONS.pop, key, None)
        with patch("dispatcher_sdk.execution_kernel._sqlite_base.storage_connect", return_value=connection):
            try:
                owner.__init__(":memory:")
            except BaseException as error:
                return error, owner, connection, key
        self.fail("initialization should fail")

    def test_row_factory_failure_closes_once_and_reraises_original(self):
        original = ValueError("row factory")
        error, owner, connection, key = self.construct_failing(original)
        self.assertIs(error, original)
        self.assertEqual(connection.close_calls, 1)
        self.assertTrue(owner._connection_closed)
        self.assertNotIn(key, _FAILED_SQLITE_INITIALIZATIONS)

    def test_later_setup_failure_closes_once(self):
        original = ValueError("pragma")
        error, owner, connection, key = self.construct_failing(original, fail_row_factory=False)
        self.assertIs(error, original)
        self.assertEqual(connection.close_calls, 1)
        self.assertNotIn(key, _FAILED_SQLITE_INITIALIZATIONS)

    def test_failed_close_retains_exact_owner_and_exception_evidence(self):
        original = ValueError("setup")
        prior_cause, prior_context = LookupError("prior cause"), OSError("prior context")
        original.__cause__, original.__context__ = prior_cause, prior_context
        cleanup = RuntimeError("close")
        error, owner, connection, key = self.construct_failing(original, cleanup)
        evidence = error.__cause__
        self.assertIs(error, original)
        self.assertIsInstance(evidence, _SQLiteInitializationCleanupError)
        self.assertIs(evidence.original_error, original)
        self.assertIs(evidence.cleanup_error, cleanup)
        self.assertIs(evidence.previous_cause, prior_cause)
        self.assertIs(evidence.previous_context, prior_context)
        self.assertEqual(connection.close_calls, 1)
        owner_ref, connection_ref = weakref.ref(owner), weakref.ref(connection)
        del error, evidence, original, cleanup, prior_cause, prior_context, owner, connection
        gc.collect()
        self.assertIs(owner_ref(), _FAILED_SQLITE_INITIALIZATIONS[key])
        self.assertIs(owner_ref()._connection, connection_ref())
        # This fake connection owns no SQLite or maintenance resources.
        _FAILED_SQLITE_INITIALIZATIONS.pop(key)
        gc.collect()
        self.assertIsNone(owner_ref())
        self.assertIsNone(connection_ref())

    def test_cleanup_interrupt_takes_priority(self):
        original = ValueError("setup")
        interrupt = KeyboardInterrupt("close")
        error, owner, connection, key = self.construct_failing(original, interrupt)
        self.assertIs(error, interrupt)
        self.assertIs(error.__cause__.original_error, original)
        self.assertIs(error.__cause__.cleanup_error, interrupt)
        self.assertIs(_FAILED_SQLITE_INITIALIZATIONS[key], owner)
        self.assertEqual(connection.close_calls, 1)

    def test_original_interrupt_takes_priority(self):
        original = KeyboardInterrupt("setup")
        cleanup = SystemExit("close")
        error, owner, connection, key = self.construct_failing(original, cleanup)
        self.assertIs(error, original)
        self.assertIs(error.__cause__.cleanup_error, cleanup)
        self.assertIs(_FAILED_SQLITE_INITIALIZATIONS[key], owner)
        self.assertEqual(connection.close_calls, 1)
