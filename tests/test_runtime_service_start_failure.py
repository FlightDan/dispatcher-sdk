"""Interrupted service startup retains the original Runtime owners."""
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.runtime import _ObservationCleanupPendingError


# Keep an unconfirmed Runtime, its close worker, and its files alive for diagnosis.
_UNCONFIRMED = []


class RuntimeServiceStartFailureTests(unittest.TestCase):
    def make_runtime(self):
        directory = tempfile.mkdtemp(prefix="sdk-service-start-failure-")
        setup_owner = [directory]
        _UNCONFIRMED.append(setup_owner)
        runtime = Kernel.open_sqlite(Path(directory) / "kernel.sqlite3", {}, isolation_mode="thread")
        setup_owner.append(runtime)
        self.assertIsNotNone(runtime._settlement_journal)
        self.assertIsNotNone(runtime._child_service)
        return directory, runtime, setup_owner

    def close_owned(self, directory, runtime, owners, setup_owner):
        outcome = []
        finished = threading.Event()

        def close():
            try:
                runtime.close()
            except BaseException as error:
                outcome.append(error)
            finally:
                finished.set()

        worker = threading.Thread(target=close, name="fixture-runtime-close", daemon=True)
        close_owner = (directory, runtime, owners, worker, outcome)
        _UNCONFIRMED.append(close_owner)
        worker.start()
        if not finished.wait(10):
            if outcome:
                raise outcome[0]
            self.fail("Runtime close did not complete; original owners and files retained")
        worker.join(1)
        if outcome:
            raise outcome[0]
        if worker.is_alive():
            self.fail("Runtime close worker exit unconfirmed; owners and files retained")
        if any(owner.is_alive() for owner in owners):
            self.fail("Runtime close or original thread exit unconfirmed; owners and files retained")
        if not runtime._kernel_storage_closed:
            self.fail("Runtime Kernel close unconfirmed; owners and files retained")
        shutil.rmtree(directory)
        _UNCONFIRMED.remove(close_owner)
        _UNCONFIRMED.remove(setup_owner)

    def test_settlement_thread_started_then_start_raises_preserves_owner(self):
        directory, runtime, setup_owner = self.make_runtime()
        owners = []
        original_start = threading.Thread.start
        failure = RuntimeError("injected after settlement thread start")
        entered = threading.Event()
        original_loop = runtime._settlement_loop

        def observed_loop():
            entered.set()
            return original_loop()

        def start_then_fail(thread):
            if thread.name in {"sdk-child-coordinator", "dispatcher-stall-sampler", "execution-kernel-settlement"}:
                owners.append(thread)
            original_start(thread)
            if thread.name == "execution-kernel-settlement":
                if not entered.wait(5):
                    raise AssertionError("settlement entry not observed")
                raise failure

        try:
            with patch.object(runtime, "_settlement_loop", observed_loop), patch.object(threading.Thread, "start", start_then_fail):
                with self.assertRaises(RuntimeError) as raised:
                    runtime._start_services()
                self.assertIs(raised.exception, failure)
                self.assertEqual([thread.name for thread in owners],
                    ["sdk-child-coordinator", "dispatcher-stall-sampler", "execution-kernel-settlement"])
                original = owners[-1]
                self.assertIs(runtime._child_service._thread, owners[0])
                self.assertIs(runtime._stall_supervisor._sampler, owners[1])
                self.assertIs(runtime._settlement_thread, original)
                self.assertTrue(original.is_alive())
                with self.assertRaises(RuntimeError):
                    runtime._start_services()
                self.assertEqual(len(owners), 3)
                self.assertIs(runtime._settlement_thread, original)
                self.assertTrue(original.is_alive())
        finally:
            primary = sys.exc_info()[1]
            try:
                self.close_owned(directory, runtime, owners, setup_owner)
            except BaseException as cleanup_error:
                if primary is None:
                    raise
                _UNCONFIRMED.append((primary, cleanup_error, directory, runtime, owners, setup_owner))
                if isinstance(primary, Exception) and not isinstance(cleanup_error, Exception):
                    raise

    def assert_unknown_close_retains(self, directory, runtime, owner, thread, setup_owner):
        # Each close attempt owns its own bounded observer. An uncertain worker
        # and its backing files stay retained even when a close attempt returns.
        for number in range(2):
            outcome = []
            finished = threading.Event()

            def close():
                try:
                    runtime.close()
                except BaseException as error:
                    outcome.append(error)
                finally:
                    finished.set()

            worker = threading.Thread(target=close, name="fixture-unknown-close", daemon=True)
            retained = (directory, runtime, owner, thread, worker, outcome, setup_owner)
            _UNCONFIRMED.append(retained)
            worker.start()
            self.assertTrue(finished.wait(10), "close unresolved; exact owners and files retained")
            worker.join(1)
            self.assertFalse(worker.is_alive())
            self.assertEqual(len(outcome), 1)
            if not isinstance(outcome[0], Exception):
                raise outcome[0]
            self.assertIsInstance(outcome[0], _ObservationCleanupPendingError)
            self.assertFalse(runtime._kernel_storage_closed)
            self.assertTrue(Path(directory).is_dir())
            self.assertIn(retained, _UNCONFIRMED)

    def test_child_coordinator_start_failure_cannot_be_retried_as_started(self):
        directory, runtime, setup_owner = self.make_runtime()
        service = runtime._child_service
        failure = RuntimeError("injected before child coordinator start")
        attempts = []
        original_start = threading.Thread.start

        def fail_before_coordinator_start(thread):
            if thread.name == "sdk-child-coordinator":
                attempts.append(thread)
                raise failure
            original_start(thread)

        try:
            with patch.object(threading.Thread, "start", fail_before_coordinator_start):
                with self.assertRaises(RuntimeError) as raised:
                    runtime._start_services()
                self.assertIs(raised.exception, failure)
                self.assertEqual(len(attempts), 1)
                self.assertIs(service._thread, attempts[0])
                self.assertIsNone(attempts[0].ident)
                with self.assertRaises(RuntimeError):
                    runtime._start_services()
                with self.assertRaises(RuntimeError):
                    service.start()
                self.assertEqual(len(attempts), 1)
                self.assertIs(service._thread, attempts[0])
                self.assertIs(runtime._child_service, service)
                self.assertFalse(runtime._services_started)
        finally:
            _UNCONFIRMED.append((directory, runtime, service, attempts, setup_owner))

        self.assert_unknown_close_retains(directory, runtime, service, attempts[0], setup_owner)
        self.assertIs(runtime._child_service, service)
        self.assertIs(service._thread, attempts[0])
        self.assertIsNone(attempts[0].ident)

    def test_settlement_start_failure_before_entry_remains_pending(self):
        directory, runtime, setup_owner = self.make_runtime()
        failure = RuntimeError("injected before settlement thread start")
        attempts = []
        original_start = threading.Thread.start

        def fail_before_settlement_start(thread):
            if thread.name == "execution-kernel-settlement":
                attempts.append(thread)
                raise failure
            original_start(thread)

        try:
            with patch.object(threading.Thread, "start", fail_before_settlement_start):
                with self.assertRaises(RuntimeError) as raised:
                    runtime._start_services()
                self.assertIs(raised.exception, failure)
                self.assertEqual(len(attempts), 1)
                self.assertIs(runtime._settlement_thread, attempts[0])
                self.assertIsNone(attempts[0].ident)
                with self.assertRaises(RuntimeError):
                    runtime._start_services()
                self.assertEqual(len(attempts), 1)
                self.assertIs(runtime._settlement_thread, attempts[0])
                self.assertFalse(runtime._services_started)
        finally:
            _UNCONFIRMED.append((directory, runtime, attempts, setup_owner))

        self.assert_unknown_close_retains(directory, runtime, runtime, attempts[0], setup_owner)
        self.assertIs(runtime._settlement_thread, attempts[0])
        self.assertIsNone(attempts[0].ident)

    def test_sampler_start_failure_cannot_be_retried_as_started(self):
        directory, runtime, setup_owner = self.make_runtime()
        service = runtime._stall_supervisor
        failure = RuntimeError("injected before stall sampler start")
        attempts = []
        original_start = threading.Thread.start

        def fail_before_sampler_start(thread):
            if thread.name == "dispatcher-stall-sampler":
                attempts.append(thread)
                raise failure
            original_start(thread)

        try:
            with patch.object(threading.Thread, "start", fail_before_sampler_start):
                with self.assertRaises(RuntimeError) as raised:
                    runtime._start_services()
                self.assertIs(raised.exception, failure)
                self.assertEqual(len(attempts), 1)
                self.assertIs(service._sampler, attempts[0])
                self.assertIsNone(attempts[0].ident)
                with self.assertRaises(RuntimeError):
                    runtime._start_services()
                with self.assertRaises(RuntimeError):
                    service.start()
                self.assertEqual(len(attempts), 1)
                self.assertIs(service._sampler, attempts[0])
                self.assertFalse(runtime._services_started)
        finally:
            _UNCONFIRMED.append((directory, runtime, service, attempts, setup_owner))

        self.assert_unknown_close_retains(directory, runtime, service, attempts[0], setup_owner)
        self.assertIs(runtime._stall_supervisor, service)
        self.assertIs(service._sampler, attempts[0])
        self.assertIsNone(attempts[0].ident)
