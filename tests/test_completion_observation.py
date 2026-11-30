"""Private completion observations retain the original successful sample."""
from dataclasses import FrozenInstanceError, replace
from types import SimpleNamespace
import unittest
import sqlite3
import time
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import completion_clock as clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from tests._acceptance_evidence import retained_directory


_RETAINED_FIXTURES = []


class CompletionObservationTests(unittest.TestCase):
    def setUp(self):
        self.directory = retained_directory("sdk-completion-observation-")
        self.kernel = SQLiteKernel(self.directory / "kernel.sqlite3")
        self.retained = []
        self.addCleanup(self.close_kernel_if_safe)
        command = ExecutionCommandV2("original", "original", "clock-proof", "clock-proof",
            None, "work", 1, RetryPolicy(), 10, {})
        self.command = command
        self.kernel.submit(command)
        self.lease = self.kernel.claim_and_start("owner", execution_id="original")
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(
            10, origin_id="execution:original")
        self.envelope = self.kernel.confirm_handler_entry(self.lease, envelope)
        self.context = SimpleNamespace(_kernel=self.kernel, lease=self.lease,
            _budget_envelope=self.envelope)

    def handler_context(self):
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(self.close_context, context)
        return context

    def retain(self, owner):
        self.retained.append(owner)
        _RETAINED_FIXTURES.append((self.directory, self.kernel, owner))

    def close_kernel_if_safe(self):
        if not self.retained:
            try:
                self.kernel.close()
            except BaseException:
                self.retain(self.kernel)
                raise

    def close_context(self, context):
        try:
            if context._drain_completion_readers(time.monotonic() + 1):
                raise AssertionError("completion reader remains owned; fixture retained")
            context.close()
        except BaseException:
            self.retain(context)
            raise

    def register_sample_cleanup(self, owner, *, uncaptured_fixture=False):
        state = {"returned": False}

        def cleanup():
            try:
                pending = owner._pending
                if pending is None:
                    return
                token, captured = pending
                if captured is not None:
                    owner.finish_pending(captured, timeout_seconds=.1)
                elif uncaptured_fixture and state["returned"]:
                    self.kernel._finish_budget_sample(token, owner.execution_id,
                        self.envelope, _owner=owner)
                else:
                    raise AssertionError("unconfirmed budget sample owner retained")
                if owner._pending is not None:
                    raise AssertionError("budget sample owner remains pending")
            except BaseException:
                self.retain(owner)
                raise

        self.addCleanup(cleanup)
        return state

    def test_sqlite_retains_exact_sample_and_validated_read(self):
        samples = []
        reads = []
        sample_clock = clock.sample_clock
        read = clock._read_completion_time

        def sample(**kwargs):
            result = sample_clock(**kwargs)
            samples.append(result)
            return result

        def observed_read(kernel, lease, envelope, original_sample, budget, owner, **kwargs):
            value = read(kernel, lease, envelope, original_sample, budget, owner, **kwargs)
            reads.append((original_sample, value))
            return value

        floor = self.kernel._connection.execute(
            "SELECT watermark FROM kernel_clock WHERE singleton=1").fetchone()[0]
        with patch.object(self.kernel, "_wall_time", return_value=floor - 100), \
                patch.object(clock, "sample_clock", side_effect=sample), \
                patch.object(clock, "_read_completion_time", side_effect=observed_read):
            observation = clock._capture_completion_observation(self.context)
        self.assertEqual(1, len(samples))
        self.assertIs(samples[0], observation.sample)
        self.assertIs(samples[0], reads[0][0])
        self.assertEqual(reads[0][1], observation.completed_at)
        self.assertGreater(observation.completed_at, observation.sample.wall_at)
        self.assertEqual(self.envelope.with_clock_floor(
            replace(observation.sample, wall_at=observation.completed_at)), observation.envelope)
        self.assertEqual(self.envelope.constraints, observation.envelope.constraints)
        self.assertEqual(self.envelope.started_at, observation.envelope.started_at)
        self.assertGreaterEqual(observation.envelope.checkpoint.wall_at, observation.completed_at)
        self.assertIs(self.lease, observation.lease)
        with self.assertRaises(FrozenInstanceError):
            observation.completed_at = 0

    def test_custom_clock_has_no_invented_sample_and_float_api_survives(self):
        class CustomKernel(SQLiteKernel):
            def current_time(self):
                return 123.0

        kernel = CustomKernel(":memory:")
        self.addCleanup(kernel.close)
        context = SimpleNamespace(_kernel=kernel)
        with patch.object(clock, "sample_clock", side_effect=AssertionError("extra sample")):
            observation = clock._capture_completion_observation(context)
            self.assertEqual(123.0, clock.capture_completion_time(context))
        self.assertEqual(123.0, observation.completed_at)
        self.assertIsNone(observation.sample)
        self.assertIsNone(observation.envelope)
        self.assertIsNone(observation.lease)

    def test_failed_read_preserves_original_exception_and_proof_sample(self):
        owner = _KernelBudgetCapture(self.kernel, "original")
        state = self.register_sample_cleanup(owner, uncaptured_fixture=True)
        self.kernel._begin_budget_sample("original", _owner=owner)
        state["returned"] = True
        samples = []
        sample_clock = clock.sample_clock

        def sample(**kwargs):
            result = sample_clock(**kwargs)
            samples.append(result)
            return result

        with patch.object(clock, "sample_clock", side_effect=sample):
            with self.assertRaises(clock.BudgetClockUnknownError) as caught:
                clock._capture_completion_observation(self.context)
        self.assertEqual(1, len(samples))
        self.assertEqual(samples[0].to_dict(), caught.exception._completion_clock_proof["sample"])
        self.assertIsNone(caught.exception.__cause__)

    def test_handler_reader_is_registered_through_physical_close(self):
        context = self.handler_context()
        factory = clock._connect_reservation
        readers = []

        def opened(*args, **kwargs):
            self.assertTrue(context._completion_readers_pending())
            reader = factory(*args, **kwargs)
            readers.append(reader)
            return reader

        with patch.object(clock, "_connect_reservation", side_effect=opened):
            observation = clock._capture_completion_observation(context)
        self.assertEqual(1, len(readers))
        with self.assertRaises(sqlite3.ProgrammingError):
            readers[0].execute("SELECT 1")
        self.assertFalse(context._completion_readers_pending())
        self.assertIsNotNone(observation.sample)

    def test_handler_close_failure_retains_exact_error_and_owner_until_drain(self):
        from dispatcher_sdk.storage_connection import _ParticipatingConnection

        context = self.handler_context()
        close = _ParticipatingConnection.close
        failure = OSError("original physical close failure")
        refused = []

        def fail_once(connection):
            if not refused:
                self.assertTrue(context._completion_readers_pending())
                refused.append(connection)
                raise failure
            close(connection)

        with patch.object(_ParticipatingConnection, "close", fail_once):
            with self.assertRaises(OSError) as caught:
                clock._capture_completion_observation(context)
            self.assertIs(failure, caught.exception)
            self.assertFalse(hasattr(failure, "_completion_clock_proof"))
            self.assertTrue(context._completion_readers_pending())
            self.assertEqual(1, refused[0].execute("SELECT 1").fetchone()[0])
            self.assertFalse(context._drain_completion_readers(time.monotonic() + 1))
        with self.assertRaises(sqlite3.ProgrammingError):
            refused[0].execute("SELECT 1")

    def test_committed_watermark_above_wall_sample_is_validated_completion(self):
        floor = self.kernel._connection.execute(
            "SELECT watermark FROM kernel_clock WHERE singleton=1").fetchone()[0]
        with patch.object(self.kernel, "_wall_time", return_value=floor - 100):
            observation = clock._capture_completion_observation(self.handler_context())
        self.assertLess(observation.sample.wall_at, floor)
        self.assertGreaterEqual(observation.completed_at, floor)
        self.assertGreater(observation.completed_at, observation.sample.wall_at)

    def test_owned_capture_floor_is_retained_without_discharging_guard(self):
        context = self.handler_context()
        owner = _KernelBudgetCapture(self.kernel, self.lease.execution_id)
        self.register_sample_cleanup(owner)
        token = self.kernel._begin_budget_sample(self.lease.execution_id, _owner=owner)
        captured = self.envelope.recheckpoint(sample=clock.sample_clock(
            wall_time=self.envelope.checkpoint.wall_at + 10))
        owner._captured(token, captured)
        context._budget_capture = owner
        observation = clock._capture_completion_observation(context)
        self.assertGreaterEqual(observation.completed_at, captured.checkpoint.wall_at)
        expected = self.envelope.with_clock_floor(captured.checkpoint)
        if observation.completed_at > observation.sample.wall_at:
            expected = expected.with_clock_floor(
                replace(observation.sample, wall_at=observation.completed_at))
        self.assertEqual(expected, observation.envelope)
        self.assertIs(owner, self.kernel._budget_sample_owners[token])
        self.assertEqual(token, self.kernel._connection.execute(
            "SELECT token FROM kernel_budget_samples").fetchone()[0])

    def test_exact_in_memory_sqlite_kernel_has_no_sample(self):
        kernel = SQLiteKernel(":memory:")
        self.addCleanup(kernel.close)
        with patch.object(clock, "sample_clock", side_effect=AssertionError("extra sample")):
            observation = clock._capture_completion_observation(SimpleNamespace(_kernel=kernel))
        self.assertIsInstance(observation.completed_at, float)
        self.assertIsNone(observation.sample)
        self.assertIsNone(observation.envelope)
        self.assertIsNone(observation.lease)
