"""Durable first-entry authority, independent of handler or telemetry setup."""

from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import (
    CASConflictError, ExecutionCommandV2, ExecutionError, ExecutionResultV2,
    RetryPolicy, SQLiteKernel, StaleFenceError,
)
from dispatcher_sdk.execution_kernel.budget import (
    BudgetClockUnknownError, BudgetEnvelope, ClockCheckpoint, DeadlineConstraint,
    sample_clock,
)
from dispatcher_sdk.execution_kernel.runtime import Runtime
from tests._acceptance_evidence import retained_directory
from tests._storage_evidence import StorageEvidence


class HandlerEntryAuthorityTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "entry.sqlite3"
        self.wall, self.elapsed = 1000.0, 100.0
        self.addCleanup(patch.stopall)
        patch("dispatcher_sdk.execution_kernel.supervision.sample_clock",
              side_effect=lambda **kwargs: self.sample()).start()
        self.kernel = SQLiteKernel(self.path, now=lambda: self.wall)
        self.addCleanup(self.kernel.close)
        self.command = ExecutionCommandV2("entry", "entry", "fixture", "run", None,
            "fixture", 1, RetryPolicy(max_attempts=3, initial_backoff_seconds=0,
                max_backoff_seconds=0, retry_timeouts=True), 30, {})
        self.kernel.submit(self.command)
        self.lease = self.kernel.claim_and_start("worker")

    def sample(self):
        return ClockCheckpoint(self.wall, self.elapsed, "fixture-boot")

    def advance(self, seconds):
        self.wall += seconds
        self.elapsed += seconds

    def enter(self, envelope):
        return envelope.enter_handler(30, origin_id="execution:entry", sample=self.sample())

    def retry(self):
        snapshot = self.kernel.get("entry")
        result = ExecutionResultV2("failure-" + str(self.lease.attempt), "entry", "failed",
            self.lease.attempt, self.lease.fence, [], snapshot.started_at, self.wall,
            "run", None, None, ExecutionError("test_failure", "retry", True, {}))
        self.kernel.complete(self.lease, result)
        self.lease = self.kernel.claim_and_start("retry-worker")

    def inherit(self):
        envelope = BudgetEnvelope((DeadlineConstraint("parent", "parent", 1100, 10),), self.sample())
        with self.kernel._transaction() as (connection, _):
            connection.execute("INSERT INTO kernel_execution_limits(execution_id,envelope_json) VALUES(?,?)",
                               ("entry", json.dumps(envelope.to_dict())))
        return envelope

    def test_preparation_is_durable_and_does_not_spend_execution_timeout(self):
        prepared = self.kernel.prepare_execution_budget(self.lease)
        self.assertEqual(prepared.constraints, ())
        self.assertIsNone(prepared.started_at)
        limits = self.kernel.get_execution_limits("entry")
        self.assertEqual(limits["entry_state"], "pending")
        self.assertEqual((limits["entry_attempt"], limits["entry_fence"]),
                         (self.lease.attempt, self.lease.fence))
        self.advance(12)
        entered = self.enter(prepared)
        self.advance(8)  # ACK storage latency is charged, never renewed.
        confirmed = self.kernel.confirm_handler_entry(self.lease, entered)
        self.assertEqual(confirmed.started_at, 1012)
        self.assertEqual(confirmed.constraints[0].deadline_at, 1042)
        self.assertEqual(confirmed.view(sample=self.sample()).remaining_work_seconds, 22)
        self.assertEqual(self.kernel.get("entry").started_at, 1000)  # Public V2 meaning unchanged.

    def test_same_admission_and_duplicate_ack_are_idempotent(self):
        first = self.kernel.prepare_execution_budget(self.lease)
        self.advance(1)
        prepared = self.kernel.prepare_execution_budget(self.lease)
        self.assertEqual(first.constraints, prepared.constraints)
        entered = self.enter(prepared)
        confirmed = self.kernel.confirm_handler_entry(self.lease, entered)
        self.advance(4)
        replay = self.kernel.confirm_handler_entry(self.lease, entered)
        self.assertEqual(replay.constraints, confirmed.constraints)
        self.assertEqual(replay.started_at, confirmed.started_at)
        self.assertEqual(replay.view(sample=self.sample()).remaining_work_seconds, 26)

    def test_confirmed_retry_updates_actual_entry_but_keeps_original_cutoff(self):
        entered = self.enter(self.kernel.prepare_execution_budget(self.lease))
        self.kernel.confirm_handler_entry(self.lease, entered)
        self.advance(5)
        self.retry()
        prepared = self.kernel.prepare_execution_budget(self.lease)
        self.assertEqual(self.kernel.get_execution_limits("entry")["entry_state"], "confirmed")
        self.advance(2)
        retry = self.kernel.confirm_handler_entry(self.lease, self.enter(prepared))
        self.assertEqual(retry.started_at, 1007)
        self.assertEqual(retry.constraints[0].deadline_at, 1030)

    def test_confirmed_restart_spends_elapsed_time_despite_wall_rollback(self):
        entered = self.enter(self.kernel.prepare_execution_budget(self.lease))
        self.kernel.confirm_handler_entry(self.lease, entered)
        self.kernel.close()
        self.wall = 900
        self.elapsed += 20
        self.kernel = SQLiteKernel(self.path, now=lambda: self.wall)
        self.addCleanup(self.kernel.close)
        resumed = self.kernel.prepare_execution_budget(self.lease)
        self.assertEqual(resumed.constraints[0].deadline_at, 1030)
        self.assertEqual(resumed.view(sample=self.sample()).remaining_work_seconds, 10)

    def test_interrupted_first_admission_cannot_grant_a_retry_new_cutoff(self):
        self.kernel.prepare_execution_budget(self.lease)
        self.retry()
        for method in (self.kernel.prepare_execution_budget, self.kernel.admission_budget):
            with self.assertRaisesRegex(BudgetClockUnknownError, "entry_confirmation_pending"):
                method(self.lease)
        self.assertEqual(self.kernel.get_execution_limits("entry")["entry_attempt"], 1)

    def test_ack_without_admission_and_stale_fence_are_rejected(self):
        entered = self.enter(BudgetEnvelope((), self.sample()))
        with self.assertRaises(CASConflictError):
            self.kernel.confirm_handler_entry(self.lease, entered)
        self.kernel.prepare_execution_budget(self.lease)
        stale = replace(self.lease, fence=self.lease.fence + 1)
        with self.assertRaises(StaleFenceError):
            self.kernel.confirm_handler_entry(stale, entered)
        self.assertEqual(self.kernel.get_execution_limits("entry")["entry_state"], "pending")

    def test_first_ack_cannot_invent_a_later_cutoff(self):
        entered = self.enter(self.kernel.prepare_execution_budget(self.lease))
        forged = replace(entered, constraints=(replace(entered.constraints[0], deadline_at=1031),))
        with self.assertRaisesRegex(ValueError, "actual entry timeout"):
            self.kernel.confirm_handler_entry(self.lease, forged)
        self.assertEqual(self.kernel.get_execution_limits("entry")["entry_state"], "pending")

    def test_inherited_deadline_source_and_reserve_cannot_weaken(self):
        self.inherit()
        entered = self.enter(self.kernel.prepare_execution_budget(self.lease))
        parent, execution = entered.constraints
        variants = (
            (execution,), (replace(parent, deadline_at=1101), execution),
            (replace(parent, reserve_seconds=9), execution),
            (replace(parent, source="tool"), execution),
        )
        for constraints in variants:
            with self.subTest(constraints=constraints), self.assertRaisesRegex(ValueError, "weakens"):
                self.kernel.confirm_handler_entry(self.lease, replace(entered, constraints=constraints))
        self.kernel.confirm_handler_entry(self.lease, entered)

    def test_unknown_clock_ack_preserves_pending_original_constraints(self):
        self.inherit()
        prepared = self.kernel.prepare_execution_budget(self.lease)
        entered = self.enter(prepared)
        forged = replace(entered, checkpoint=replace(entered.checkpoint, domain_id="different-boot"))
        with self.assertRaises(BudgetClockUnknownError):
            self.kernel.confirm_handler_entry(self.lease, forged)
        limits = self.kernel.get_execution_limits("entry")
        self.assertEqual(limits["entry_state"], "pending")
        self.assertEqual(limits["envelope"]["constraints"], prepared.to_dict()["constraints"])

    def test_sqlite_contention_is_bounded_and_does_not_confirm_entry(self):
        entered = self.enter(self.kernel.prepare_execution_budget(self.lease))
        with closing(sqlite3.connect(self.path)) as other, other:
            other.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                self.kernel.confirm_handler_entry(self.lease, entered, timeout_seconds=.02)
            self.assertLess(time.monotonic() - started, .5)
        self.assertEqual(self.kernel.get_execution_limits("entry")["entry_state"], "pending")

    def test_compatibility_helper_keeps_captured_cutoff(self):
        entered = self.enter(BudgetEnvelope((), self.sample()))
        self.advance(5)
        recorded = self.kernel.record_execution_budget(self.lease, entered)
        self.assertEqual(recorded.started_at, 1000)
        self.assertEqual(recorded.constraints[0].deadline_at, 1030)
        self.assertEqual(self.kernel.get_execution_limits("entry")["entry_state"], "confirmed")

    def test_actual_host_exit_after_prepare_does_not_renew_on_reclaim(self):
        path = self.path.with_name("crashed-host.sqlite3")
        script = """
import os, sys
from dispatcher_sdk.execution_kernel import SQLiteKernel, ExecutionCommandV2, RetryPolicy
k = SQLiteKernel(sys.argv[1], now=lambda: 1000)
c = ExecutionCommandV2('crashed', 'crashed', 'fixture', 'run', None, 'fixture', 1,
    RetryPolicy(max_attempts=2, initial_backoff_seconds=0, max_backoff_seconds=0, retry_timeouts=True), 1, {})
k.submit(c)
lease = k.claim_and_start('host', lease_seconds=1, start_safety_seconds=0)
k.prepare_execution_budget(lease)
os._exit(0)
"""
        completed = subprocess.run([sys.executable, "-B", "-c", script, str(path)],
                                   capture_output=True, text=True, timeout=10)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        # New host has no volatile ACK, even though SQLite committed admission.
        with SQLiteKernel(path, now=lambda: 1002) as reopened:
            pending = reopened.get_execution_limits("crashed")
            self.assertEqual(pending["entry_state"], "pending")
            self.assertEqual(pending["envelope"]["constraints"], [])
            reopened.reap()
            lease = reopened.claim_and_start("new-host", lease_seconds=1, start_safety_seconds=0)
            self.assertIsNotNone(lease)
            with self.assertRaisesRegex(BudgetClockUnknownError, "entry_confirmation_pending"):
                reopened.prepare_execution_budget(lease)


class ThreadHandlerEntryGateTests(unittest.TestCase):
    def setUp(self):
        self.root = retained_directory("sdk-thread-entry-gate-")
        self.storage_evidence = StorageEvidence(self.root, self)
        self.storage_evidence.start(include_kernel=True)
        self.addCleanup(self.storage_evidence.stop)
        self.addCleanup(self.storage_evidence.save)
        self.called = threading.Event()
        self.confirming = threading.Event()
        self.release = threading.Event()
        self.worker_finished = threading.Event()
        self.results = []
        self.driver_errors = []
        self.driver_stage = "not_started"
        self.wall = None

        def handler(payload, context):
            self.called.set()
            self.remaining_at_invocation = context.budget.remaining_work_seconds
            return context._kernel.get_execution_limits(context.command.execution_id)["entry_state"]

        handler.__execution_kernel_revision__ = "thread-entry-gate-v1"
        self.runtime = Runtime(str(self.root / "thread-entry.sqlite3"),
                               {"handler": handler}, isolation_mode="thread", max_thread_workers=1,
                               now=lambda: time.time() if self.wall is None else self.wall)
        self.addCleanup(self.close_owned_runtime)
        self.addCleanup(self.release.set)
        self.confirm = self.runtime.kernel._checkpoint_handler_entry
        finalize = self.runtime._finalize_thread

        def record_finished(*args, **kwargs):
            callback = sys._getframe(1).f_code.co_name == "worker_finished"
            finalize(*args, **kwargs)
            if callback:
                # Only the actual Future callback reports worker exit; later
                # cleanup visits may also omit an explicit deadline.
                self.worker_finished.set()

        self.finish_patch = patch.object(self.runtime, "_finalize_thread", new=record_finished)
        self.finish_patch.start()
        self.addCleanup(self.finish_patch.stop)

    def checkpoint(self, phase, **extra):
        self.storage_evidence.save(phase=phase, checkpoint={
            "driver_stage": self.driver_stage,
            "driver_alive": hasattr(self, "driver") and self.driver.is_alive(),
            "driver_errors": list(self.driver_errors),
            "handler_called": self.called.is_set(),
            "confirming": self.confirming.is_set(), "release": self.release.is_set(),
            "worker_finished": self.worker_finished.is_set(),
            "results": [result.to_dict() if result is not None else None for result in self.results],
            **extra})

    def tearDown(self):
        self.checkpoint("before-cleanup")

    def close_owned_runtime(self):
        import traceback
        # Release and observe the original driver separately from finish(2).
        # Cleanup does not run another execution or alter its original cutoff.
        try:
            self.release.set()
            if hasattr(self, "driver"):
                began = time.monotonic()
                self.driver.join(2)
                self.checkpoint("lifetime-driver-drain", elapsed=time.monotonic() - began)
        finally:
            try:
                self.runtime.close()
            except BaseException as error:
                self.checkpoint("cleanup-error", error_chain=traceback.format_exception(
                    type(error), error, error.__traceback__))
                raise
            finally:
                self.checkpoint("after-runtime-close")

    def start(self, *, timeout=2, fail=False):
        def held_confirmation(*args, **kwargs):
            self.driver_stage = "entry_confirmation_held"
            self.confirming.set()
            if not self.release.wait(3):
                raise RuntimeError("test did not release confirmation")
            if fail:
                raise CASConflictError("injected entry acknowledgement failure")
            self.driver_stage = "entry_confirmation_sql"
            return self.confirm(*args, **kwargs)

        self.confirm_patch = patch.object(self.runtime.kernel, "_checkpoint_handler_entry",
                                           side_effect=held_confirmation)
        self.confirm_patch.start()
        self.addCleanup(self.confirm_patch.stop)
        self.runtime.submit(self.runtime.command("handler", execution_id="thread-entry",
            idempotency_key="thread-entry", correlation_id="thread-entry",
            timeout_seconds=timeout, payload={}))
        def drive():
            import traceback
            self.driver_stage = "run_once"
            try:
                self.results.append(self.runtime.run_once())
                self.driver_stage = "returned"
            except BaseException as error:
                self.driver_stage = "raised"
                self.driver_errors.append(traceback.format_exception(
                    type(error), error, error.__traceback__))
                raise

        self.driver = threading.Thread(target=drive, name="entry-gate-driver")
        self.driver.start()
        began = time.monotonic()
        confirming = self.confirming.wait(2)
        self.checkpoint("original-confirmation-wait", timeout=2,
                        elapsed=time.monotonic() - began, confirming_return=confirming)
        self.assertTrue(confirming, "coordinator never received actual entry")

    def finish(self):
        self.release.set()
        began = time.monotonic()
        # The handler may have finished while run_once is still committing its
        # lifecycle diagnostics. Allow that storage work its own join budget;
        # this does not extend the execution's original work cutoff.
        self.driver.join(10)
        alive = self.driver.is_alive()
        self.checkpoint("original-driver-join", timeout=10,
                        elapsed=time.monotonic() - began, alive_at_return=alive)
        try:
            self.assertFalse(alive, "thread entry driver did not settle")
        except AssertionError as error:
            import traceback
            self.checkpoint("original-driver-failure", error_chain=traceback.format_exception(
                type(error), error, error.__traceback__))
            raise
        return self.results[0]

    def test_user_code_waits_until_first_entry_ack_is_durable(self):
        self.start()
        self.assertEqual(self.runtime.kernel.get_execution_limits("thread-entry")["entry_state"], "pending")
        self.assertFalse(self.called.wait(.05))
        terminal = self.finish()
        self.assertEqual(terminal.state, "succeeded", terminal.result.error)
        self.assertEqual(terminal.result.value, "confirmed")

    def test_expired_admission_releases_slot_for_other_execution(self):
        for execution_id in ("expired", "healthy"):
            self.runtime.submit(self.runtime.command("handler", execution_id=execution_id,
                idempotency_key=execution_id, correlation_id=execution_id,
                timeout_seconds=2, payload={}))
        sample = sample_clock()
        envelope = BudgetEnvelope((DeadlineConstraint("parent", "parent", sample.wall_at - 1),), sample)
        with self.runtime.kernel._transaction() as (connection, _):
            connection.execute("INSERT INTO kernel_execution_limits(execution_id,envelope_json) VALUES(?,?)",
                               ("expired", json.dumps(envelope.to_dict())))
        expired = self.runtime.run_once()
        self.assertEqual(expired.state, "timed_out")
        self.assertFalse(self.called.is_set())
        healthy = self.runtime.run_once()
        self.assertIsNotNone(healthy, "expired admission leaked the only thread slot")
        self.assertEqual(healthy.state, "succeeded", healthy.result.error)

    def test_failed_entry_ack_never_invokes_user_code(self):
        self.start(fail=True)
        terminal = self.finish()
        self.assertEqual(terminal.state, "failed")
        self.assertEqual(terminal.result.error.code, "entry_confirmation_unknown")
        self.assertTrue(self.worker_finished.wait(.5))
        self.assertFalse(self.called.is_set())
        self.assertEqual(self.runtime.kernel.get_execution_limits("thread-entry")["entry_state"], "pending")

    def test_expiry_releases_worker_waiting_for_entry_ack(self):
        self.start(timeout=.15)
        cutoff = self.runtime._thread_contexts[("thread-entry", 1, 1)].budget_envelope.constraints
        began = time.monotonic()
        finished = self.worker_finished.wait(1)
        self.checkpoint("original-expiry-worker-wait", timeout=1,
                        elapsed=time.monotonic() - began, finished_return=finished,
                        cutoff=[item.to_dict() for item in cutoff])
        try:
            self.assertTrue(finished, "entry wait ignored execution cutoff")
        except AssertionError as error:
            import traceback
            self.checkpoint("original-expiry-failure", error_chain=traceback.format_exception(
                type(error), error, error.__traceback__))
            raise
        self.assertFalse(self.called.is_set())
        terminal = self.finish()
        # A bounded publication attempt may return the running snapshot while
        # retaining the already observed timeout for later settlement.
        settlement_deadline = time.monotonic() + 10
        while terminal.state == "running" and time.monotonic() < settlement_deadline:
            remaining = max(.001, settlement_deadline - time.monotonic())
            self.runtime.recover_completions(timeout_seconds=min(.1, remaining))
            with self.runtime.kernel._control_lock(max(.001, settlement_deadline - time.monotonic())):
                terminal = self.runtime.kernel.get("thread-entry")
        self.assertEqual(terminal.state, "timed_out")
        self.assertEqual(terminal.result.error.code, "handler_timeout")
        persisted = self.runtime.kernel.get_execution_limits("thread-entry")["envelope"]["constraints"]
        self.assertEqual(persisted, [item.to_dict() for item in cutoff])

    def test_expiry_with_clean_sampling_deadline_refusal_settles_timeout(self):
        from dispatcher_sdk.execution_kernel.errors import (
            _BudgetSamplingAdmissionTimeout, _TransactionAdmissionDeadlineExceeded,
        )
        original_begin = self.runtime.kernel._begin_budget_sample
        original_sample = self.runtime.kernel._sample_budget
        observed_refusals = []
        injected = threading.Event()

        def refusing_begin(execution_id, *args, **kwargs):
            if execution_id == "thread-entry" and self.confirming.is_set() and not injected.is_set():
                context = self.runtime._thread_contexts.get(("thread-entry", 1, 1))
                if context is not None:
                    injected.set()
                    cutoff_mono = context.budget_envelope.deadline_monotonic(sample=context._sample())
                    if cutoff_mono is not None:
                        remaining = cutoff_mono - time.monotonic()
                        if remaining > 0:
                            time.sleep(remaining + .005)
                    raise _TransactionAdmissionDeadlineExceeded("Kernel transaction control deadline elapsed")
            return original_begin(execution_id, *args, **kwargs)

        def observing_sample(*args, **kwargs):
            try:
                return original_sample(*args, **kwargs)
            except _BudgetSamplingAdmissionTimeout as exc:
                observed_refusals.append(exc)
                raise

        with patch.object(self.runtime.kernel, "_begin_budget_sample", side_effect=refusing_begin), \
             patch.object(self.runtime.kernel, "_sample_budget", side_effect=observing_sample):
            self.start(timeout=.25)
            cutoff = self.runtime._thread_contexts[("thread-entry", 1, 1)].budget_envelope.constraints
            self.assertTrue(self.worker_finished.wait(2), "entry wait ignored sampling deadline refusal")
            self.assertFalse(self.called.is_set())
            terminal = self.finish()
        self.assertTrue(injected.is_set())
        self.assertTrue(observed_refusals)
        self.assertIsNone(observed_refusals[0].__cause__)
        self.assertIsNone(observed_refusals[0].__context__)
        settlement_deadline = time.monotonic() + 10
        while terminal.state == "running" and time.monotonic() < settlement_deadline:
            remaining = max(.001, settlement_deadline - time.monotonic())
            self.runtime.recover_completions(timeout_seconds=min(.1, remaining))
            with self.runtime.kernel._control_lock(max(.001, settlement_deadline - time.monotonic())):
                terminal = self.runtime.kernel.get("thread-entry")
        self.assertEqual(terminal.state, "timed_out")
        self.assertEqual(terminal.result.error.code, "handler_timeout")
        persisted = self.runtime.kernel.get_execution_limits("thread-entry")["envelope"]["constraints"]
        self.assertEqual(persisted, [item.to_dict() for item in cutoff])

    def test_forward_wall_jump_releases_entry_wait_without_waiting_old_timer(self):
        self.start()
        cutoff = self.runtime._thread_contexts[("thread-entry", 1, 1)].budget_envelope.constraints
        self.wall = cutoff[0].deadline_at + 1
        self.assertTrue(self.worker_finished.wait(.5), "entry wait ignored authoritative wall-clock cutoff")
        self.assertFalse(self.called.is_set())
        terminal = self.finish()
        self.assertEqual(terminal.state, "timed_out", terminal.result.error)
        self.assertEqual(terminal.result.error.code, "handler_timeout")
        persisted = self.runtime.kernel.get_execution_limits("thread-entry")["envelope"]["constraints"]
        self.assertEqual(persisted, [item.to_dict() for item in cutoff])

    def test_forward_jump_then_rollback_before_ack_keeps_observed_remaining_time(self):
        self.start(timeout=10)
        context = self.runtime._thread_contexts[("thread-entry", 1, 1)]
        self.wall = context.budget_envelope.started_at + 6
        remaining = context.budget.remaining_work_seconds
        self.assertLessEqual(remaining, 4)
        self.wall = None
        terminal = self.finish()
        self.assertEqual(terminal.state, "succeeded", terminal.result.error)
        self.assertLessEqual(self.remaining_at_invocation, remaining)
        persisted = BudgetEnvelope.from_dict(self.runtime.kernel.get_execution_limits("thread-entry")["envelope"])
        self.assertLessEqual(persisted.view().remaining_work_seconds, remaining)

    def test_cancellation_releases_worker_waiting_for_entry_ack(self):
        self.start()
        running = self.runtime.kernel.get("thread-entry")
        self.runtime.cancel("thread-entry", expected_revision=running.revision, reason="test cancellation")
        self.assertTrue(self.worker_finished.wait(.5), "revoked worker remained in entry wait")
        self.assertFalse(self.called.is_set())
        terminal = self.finish()
        self.assertEqual(terminal.state, "cancelled")


class AdmissionContentionTests(unittest.TestCase):
    """Real storage collisions must not strand a claimed public execution."""

    class SlowRestoreHandler:
        __execution_kernel_revision__ = "slow-entry-restore-v1"

        def __getstate__(self):
            return {}

        def __setstate__(self, state):
            time.sleep(.45)

        def __call__(self, payload, context):
            Path(payload["marker"]).write_text("entered")
            return {"entered": True}

    def setUp(self):
        self.root = retained_directory("sdk-entry-admission-")
        self.storage_evidence = StorageEvidence(self.root, self)
        self.storage_evidence.start(include_kernel=True)
        self.addCleanup(self.storage_evidence.stop)
        self.addCleanup(self.storage_evidence.save)

    def tearDown(self):
        self.storage_evidence.save(phase="before-cleanup")

    def runtime(self, *, mode="thread", now=None, startup=.5, handler=None):
        marker = self.root / (mode + "-business")

        def echo(payload, context):
            marker.write_text("entered")
            return context.budget.to_dict()

        echo.__execution_kernel_revision__ = "admission-contention-echo-v1"
        runtime = Runtime(self.root / (mode + ".sqlite3"), {"handler": handler or echo},
                          isolation_mode=mode, max_thread_workers=1, now=now)
        self.addCleanup(runtime.close)
        runtime._handler_start_timeout = lambda: startup
        return runtime, marker

    def submit(self, runtime, identifier, *, managed=False):
        execution_id = ("sdk-managed:" if managed else "") + identifier
        command = runtime.command("handler", execution_id=execution_id,
            idempotency_key=execution_id, correlation_id=identifier, timeout_seconds=5,
            payload={"marker": str(self.root / "process-business")})
        if managed:
            runtime.submit_managed(command, run_id=identifier, generation=1)
        else:
            runtime.submit(command)
        return execution_id

    def drive(self, runtime, execution_id):
        results, errors = [], []

        def run():
            try:
                results.append(runtime.run_once(execution_id=execution_id))
            except BaseException as error:
                errors.append(error)

        driver = threading.Thread(target=run)
        driver.start()
        self.addCleanup(lambda: driver.join(2))
        return driver, results, errors

    def contend(self, runtime):
        ready, held, busy = threading.Event(), threading.Event(), threading.Event()
        original = runtime.kernel._prepare_handler_entry
        failures = []

        def prepare(lease, **kwargs):
            ready.set()
            if not held.wait(2):
                raise AssertionError("test writer was not acquired")
            try:
                return original(lease, **kwargs)
            except sqlite3.OperationalError as error:
                failures.append(error)
                busy.set()
                raise

        runtime.kernel._prepare_handler_entry = prepare
        self.addCleanup(held.set)
        return ready, held, busy, failures

    def writer(self, path):
        connection = sqlite3.connect(path, timeout=1)
        self.addCleanup(connection.close)
        connection.execute("BEGIN IMMEDIATE")
        self.addCleanup(connection.rollback)
        return connection

    def test_public_dispatcher_retries_real_writer_and_delivers_once(self):
        from dispatcher_sdk import Dispatcher
        from contextlib import ExitStack, contextmanager
        from tests._acceptance_evidence import retained_directory
        import dispatcher_sdk
        import traceback

        self.root = retained_directory('sdk-public-admission-contention-')
        received = []
        call_log = self.root / "business-calls.txt"
        delivered = threading.Event()
        writer_established = threading.Event()
        establishment_gate = threading.RLock()
        evidence = {'test': self.id(), 'sdk_import': dispatcher_sdk.__file__, 'interpreter': sys.executable,
            'root': str(self.root), 'writer_timeout': 1, 'caller_timeout': 3,
            'callback_wait': 2, 'events': []}

        def note(stage, **facts):
            evidence['events'].append({'stage': stage, 'at': time.time(), 'monotonic': time.monotonic(),
                'thread': threading.current_thread().name, **facts})

        def before_writer(transaction, owner):
            @contextmanager
            def guarded(*args, **kwargs):
                if not writer_established.is_set():
                    with establishment_gate:
                        if not writer_established.is_set():
                            note('setup_transaction', owner=owner)
                            with transaction(*args, **kwargs) as value:
                                yield value
                            return
                # Once the real writer owns SQLite, SDK transactions compete
                # normally. This gate never replaces the BUSY/retry path.
                with transaction(*args, **kwargs) as value:
                    yield value
            return guarded

        def echo(payload, context):
            with Path(payload["call_log"]).open("a") as stream:
                stream.write(context.command.execution_id + "\n")
            return payload["value"] * 2

        echo.__execution_kernel_revision__ = "public-admission-contention-v1"

        def callback(notification):
            received.append(notification)
            note('callback', notification=notification)
            delivered.set()

        app = Dispatcher(self.root / "app.sqlite3", {"echo": echo}, isolation_mode="thread",
                         on_result=callback, callback_retry_delay=.01)
        self.addCleanup(app.close)
        ready, held, busy, failures = self.contend(app.runtime)
        task, writer = None, None
        try:
            with ExitStack() as guards:
                for owner, instance in (('kernel', app.runtime.kernel), ('orchestrator', app.orchestrator),
                                        ('inbox', app.inbox)):
                    guards.enter_context(patch.object(instance, '_transaction',
                        before_writer(instance._transaction, owner)))
                guards.enter_context(patch.object(app.orchestrator, '_results_transaction',
                    before_writer(app.orchestrator._results_transaction, 'results')))
                task = app.submit("echo", {"value": 8, "call_log": str(call_log)}, request_id="retry-admission")
                app.start()
                reached = ready.wait(2)
                note('admission_barrier', reached=reached)
                self.assertTrue(reached, 'public host did not reach handler admission')
                # Establish this one writer at the paused SDK admission point,
                # excluding unrelated local writers only until BEGIN succeeds.
                # The original one-second establishment window covers both
                # the fixture gate and SQLite admission; it is never renewed.
                writer_deadline = time.monotonic() + evidence['writer_timeout']
                acquired = establishment_gate.acquire(timeout=evidence['writer_timeout'])
                note('writer_gate', acquired=acquired)
                if not acquired:
                    raise TimeoutError('fixture writer establishment gate elapsed')
                try:
                    remaining = writer_deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError('fixture writer establishment window elapsed')
                    writer = sqlite3.connect(app.path, timeout=remaining)
                    writer.execute('BEGIN IMMEDIATE')
                    writer_established.set()
                    note('writer_acquired', in_transaction=writer.in_transaction)
                finally:
                    establishment_gate.release()
                held.set()
                collided = busy.wait(1)
                note('sdk_busy', observed=collided)
                self.assertTrue(collided, "a real SQLite BUSY collision is required")
                writer.rollback()
                note('writer_released')
                result = task.wait(timeout=evidence['caller_timeout'])
                evidence['result'] = result
                self.assertEqual((result["status"], result["value"], result["attempt"]),
                                 ("succeeded", 16, 1))
                delivered_once = delivered.wait(evidence['callback_wait'])
                note('callback_wait', delivered=delivered_once)
                self.assertTrue(delivered_once)
                evidence['business_calls'] = call_log.read_text().splitlines()
                self.assertEqual(len(evidence['business_calls']), 1)
                self.assertEqual(len(received), 1)
                self.assertGreaterEqual(len(failures), 1)
                worker_errors = [item for item in app.health()["host"]["recent_errors"]
                                 if item["source"] == "worker"]
                evidence['worker_errors'] = worker_errors
                self.assertEqual(worker_errors, [])
        except BaseException as error:
            evidence['error'] = {'type': type(error).__name__, 'message': str(error),
                'traceback': traceback.format_exc()}
            raise
        finally:
            if writer is not None:
                writer.rollback()
                writer.close()
            held.set()
            evidence['busy_errors'] = [{'type': type(error).__name__, 'message': str(error),
                'sqlite_errorcode': getattr(error, 'sqlite_errorcode', None)} for error in failures]
            evidence['received'] = received
            for name, read in (('health', app.health), ('task', lambda: None if task is None else task.snapshot)):
                try:
                    evidence[name] = read()
                except Exception as error:
                    evidence[name] = {'error_type': type(error).__name__, 'error': str(error)}
            path = self.root/'evidence.json'
            path.write_text(json.dumps(evidence, indent=2), encoding='utf-8')
            print('public_admission_contention_evidence=' + str(path), flush=True)

    def test_startup_expiry_classifies_without_business_and_releases_capacity(self):
        import traceback

        runtime, marker = self.runtime(startup=.25)
        ready, held, busy, failures = self.contend(runtime)
        classified = threading.Event()
        evidence = {'test': self.id(), 'interpreter': sys.executable,
            'task_timeout': 5, 'startup_timeout': .25, 'phases': [],
            'diagnostic_errors': []}
        results, errors = [], []
        classified_results = []
        driver = healthy = None

        def error_fact(error):
            return {'type': type(error).__name__, 'message': str(error),
                'traceback': ''.join(traceback.format_exception(type(error), error, error.__traceback__)),
                'sqlite_errorcode': getattr(error, 'sqlite_errorcode', None),
                'sqlite_errorname': getattr(error, 'sqlite_errorname', None)}

        def diagnostic(operation):
            try:
                operation()
            except BaseException as error:
                try:
                    evidence['diagnostic_errors'].append(error_fact(error))
                except BaseException:
                    pass

        def supplied_fact(value):
            if hasattr(value, 'to_dict'):
                return supplied_fact(value.to_dict())
            if isinstance(value, dict):
                return {key: supplied_fact(item) for key, item in value.items()}
            if isinstance(value, (list, tuple)):
                return [supplied_fact(item) for item in value]
            if value is None or isinstance(value, (str, int, float, bool)):
                return value
            return {'supplied_type': type(value).__name__,
                'supplied_module': type(value).__module__}

        def traced(name, call, *args, **kwargs):
            phase = {'stage': name, 'began': time.monotonic(),
                'thread': threading.current_thread().name}
            diagnostic(lambda: phase.update(arguments=supplied_fact(args), options=supplied_fact(kwargs)))
            diagnostic(lambda: evidence['phases'].append(phase))
            try:
                result = call(*args, **kwargs)
                def returned():
                    if name == 'prepare_admission':
                        envelope, error, deadline = result
                        phase['result'] = {'envelope': None if envelope is None else envelope.to_dict(),
                            'error': error, 'original_deadline': deadline}
                    else:
                        phase['result'] = supplied_fact(result)
                diagnostic(returned)
                return result
            except BaseException as error:
                diagnostic(lambda: phase.update(error=error_fact(error)))
                raise
            finally:
                diagnostic(lambda: phase.update(returned=time.monotonic()))

        original_outcome = runtime._outcome_result
        original_admission = runtime._prepare_handler_admission
        original_sample = runtime.kernel._sample_budget

        def outcome(*args):
            value = traced('classified_outcome', original_outcome, *args)
            classified_results.append(value)
            classified.set()
            return value

        with patch.object(runtime, '_outcome_result', outcome), \
                patch.object(runtime, '_prepare_handler_admission',
                    lambda *args, **kwargs: traced('prepare_admission', original_admission, *args, **kwargs)), \
                patch.object(runtime.kernel, '_sample_budget',
                    lambda *args, **kwargs: traced('sample_budget', original_sample, *args, **kwargs)):
            try:
                identifier = self.submit(runtime, "expired-admission")
                driver, results, errors = self.drive(runtime, identifier)
                self.assertTrue(ready.wait(2))
                writer = self.writer(runtime.kernel.db_path)
                held.set()
                self.assertTrue(busy.wait(1))
                self.assertTrue(classified.wait(1), "admission retried beyond its original startup window")
                self.assertFalse(marker.exists())
                # Durable terminal publication needs the writer; releasing it must
                # publish the already classified failure, without another admission.
                writer.rollback()
                driver.join(2)
                self.assertFalse(driver.is_alive())
                self.assertEqual(errors, [])
                diagnostic(lambda: evidence.update(first_return=results[0].to_dict()))
                self.assertIn(results[0].state, {"running", "failed"})
                settlement_deadline = time.monotonic() + 10
                def bounded_snapshot():
                    remaining = max(.001, settlement_deadline - time.monotonic())
                    with runtime.kernel._control_lock(remaining):
                        return runtime.kernel.get(identifier)
                settled = bounded_snapshot()
                settlement_reports = []
                while settled.state == "running" and time.monotonic() < settlement_deadline:
                    settlement_reports.extend(runtime.recover_completions(
                        timeout_seconds=min(2, max(.001, settlement_deadline - time.monotonic())),
                        max_record_bytes=512 * 1024))
                    settled = bounded_snapshot()
                diagnostic(lambda: evidence.update(settlement_reports=settlement_reports,
                    settled_result=settled.to_dict()))
                self.assertEqual(settled.state, "failed")
                self.assertEqual(settled.result.error.code, "entry_admission_timeout")
                self.assertEqual(len(classified_results), 1)
                self.assertEqual(settled.result.to_dict(), classified_results[0].to_dict())
                self.assertFalse(marker.exists())
                healthy = self.submit(runtime, "healthy")
                successor = traced('healthy_run_once', runtime.run_once, execution_id=healthy)
                diagnostic(lambda: evidence.update(healthy_result=successor.to_dict()))
                self.assertEqual(successor.state, "succeeded", evidence.get("healthy_result"))
                self.assertGreaterEqual(len(failures), 1)
            except BaseException as error:
                diagnostic(lambda: evidence.update(original_error=error_fact(error)))
                raise
            finally:
                # Copy already supplied facts after the original calls. No extra
                # execution-budget sampling or storage work precedes an assertion.
                diagnostic(lambda: evidence.update(
                    driver_alive=driver is not None and driver.is_alive(),
                    original_results=[item.to_dict() for item in results],
                    original_errors=[error_fact(error) for error in errors],
                    busy_errors=[error_fact(error) for error in failures],
                    marker_exists_before_cleanup=marker.exists(),
                    runtime_closed=runtime._closed, healthy_execution_id=healthy))
                diagnostic(lambda: (self.root / 'startup-capacity-before-cleanup.json').write_text(
                    json.dumps(evidence, indent=2), encoding='utf-8'))

    def test_forward_jump_then_rollback_preserves_inherited_run_time(self):
        base = time.time()
        wall = [base]
        runtime, _ = self.runtime(now=lambda: wall[0], startup=2)
        control = runtime.kernel.register_run_control("clock", max_claims=1, deadline_at=base + 10)
        runtime.kernel.set_run_control("clock", expected_epoch=control["control_epoch"],
                                       state="active", generation=1)
        identifier = self.submit(runtime, "clock", managed=True)
        ready, held, busy, _ = self.contend(runtime)
        jumped = threading.Event()
        resume = threading.Event()
        self.addCleanup(resume.set)
        captured = []
        original_sample = runtime.kernel._sample_budget

        def after_guarded_sample(*args, **kwargs):
            envelope = original_sample(*args, **kwargs)
            if envelope.checkpoint.wall_at >= base + 6:
                captured.append(envelope.to_dict())
                jumped.set()
                if not resume.wait(1):
                    raise AssertionError("guarded sample was not released before original startup expiry")
            return envelope

        runtime.kernel._sample_budget = after_guarded_sample
        driver, results, errors = self.drive(runtime, identifier)
        self.assertTrue(ready.wait(2))
        writer = self.writer(runtime.kernel.db_path)
        held.set()
        self.assertTrue(busy.wait(1))
        wall[0] = base + 6
        writer.rollback()
        self.assertTrue(jumped.wait(1))
        wall[0] = base
        resume.set()
        driver.join(2)
        self.assertFalse(driver.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(results[0].state, "succeeded")
        view = results[0].result.value
        self.assertLessEqual(view["remaining_work_seconds"], 4)
        self.assertEqual(view["limiting_source"], "run")
        self.assertGreaterEqual(captured[0]["checkpoint"]["wall_at"], base + 6)

    def test_expired_run_during_writer_contention_never_invokes_business(self):
        base = time.time()
        wall = [base]
        runtime, marker = self.runtime(now=lambda: wall[0], startup=2)
        control = runtime.kernel.register_run_control("deadline", max_claims=1, deadline_at=base + 10)
        runtime.kernel.set_run_control("deadline", expected_epoch=control["control_epoch"],
                                       state="active", generation=1)
        identifier = self.submit(runtime, "deadline", managed=True)
        ready, held, busy, _ = self.contend(runtime)
        driver, results, errors = self.drive(runtime, identifier)
        self.assertTrue(ready.wait(2))
        writer = self.writer(runtime.kernel.db_path)
        held.set()
        self.assertTrue(busy.wait(1))
        wall[0] = base + 11
        writer.rollback()
        driver.join(2)
        self.assertFalse(driver.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(results[0].state, "timed_out")
        error = results[0].result.error
        self.assertEqual(error.code, "execution_deadline_exhausted")
        self.assertEqual(error.message, "managed Run deadline has elapsed")
        self.assertEqual(error.details["limiting_source"], "run")
        self.assertEqual(error.details["phase"], "entry_authority")
        self.assertEqual(error.details["cause"], "CASConflictError")
        self.assertEqual(error.details["deadline"], {
            "source": "run", "deadline_at": base + 10, "observed_at": base + 11})
        self.assertFalse(marker.exists())

    def test_unmarked_or_invalid_deadline_facts_do_not_relabel_cas_conflicts(self):
        markers = (None, {"source": "tool", "deadline_at": 1, "observed_at": 2},
            {"source": "run", "deadline_at": True, "observed_at": 2},
            {"source": "run", "deadline_at": 1, "observed_at": float("inf")},
            {"source": "run", "deadline_at": 2, "observed_at": 1})
        for index, marker in enumerate(markers):
            with self.subTest(marker=marker):
                runtime, business = self.runtime()
                identifier = self.submit(runtime, "unmarked-deadline-" + str(index))
                raw = CASConflictError("managed Run deadline has elapsed")
                raw._budget_deadline = marker
                with patch.object(runtime.kernel, "_prepare_handler_entry", side_effect=raw):
                    result = runtime.run_once(execution_id=identifier)
                self.assertEqual(result.state, "failed")
                self.assertEqual(result.result.error.code, "entry_admission_failed")
                self.assertEqual(result.result.error.message, str(raw))
                self.assertEqual(result.result.error.details["cause"], "CASConflictError")
                self.assertFalse(business.exists())
                runtime.close()

    @unittest.skipUnless(sys.platform == "linux", "requires POSIX process containment")
    def test_process_restore_uses_remaining_original_startup_window(self):
        runtime, marker = self.runtime(mode="process", startup=1.2,
                                       handler=self.SlowRestoreHandler())
        identifier = self.submit(runtime, "slow-restore")
        original = runtime.kernel._prepare_handler_entry

        def delayed_admission(lease, **kwargs):
            # Spend part of the original startup window before process
            # creation without introducing an unrelated SQLite writer that
            # could interrupt the supervisor's budget-clock capture.
            time.sleep(.85)
            return original(lease, **kwargs)

        with patch.object(runtime.kernel, "_prepare_handler_entry", side_effect=delayed_admission):
            result = runtime.run_once(execution_id=identifier)
        self.assertEqual(result.state, "failed", result.to_dict())
        self.assertEqual(result.result.error.code, "handler_process_start_failure", result.to_dict())
        self.assertFalse(marker.exists())

    def test_stop_interrupts_pending_admission_without_business(self):
        runtime, marker = self.runtime(startup=2)
        ready, held, busy, _ = self.contend(runtime)
        identifier = self.submit(runtime, "stopped")
        driver, results, errors = self.drive(runtime, identifier)
        self.assertTrue(ready.wait(2))
        writer = self.writer(runtime.kernel.db_path)
        held.set()
        self.assertTrue(busy.wait(1))
        runtime.request_stop()
        writer.rollback()
        driver.join(2)
        self.assertFalse(driver.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(results[0].state, "running")
        self.assertFalse(marker.exists())
        self.assertTrue(runtime._thread_slots.acquire(blocking=False))
        runtime._thread_slots.release()

    def test_cancellation_before_admission_ack_never_invokes_business(self):
        runtime, marker = self.runtime(startup=2)
        ready, held, _, _ = self.contend(runtime)
        identifier = self.submit(runtime, "cancelled-admission")
        driver, results, errors = self.drive(runtime, identifier)
        self.assertTrue(ready.wait(2))
        running = runtime.kernel.get(identifier)
        runtime.cancel(identifier, expected_revision=running.revision)
        held.set()
        driver.join(2)
        self.assertFalse(driver.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(results[0].state, "cancelled")
        self.assertFalse(marker.exists())
        healthy = self.submit(runtime, "after-cancel")
        self.assertEqual(runtime.run_once(execution_id=healthy).state, "succeeded")


if __name__ == "__main__":
    unittest.main()
