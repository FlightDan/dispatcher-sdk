"""Factual completion clocks survive real writer locks without new authority."""
import contextlib
from dataclasses import replace
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk._inspection import InspectionBudgetExceeded
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel import completion_clock as completion_clock_module
from dispatcher_sdk.execution_kernel.completion_clock import capture_completion_time
from dispatcher_sdk.execution_kernel.completion_clock import resolve_completion_time
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel
from tests._acceptance_evidence import retained_directory


class CompletionClockTests(unittest.TestCase):
    def setUp(self):
        self.root = retained_directory("sdk-completion-clock-")
        self.wall = [time.time()]
        self.wall_calls = 0

        def now():
            self.wall_calls += 1
            return self.wall[0]

        self.kernel = SQLiteKernel(self.root / "kernel.sqlite3", now=now)
        self.addCleanup(self.kernel.close)
        self.command = ExecutionCommandV2("original", "original", "clock-proof", "clock-proof",
            None, "work", 1, RetryPolicy(), 10, {})
        self.kernel.submit(self.command)
        self.lease = self.kernel.claim_and_start("owner", execution_id="original")
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(
            10, origin_id="execution:original")
        self.envelope = self.kernel.confirm_handler_entry(self.lease, envelope)
        self.context = SimpleNamespace(_kernel=self.kernel, lease=self.lease,
            _budget_envelope=self.envelope)
        self.evidence = {"test": self.id(), "records": []}

    def tearDown(self):
        path = self.root / "evidence.json"
        path.write_text(json.dumps(self.evidence, indent=2), encoding="utf-8")
        print("completion_clock_evidence=" + str(path), flush=True)

    def floor(self):
        return self.kernel._connection.execute(
            "SELECT watermark FROM kernel_clock WHERE singleton=1").fetchone()[0]

    def owned_capture(self, context=None, *, captured=True):
        context = self.context if context is None else context
        owner = _KernelBudgetCapture(self.kernel, context.lease.execution_id)
        token = self.kernel._begin_budget_sample(context.lease.execution_id, _owner=owner)
        # Execute the real SDK protocol's captured callback with an actual
        # native sample; no acknowledgement or business is synthesized.
        original_wall = self.wall[0]
        self.wall[0] += 1
        try:
            envelope = context._budget_envelope.recheckpoint(sample=sample_clock(
                wall_time=self.kernel._wall_time()))
        finally:
            self.wall[0] = original_wall
        if captured:
            owner._captured(token, envelope)
        context._budget_capture = owner
        return owner, token, envelope

    def finish_owned_capture(self, owner, token, envelope):
        if owner._pending is not None and owner._pending[1] is None:
            owner._captured(token, envelope)
        owner.finish_pending(envelope, timeout_seconds=.1)

    def capture_oversized_scalar_rejection(self, capture, record):
        """Retry only an attributed capture timeout, within the fixture bound."""
        started = time.monotonic()
        deadline = started + .5
        attempts = record.setdefault("attempts", [])
        record["retry_window_seconds"] = .5
        try:
            for number in range(1, 4):
                call_started = time.monotonic()
                try:
                    completed_at = capture(self.context, timeout_seconds=.1)
                except BaseException as error:
                    proof = getattr(error, "_completion_clock_proof", None)
                    attributed_timeout = (
                        isinstance(error, InspectionBudgetExceeded)
                        and error.__cause__ is None
                        and getattr(error, "_completion_clock_retryable", False) is True
                        and type(proof) is dict
                        and proof.get("lease") == self.lease.to_dict()
                        and proof.get("timeout_seconds") == .1)
                    attempts.append({
                        "number": number,
                        "timeout_seconds": .1,
                        "outcome": "raised",
                        "error_type": type(error).__name__,
                        "error": str(error),
                        "cause_type": (None if error.__cause__ is None
                            else type(error.__cause__).__name__),
                        "capture_attributed_timeout": attributed_timeout,
                        "elapsed_seconds": max(0., time.monotonic() - call_started),
                    })
                    if isinstance(error, StorageIsolationError) and error.__cause__ is None:
                        return error
                    if (attributed_timeout and number < 3
                            and time.monotonic() + .1 <= deadline):
                        continue
                    raise
                else:
                    attempts.append({
                        "number": number,
                        "timeout_seconds": .1,
                        "outcome": "returned_without_rejection",
                        "completed_at": completed_at,
                        "elapsed_seconds": max(0., time.monotonic() - call_started),
                    })
                    raise AssertionError(
                        "oversized SQL scalar capture returned a completion time without rejection")
            raise AssertionError("bounded oversized scalar retry loop exhausted without an error")
        finally:
            record["retry_elapsed_seconds"] = max(0., time.monotonic() - started)

    def rollback_journal_writer(self):
        # This real storage-topology fixture permits only the mode change;
        # production capture neither changes journal mode nor installs DML.
        connection = self.kernel._connection
        connection.set_authorizer(lambda *args: sqlite3.SQLITE_OK)
        try:
            self.assertEqual("delete", connection.execute("PRAGMA journal_mode=DELETE").fetchone()[0])
        finally:
            connection.set_authorizer(self.kernel._authorizer)
        writer = sqlite3.connect(self.kernel.db_path, timeout=0, check_same_thread=False)
        writer.execute("BEGIN EXCLUSIVE")
        self.addCleanup(writer.close)
        self.addCleanup(writer.rollback)
        return writer

    def test_actual_shared_kernel_lock_does_not_block_original_return_snapshot(self):
        before = self.floor()
        results, errors = [], []
        done = threading.Event()
        calls_before = self.wall_calls

        def capture():
            try:
                results.append(capture_completion_time(self.context))
            except BaseException as error:
                errors.append(repr(error))
            finally:
                done.set()

        with self.kernel._lock:
            worker = threading.Thread(target=capture)
            worker.start()
            self.assertTrue(done.wait(.3), "capture waited on the held Kernel RLock")
        worker.join(1)
        self.assertEqual([], errors)
        self.assertEqual(1, len(results))
        self.assertGreaterEqual(results[0], before)
        self.assertEqual(1, self.wall_calls - calls_before)
        self.assertEqual(before, self.floor())
        self.evidence["records"].append({"held_kernel_lock": True, "completed_at": results[0],
            "watermark_before": before, "watermark_after": self.floor(), "wall_samples": 1})

    def test_actual_committed_expiry_floor_survives_wall_rollback_without_mutation(self):
        original_wall = self.wall[0]
        self.wall[0] = self.lease.expires_at + 1
        self.kernel.submit(replace(self.command, execution_id="clock-witness", idempotency_key="clock-witness"))
        committed = self.floor()
        self.wall[0] = original_wall
        completed_at = capture_completion_time(self.context)
        self.assertGreater(completed_at, self.lease.expires_at)
        self.assertGreaterEqual(completed_at, committed)
        self.assertEqual(committed, self.floor())
        self.evidence["records"].append({"committed_watermark": committed,
            "rolled_back_wall": original_wall, "completed_at": completed_at,
            "original_lease_expiry": self.lease.expires_at})

    def test_actual_pending_original_sample_remains_unknown_and_unchanged(self):
        token = self.kernel._begin_budget_sample("original")
        before = self.floor()
        try:
            with self.assertRaisesRegex(BudgetClockUnknownError, "budget_clock_sample_unresolved:sampling") as caught:
                capture_completion_time(self.context)
            self.assertIs(type(caught.exception), BudgetClockUnknownError)
            row = self.kernel._connection.execute(
                "SELECT token,reason FROM kernel_budget_samples WHERE execution_id='original'").fetchone()
            self.assertEqual((token, "sampling"), tuple(row))
            self.assertEqual(before, self.floor())
        finally:
            self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_guard_refusal_retains_original_proof_only_after_physical_reader_close(self):
        from dispatcher_sdk import storage_connection

        token = self.kernel._begin_budget_sample("original")
        factory = completion_clock_module._connect_reservation
        physical_close = storage_connection._ParticipatingConnection.close
        readers, closed = [], []
        refuse_close = [False]

        def opened(*args, **kwargs):
            reader = factory(*args, **kwargs)
            readers.append(reader)
            return reader

        def close(reader):
            if reader in readers and refuse_close[0]:
                raise OSError("original reader physical close failed")
            physical_close(reader)
            if reader in readers:
                closed.append(reader)

        try:
            with patch.object(completion_clock_module, "_connect_reservation", side_effect=opened), \
                    patch.object(storage_connection._ParticipatingConnection, "close", close):
                before = self.wall_calls
                with self.assertRaises(BudgetClockUnknownError) as successful_close:
                    capture_completion_time(self.context)
                proof = successful_close.exception._completion_clock_proof
                self.assertEqual(self.lease.to_dict(), proof["lease"])
                self.assertEqual(self.envelope.to_dict(), proof["budget_envelope"])
                self.assertEqual(self.wall[0], proof["sample"]["wall_at"])
                self.assertEqual(1, self.wall_calls - before)
                self.assertEqual(readers, closed)
                with self.assertRaises(sqlite3.ProgrammingError):
                    readers[0].execute("SELECT 1")

                refuse_close[0] = True
                with self.assertRaises(BudgetClockUnknownError) as failed_close:
                    capture_completion_time(self.context)
                self.assertIsInstance(failed_close.exception.__cause__, OSError)
                self.assertFalse(hasattr(failed_close.exception, "_completion_clock_proof"))
                self.assertEqual(1, readers[-1].execute("SELECT 1").fetchone()[0])
                self.evidence["records"].append({"retained_proof": proof,
                    "failed_close_error": str(failed_close.exception.__cause__),
                    "failed_close_published_proof": False})
        finally:
            for reader in readers:
                physical_close(reader)
            self.kernel._finish_budget_sample(token, "original", self.envelope)

    @unittest.skipUnless(__import__('os').name == 'posix', 'requires forked worker')
    def test_real_worker_entry_failure_keeps_its_original_error(self):
        import multiprocessing
        from dispatcher_sdk.execution_kernel import _process_runtime as process_runtime
        parent, child = multiprocessing.get_context('fork').Pipe(duplex=True)
        marker = self.root / 'handler-entered'
        original_read = completion_clock_module._read_floor
        first_refusal = None
        startup_deadline = time.monotonic() + 3

        def fail_entry(*_args, **_kwargs):
            raise RuntimeError('entry packet unavailable')

        def read_floor(*args, **kwargs):
            nonlocal first_refusal
            if kwargs.get('_serialized_guard_signal') and kwargs.get('owned_token') is not None:
                now = time.monotonic()
                if first_refusal is None:
                    first_refusal = now
                if now < first_refusal + .16:
                    raise completion_clock_module._CompletionSamplingGuardPending(
                        'budget_clock_sample_unresolved:sampling')
            return original_read(*args, **kwargs)

        def handler(_payload, _context):
            marker.touch()

        def run_worker():
            parent.close()
            with patch.object(completion_clock_module, '_read_floor', side_effect=read_floor):
                process_runtime._worker_entry(str(self.root / 'kernel.sqlite3'),
                    handler, self.command, self.lease, None, child,
                    budget_envelope=self.envelope,
                    service_spec={'_entry_startup_deadline': startup_deadline})
            child.close()
        worker = multiprocessing.get_context('fork').Process(target=run_worker)
        try:
            with patch.object(process_runtime, '_confirmed_entry_packet', side_effect=fail_entry):
                worker.start()
                child.close()
                self.assertTrue(parent.poll(3))
                self.assertEqual(process_runtime._receive_packet(parent)['kind'], 'worker_ready')
                process_runtime._send_packet(parent, {'kind': 'invoke'})
                self.assertTrue(parent.poll(3))
                packet = process_runtime._receive_packet(parent)
                self.assertEqual(packet['kind'], 'worker_completed', packet)
                actual = json.loads(packet['outcome_json'])
                self.assertEqual(actual['code'], 'handler_error')
                self.assertEqual(actual['message'], 'entry packet unavailable')
                self.assertIs(actual.get('completion_time_known'), True, actual)
                self.assertLess(time.monotonic(), startup_deadline)
                self.assertFalse(marker.exists())
                self.assertEqual(process_runtime._budget_outcome(actual, self.envelope)['code'],
                                 'handler_error')
                worker.join(3)
                self.assertFalse(worker.is_alive())
        finally:
            parent.close()
            if worker.pid is not None and worker.is_alive():
                worker.terminate()
                worker.join(3)

    def test_process_budget_view_requires_exact_completion_timestamp(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _budget_outcome
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint, DeadlineConstraint
        checkpoint = ClockCheckpoint(100, 1, 'test-domain')
        envelope = BudgetEnvelope((DeadlineConstraint('execution:test', 'execution', 101),), checkpoint,
                                  started_at=100)
        view = envelope.view(sample=checkpoint).to_dict()
        entry = {'budget_envelope': envelope.to_dict(), 'started_at': 100}
        outcome = {'kind': 'ok', 'value': 'business result', 'budget_envelope': envelope.to_dict(),
                   'completion_time_known': True, 'completed_at': 102,
                   '_sdk_completion_budget_view': view}
        rejected = _budget_outcome(outcome, envelope, entry)
        self.assertEqual(rejected['code'], 'budget_clock_unknown')
        self.assertTrue(rejected['control_error'])
        self.assertEqual(rejected['details']['business_outcome'], outcome)
        unverified_failure = {'kind': 'error', 'code': 'handler_process_exit', 'retryable': False}
        self.assertEqual(_budget_outcome(unverified_failure, envelope, entry)['code'],
                         'budget_clock_unknown')
        valid = _budget_outcome({**outcome, 'completed_at': 100}, envelope, entry)
        self.assertEqual(valid['kind'], 'ok')
        missing_entry = _budget_outcome({**outcome, 'completed_at': 100}, envelope)
        self.assertEqual(missing_entry['code'], 'budget_clock_unknown')
        for absent_view in ({key: value for key, value in outcome.items()
                             if key != '_sdk_completion_budget_view'},
                            {**outcome, '_sdk_completion_budget_view': None}):
            missing = _budget_outcome(absent_view, envelope, entry)
            self.assertEqual(missing['code'], 'budget_clock_unknown')
            self.assertEqual(missing['details']['business_outcome'], absent_view)
        huge = _budget_outcome({**outcome, 'completed_at': 10**400}, envelope, entry)
        self.assertEqual(huge['code'], 'budget_clock_unknown')
        malformed = _budget_outcome({**outcome, 'budget_envelope': {}}, envelope, entry)
        self.assertEqual(malformed['code'], 'budget_clock_unknown')
        incompatible_envelope = BudgetEnvelope(envelope.constraints,
            ClockCheckpoint(100, 1, 'another-domain'), started_at=100)
        incompatible = _budget_outcome({**outcome, 'budget_envelope': incompatible_envelope.to_dict()},
                                       envelope, entry)
        self.assertEqual(incompatible['code'], 'budget_clock_unknown')
        pre_entry = {**outcome, 'kind': 'error', 'code': 'worker_entry_failed'}
        self.assertEqual(_budget_outcome(pre_entry, envelope)['code'], 'worker_entry_failed')
        self.assertEqual(_budget_outcome({**pre_entry, 'budget_envelope': {}}, envelope)['code'],
                         'worker_entry_failed')
        self.assertEqual(_budget_outcome({'kind': 'ok'}, None)['code'],
                         'budget_clock_unknown')
        timeout = {'kind': 'timeout', 'effect_ids': []}
        self.assertEqual(_budget_outcome(timeout, envelope, entry)['kind'], 'timeout')

    def test_original_budget_view_rounds_completion_floor_up_at_deadline(self):
        from dispatcher_sdk.execution_kernel import _process_runtime
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint, DeadlineConstraint
        initial = ClockCheckpoint(1e16, 1, 'test-domain')
        sample = ClockCheckpoint(1e16, 2, 'test-domain')
        deadline = 1e16 + 2
        envelope = BudgetEnvelope((DeadlineConstraint('execution:test', 'execution', deadline),), initial)
        observation = completion_clock_module._CompletionObservation(deadline, sample, envelope, self.lease)
        outcome = {'kind': 'ok'}
        with patch.object(_process_runtime, '_capture_completion_observation', return_value=observation):
            _process_runtime._capture_completion_time(outcome, self.context)
        view = outcome['_sdk_completion_budget_view']
        self.assertEqual(view['observed_at'], deadline)
        self.assertEqual(view['remaining_work_seconds'], 0)

    def test_original_budget_view_precedes_completion_read_crossing_deadline(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        envelope = self.envelope.enter_handler(.05, origin_id='execution:short',
            sample=sample_clock(wall_time=self.wall[0]))
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=envelope)
        self.addCleanup(context.close)
        original = completion_clock_module._read_floor
        def slow_read(*args, **kwargs):
            time.sleep(.07)
            return original(*args, **kwargs)
        outcome = {'kind': 'ok', 'value': 'real return'}
        with patch.object(completion_clock_module, '_read_floor', side_effect=slow_read):
            _capture_completion_time(outcome, context)
        self.assertTrue(outcome['completion_time_known'])
        self.assertGreater(outcome['_sdk_completion_budget_view']['remaining_work_seconds'], 0)
        later = envelope.view(sample=sample_clock(wall_time=self.wall[0]))
        self.assertLessEqual(later.remaining_work_seconds, 0)

    def test_initial_capture_rejects_watermark_committed_after_return_sample(self):
        original = completion_clock_module._connect_reservation
        committed = []
        def after_sample(*args, **kwargs):
            self.wall[0] += 1
            with self.kernel._transaction() as (_writer, timestamp):
                committed.append(timestamp)
            return original(*args, **kwargs)
        with patch.object(completion_clock_module, "_connect_reservation", side_effect=after_sample):
            with self.assertRaisesRegex(BudgetClockUnknownError,
                    "completion_clock_original_floor_unproven") as caught:
                capture_completion_time(self.context)
        diagnostic = completion_clock_module._completion_clock_diagnostic(caught.exception)
        self.assertIn(diagnostic['reason'], ('floor_without_ack', 'floor_above_ack'))
        self.assertGreater(diagnostic['observed_floor'], diagnostic['sample_wall_at'])
        self.assertEqual(len(committed), 1)
        self.assertEqual(self.floor(), committed[0])

    def test_native_normalized_return_serializes_sample_with_intervening_writer(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        begin = self.kernel._begin_budget_sample
        committed = []

        def after_arm(*args, **kwargs):
            token = begin(*args, **kwargs)
            self.wall[0] += 1
            with self.kernel._transaction() as (_connection, timestamp):
                committed.append(timestamp)
            return token

        outcome = {'kind': 'ok', 'value': 'normalized native result'}
        with patch.object(self.kernel, '_begin_budget_sample', side_effect=after_arm):
            _capture_completion_time(outcome, context, serialized=True)
        self.assertTrue(outcome['completion_time_known'])
        self.assertGreaterEqual(outcome['completed_at'], committed[0])
        self.assertEqual('normalized native result', outcome['value'])
        self.assertEqual('running', self.kernel.get(self.lease.execution_id).state)
        self.assertIsNotNone(context._return_budget_capture._published)

    def test_native_capture_failure_before_sample_remains_unknown_and_can_close(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        outcome = {'kind': 'ok', 'value': 'retained only'}
        with patch.object(self.kernel, '_finish_budget_sample', side_effect=TimeoutError('blocked')):
            _capture_completion_time(outcome, context, serialized=True)
        self.assertFalse(outcome['completion_time_known'])
        self.assertNotIn('completed_at', outcome)
        self.assertEqual('running', self.kernel.get(self.lease.execution_id).state)
        self.assertFalse(context._return_budget_capture._serialized_sample_started)
        context.close()
        self.assertIsNone(context._return_budget_capture._pending)

    def test_native_capture_waits_for_foreign_sampler_ack_without_clearing_it(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        foreign, token, fact = self.owned_capture()
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        blocked = threading.Event()
        acknowledged = threading.Event()
        errors = []
        begin = self.kernel._begin_budget_sample
        def observed_begin(*args, **kwargs):
            try:
                return begin(*args, **kwargs)
            except BudgetClockUnknownError:
                blocked.set()
                raise
        def publish_foreign():
            try:
                if not blocked.wait(1):
                    raise AssertionError('capture did not observe foreign marker')
                foreign.finish_pending(fact, timeout_seconds=1.0)
                acknowledged.set()
            except BaseException as error:
                errors.append(error)
        publisher = threading.Thread(target=publish_foreign)
        publisher.start()
        try:
            outcome = {'kind': 'ok'}
            with patch.object(self.kernel, '_begin_budget_sample', side_effect=observed_begin):
                _capture_completion_time(outcome, context, serialized=True,
                                         work_deadline=time.monotonic() + 1.0)
            self.assertTrue(outcome['completion_time_known'], outcome)
            self.assertTrue(acknowledged.is_set())
            self.assertEqual(errors, [])
            self.assertIsNotNone(foreign._published)
            self.assertIsNone(foreign._pending)
        finally:
            blocked.set()
            publisher.join(2)
        self.assertFalse(publisher.is_alive())

    def test_native_capture_does_not_retire_foreign_unresolved_sampler(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        foreign, token, fact = self.owned_capture()
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        outcome = {'kind': 'ok'}
        _capture_completion_time(outcome, context, serialized=True)
        self.assertFalse(outcome['completion_time_known'])
        self.assertIn('budget_clock_sample_unresolved:sampling', outcome['completion_time_error'])
        self.assertEqual(foreign._pending, (token, fact))
        self.assertFalse(context._return_budget_capture._serialized_sample_started)
        self.assertIsNone(context._return_budget_capture._pending)
        self.assertEqual([tuple(row) for row in self.kernel._connection.execute(
            'SELECT token FROM kernel_budget_samples')], [(token,)])
        self.finish_owned_capture(foreign, token, fact)

    def test_native_capture_retries_contention_without_replacing_marker(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        for phase in ('begin', 'finish'):
            with self.subTest(phase=phase):
                context = HandlerContext(self.command, self.lease,
                    HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
                self.addCleanup(context.close)
                try:
                    method = '_begin_budget_sample' if phase == 'begin' else '_finish_budget_sample'
                    original = getattr(self.kernel, method)
                    calls = []
                    def once(*args, **kwargs):
                        calls.append(args)
                        if len(calls) == 1:
                            raise sqlite3.OperationalError('database is locked')
                        return original(*args, **kwargs)
                    outcome = {'kind': 'ok', 'value': phase}
                    with patch.object(self.kernel, method, side_effect=once):
                        _capture_completion_time(outcome, context, serialized=True,
                                                 work_deadline=time.monotonic() + 5)
                    self.assertTrue(outcome['completion_time_known'], outcome)
                    self.assertEqual(len(calls), 2)
                    if phase == 'finish':
                        self.assertEqual(calls[0][0], calls[1][0])
                    self.assertIsNotNone(context._return_budget_capture._published)
                finally:
                    context.close()

    def test_native_capture_multiple_control_windows_share_original_cutoff(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        writer = sqlite3.connect(self.root / 'kernel.sqlite3', check_same_thread=False)
        writer.execute('BEGIN IMMEDIATE')
        admission_failed = threading.Event()
        release_errors = []
        begin = self.kernel._begin_budget_sample
        attempts = []
        def observed_begin(*args, **kwargs):
            attempts.append(kwargs['timeout_seconds'])
            try:
                return begin(*args, **kwargs)
            except sqlite3.OperationalError:
                admission_failed.set()
                raise
        def release_writer():
            try:
                if not admission_failed.wait(1):
                    raise AssertionError('first control window did not exhaust')
                writer.rollback()
            except BaseException as error:
                release_errors.append(error)
        releaser = threading.Thread(target=release_writer)
        releaser.start()
        cutoff = time.monotonic() + .5
        try:
            outcome = {'kind': 'ok'}
            with patch.object(self.kernel, '_begin_budget_sample', side_effect=observed_begin):
                _capture_completion_time(outcome, context, serialized=True, work_deadline=cutoff)
            self.assertTrue(outcome['completion_time_known'], outcome)
            self.assertGreaterEqual(len(attempts), 2)
            self.assertTrue(all(0 < value <= .1 for value in attempts))
            self.assertLess(time.monotonic(), cutoff)
            self.assertEqual(release_errors, [])
        finally:
            admission_failed.set()
            releaser.join(2)
            writer.close()
        self.assertFalse(releaser.is_alive())

    def test_native_capture_elapsed_expiry_prevents_another_attempt(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        advanced = [False]
        real_sample = completion_clock_module.sample_clock
        def elapsed_sample(*args, **kwargs):
            sample = real_sample(*args, **kwargs)
            return replace(sample, elapsed_at=sample.elapsed_at + 20) if advanced[0] else sample
        def blocked(*args, **kwargs):
            advanced[0] = True
            raise sqlite3.OperationalError('database is locked')
        outcome = {'kind': 'ok'}
        with patch.object(completion_clock_module, 'sample_clock', side_effect=elapsed_sample), \
                patch.object(self.kernel, '_begin_budget_sample', side_effect=blocked) as begin:
            _capture_completion_time(outcome, context, serialized=True,
                work_deadline=time.monotonic() + 5)
        self.assertFalse(outcome['completion_time_known'])
        self.assertEqual(begin.call_count, 1)
        self.assertFalse(context._return_budget_capture._serialized_sample_started)
        self.assertIsNone(context._return_budget_capture._pending)

    def test_native_capture_does_not_retry_cleanup_failure_cause(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        def cleanup_failure(*args, **kwargs):
            try:
                raise StorageIsolationError('original authority failure')
            except StorageIsolationError as original:
                raise sqlite3.OperationalError('database is locked') from original
        outcome = {'kind': 'ok'}
        with patch.object(self.kernel, '_begin_budget_sample', side_effect=cleanup_failure) as begin:
            _capture_completion_time(outcome, context, serialized=True)
        self.assertFalse(outcome['completion_time_known'])
        self.assertEqual(begin.call_count, 1)

    def test_retained_budget_fact_does_not_retry_cleanup_failure_cause(self):
        capture = completion_clock_module._KernelBudgetCapture(self.kernel, self.lease.execution_id)
        capture._pending = ('retained-token', self.envelope)
        original = StorageIsolationError('original authority failure')
        cleanup = sqlite3.OperationalError('database is locked')
        cleanup.__cause__ = original
        with patch.object(self.kernel, '_finish_budget_sample', side_effect=cleanup) as finish:
            with self.assertRaises(sqlite3.OperationalError) as caught:
                capture.finish_pending(self.envelope, timeout_seconds=.1)
        self.assertIs(caught.exception.__cause__, original)
        self.assertEqual(finish.call_count, 1)
        self.assertEqual(capture._pending, ('retained-token', self.envelope))

    def test_native_capture_real_writer_contention_stays_within_original_bound(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        # A separate connection owns the actual SQLite write lock. No wall
        # sample can be produced while admission is unavailable.
        writer = sqlite3.connect(self.root / "kernel.sqlite3")
        try:
            writer.execute('BEGIN IMMEDIATE')
            outcome = {'kind': 'ok'}
            began = time.monotonic()
            _capture_completion_time(outcome, context, serialized=True)
            elapsed = time.monotonic() - began
            self.assertFalse(outcome['completion_time_known'])
            self.assertLess(elapsed, .3)
            owner = context._return_budget_capture
            self.assertFalse(owner._serialized_sample_started)
            self.assertIsNone(owner._pending)
        finally:
            writer.rollback()
            writer.close()

    def test_native_capture_retries_sampled_fact_without_resampling(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        from dispatcher_sdk.execution_kernel import supervision
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        encode = supervision._encode_budget_receipt
        facts = []
        def once(envelope, deadline):
            facts.append(envelope)
            if len(facts) == 1:
                raise sqlite3.OperationalError('database is locked')
            return encode(envelope, deadline)
        outcome = {'kind': 'ok', 'value': 'same fact'}
        deadline = context.budget_envelope.deadline_monotonic(sample=context._sample())
        with patch.object(supervision, '_encode_budget_receipt', side_effect=once), \
                patch.object(supervision, 'sample_clock', wraps=supervision.sample_clock) as sample:
            _capture_completion_time(outcome, context, serialized=True, work_deadline=deadline)
        self.assertTrue(outcome['completion_time_known'], outcome)
        self.assertEqual(sample.call_count, 1)
        self.assertGreaterEqual(len(facts), 2)
        self.assertIs(facts[0], facts[1])
        self.assertIsNone(context._return_budget_capture._pending)

    def test_owned_return_samples_after_intervening_committed_floor(self):
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True),
            budget_envelope=self.envelope)
        self.addCleanup(context.close)
        active = threading.Event()
        active.set()
        owner = self.kernel._register_handler_completion_owner(
            self.lease, active, threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner, owner)
        begin = self.kernel._begin_budget_sample
        committed = []

        def after_arm(*args, **kwargs):
            token = begin(*args, **kwargs)
            self.wall[0] += 1
            with self.kernel._transaction() as (_connection, timestamp):
                committed.append(timestamp)
            return token

        with patch.object(self.kernel, '_begin_budget_sample', side_effect=after_arm):
            capability, observation = self.kernel._capture_owned_return(owner, self.lease, context,
                {'kind': 'ok', 'value': 'actual return'}, _work_deadline=time.monotonic() + 5)
        self.assertEqual(1, len(committed))
        self.assertGreaterEqual(observation.completed_at, committed[0])
        self.assertIn(capability, self.kernel._handler_completion_owners[owner][4])
        self.assertEqual('running', self.kernel.get(self.lease.execution_id).state)
        self.evidence['records'].append({'serialized_completed_at': observation.completed_at,
            'committed_floor': committed[0], 'capabilities_created': 1})

    def test_failed_owned_return_cannot_reuse_earlier_sample_for_another_outcome(self):
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        active = threading.Event()
        active.set()
        owner = self.kernel._register_handler_completion_owner(self.lease, active, threading.Event())
        self.addCleanup(self.kernel._release_handler_completion_owner, owner)
        with self.assertRaisesRegex(StorageIsolationError, 'outcome is oversized'):
            self.kernel._capture_owned_return(owner, self.lease, context,
                {'kind': 'ok', 'value': 'x' * 300000})
        self.assertEqual({}, self.kernel._handler_completion_owners[owner][4])
        self.wall[0] = self.lease.expires_at + 1
        with patch.object(self.kernel, '_wall_time', side_effect=AssertionError('must not resample')):
            with self.assertRaisesRegex(StorageIsolationError, 'boundary was already attempted'):
                self.kernel._capture_owned_return(owner, self.lease, context,
                    {'kind': 'ok', 'value': 'different late outcome'})
        self.assertEqual({}, self.kernel._handler_completion_owners[owner][4])

    def test_prior_watermark_without_local_ack_stays_unknown(self):
        self.wall[0] = self.lease.expires_at + 1
        with patch.object(self.kernel, '_ack_completion_clock'):
            self.kernel.submit(replace(self.command, execution_id='no-ack', idempotency_key='no-ack'))
        self.wall[0] -= 2
        with self.assertRaisesRegex(BudgetClockUnknownError, 'completion_clock_original_floor_unproven'):
            capture_completion_time(self.context)

    def test_prior_watermark_from_another_thread_stays_unknown(self):
        self.wall[0] = self.lease.expires_at + 1
        failures = []
        def writer():
            try:
                self.kernel.submit(replace(self.command, execution_id='other-thread', idempotency_key='other-thread'))
            except BaseException as error:
                failures.append(error)
        thread = threading.Thread(target=writer)
        thread.start()
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual([], failures)
        self.wall[0] -= 2
        with self.assertRaisesRegex(BudgetClockUnknownError, 'completion_clock_original_floor_unproven') as caught:
            capture_completion_time(self.context)
        diagnostic = completion_clock_module._completion_clock_diagnostic(caught.exception)
        self.assertEqual('floor_without_ack', diagnostic['reason'])
        self.assertEqual('thread', diagnostic['ack_state'])

    def test_diagnostic_rejects_unbounded_or_nonprimitive_payloads(self):
        error = BudgetClockUnknownError('completion_clock_original_floor_unproven')
        valid = dict(reason='floor_without_ack', ack_state='missing', sample_wall_at=1.0,
                     retained_floor=1.0, observed_floor=2.0, ack_floor=None)
        error._completion_clock_diagnostic = valid
        self.assertEqual(valid, completion_clock_module._completion_clock_diagnostic(error))
        for bad in ({**valid, 'extra': 'private'}, {**valid, 'reason': 'private'},
                    {**valid, 'ack_state': []}, {**valid, 'observed_floor': float('inf')},
                    {**valid, 'sample_wall_at': True}, {**valid, 'ack_floor': 10**1000}):
            error._completion_clock_diagnostic = bad
            self.assertIsNone(completion_clock_module._completion_clock_diagnostic(error))

    def test_prior_watermark_with_mismatched_store_identity_stays_unknown(self):
        self.wall[0] = self.lease.expires_at + 1
        self.kernel.submit(replace(self.command, execution_id='identity-check', idempotency_key='identity-check'))
        self.wall[0] -= 2
        ack = self.kernel._completion_clock_ack
        with patch.object(self.kernel, '_completion_clock_ack', (ack[0], 'different-store', *ack[2:])):
            with self.assertRaisesRegex(BudgetClockUnknownError, 'completion_clock_original_floor_unproven') as caught:
                capture_completion_time(self.context)
        self.assertEqual('store_identity', caught.exception._completion_clock_diagnostic['reason'])

    def test_same_identity_copy_on_different_path_cannot_use_local_ack(self):
        copied_path = self.root / 'copied-kernel.sqlite3'
        with contextlib.closing(sqlite3.connect(copied_path)) as destination, destination:
            self.kernel._connection.backup(destination)
        other_wall = [self.wall[0]]
        other = SQLiteKernel(copied_path, now=lambda: other_wall[0])
        self.addCleanup(other.close)
        self.assertEqual(self.kernel._completion_clock_store_id, other._completion_clock_store_id)
        self.wall[0] += 5
        self.kernel.submit(replace(self.command, execution_id='original-high', idempotency_key='original-high'))
        original_ack = self.kernel._completion_clock_ack
        self.wall[0] -= 5
        other_wall[0] = self.wall[0] + 1
        original_path = self.kernel.db_path
        original_open = completion_clock_module._connect_reservation
        committed = []
        def write_copy_after_sample(*args, **kwargs):
            with other._transaction() as (_, timestamp):
                committed.append(timestamp)
            return original_open(*args, **kwargs)
        try:
            self.kernel.db_path = str(copied_path)
            with patch.object(completion_clock_module, '_connect_reservation', side_effect=write_copy_after_sample):
                with self.assertRaisesRegex(BudgetClockUnknownError, 'completion_clock_original_floor_unproven') as caught:
                    capture_completion_time(self.context)
        finally:
            self.kernel.db_path = original_path
        self.assertEqual(len(committed), 1)
        self.assertEqual('canonical_path', caught.exception._completion_clock_diagnostic['reason'])
        self.assertLessEqual(committed[0], original_ack[2])

    def test_canonical_path_alias_retains_same_local_participation(self):
        alias = self.root / 'kernel-alias.sqlite3'
        try:
            alias.symlink_to(Path(self.kernel.db_path))
        except (OSError, NotImplementedError):
            self.skipTest('symlinks are unavailable')
        self.wall[0] = self.lease.expires_at + 1
        self.kernel.submit(replace(self.command, execution_id='alias-witness', idempotency_key='alias-witness'))
        floor = self.floor()
        self.wall[0] -= 2
        path = self.kernel.db_path
        try:
            self.kernel.db_path = str(alias)
            self.assertEqual(floor, capture_completion_time(self.context))
        finally:
            self.kernel.db_path = path

    def test_rollback_preserved_watermark_has_confirmed_local_ack(self):
        self.wall[0] = self.lease.expires_at + 1
        with self.assertRaisesRegex(ValueError, 'operation failed'):
            with self.kernel._transaction():
                raise ValueError('operation failed')
        floor = self.floor()
        self.wall[0] -= 2
        self.assertEqual(floor, capture_completion_time(self.context))

    def test_acknowledged_floor_is_used_by_original_budget_view(self):
        from dispatcher_sdk.execution_kernel._process_runtime import _capture_completion_time
        self.wall[0] = self.lease.expires_at + 1
        self.kernel.submit(replace(self.command, execution_id='budget-floor', idempotency_key='budget-floor'))
        floor = self.floor()
        self.wall[0] -= 2
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        outcome = {'kind': 'ok', 'value': 'real return'}
        _capture_completion_time(outcome, context)
        self.assertTrue(outcome['completion_time_known'])
        self.assertEqual(floor, outcome['completed_at'])
        self.assertEqual(floor, outcome['_sdk_completion_budget_view']['observed_at'])
        self.assertLessEqual(outcome['_sdk_completion_budget_view']['remaining_work_seconds'], 0)

    def test_local_ack_retains_maintenance_until_snapshot_and_close_invalidates(self):
        from dispatcher_sdk.maintenance import MaintenanceBusyError, maintenance_lease
        self.wall[0] = self.lease.expires_at + 1
        self.kernel.submit(replace(self.command, execution_id='live-participant', idempotency_key='live-participant'))
        self.wall[0] -= 2
        with self.assertRaises(MaintenanceBusyError):
            with maintenance_lease(self.kernel.db_path, 'test', 'competing replacement'):
                self.fail('maintenance acquired while the Kernel was live')
        original = completion_clock_module._read_floor
        def close_after_snapshot(*args, **kwargs):
            floor = original(*args, **kwargs)
            self.kernel.close()
            return floor
        with patch.object(completion_clock_module, '_read_floor', side_effect=close_after_snapshot):
            with self.assertRaisesRegex(BudgetClockUnknownError, 'completion_clock_original_floor_unproven') as caught:
                capture_completion_time(self.context)
        self.assertEqual('ack_invalidated', caught.exception._completion_clock_diagnostic['reason'])
        with maintenance_lease(self.kernel.db_path, 'test', 'after close'):
            pass

    def test_interrupted_local_ack_follows_committed_operation(self):
        interrupt = KeyboardInterrupt('after commit')
        command = replace(self.command, execution_id='ack-interrupted', idempotency_key='ack-interrupted')
        with patch.object(self.kernel, '_ack_completion_clock', side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt) as caught:
                self.kernel.submit(command)
        self.assertIs(caught.exception, interrupt)
        self.assertFalse(self.kernel._connection.in_transaction)
        with contextlib.closing(sqlite3.connect(self.kernel.db_path)) as reader, reader:
            row = reader.execute('SELECT execution_id FROM kernel_executions WHERE execution_id=?',
                                 ('ack-interrupted',)).fetchone()
        self.assertEqual(('ack-interrupted',), row)

    def test_interrupted_ack_preserves_rollback_original_cause(self):
        original = ValueError('operation failed')
        interrupt = KeyboardInterrupt('after rollback-preservation commit')
        with patch.object(self.kernel, '_ack_completion_clock', side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt) as caught:
                with self.kernel._transaction():
                    raise original
        self.assertIs(caught.exception, interrupt)
        self.assertIs(caught.exception.__cause__, original)
        self.assertFalse(self.kernel._connection.in_transaction)

    def test_original_interruption_precedes_later_ack_interruption(self):
        original = KeyboardInterrupt('operation interrupted')
        later = SystemExit('ack interrupted')
        with patch.object(self.kernel, '_ack_completion_clock', side_effect=later):
            with self.assertRaises(KeyboardInterrupt) as caught:
                with self.kernel._transaction():
                    raise original
        self.assertIs(caught.exception, original)
        self.assertIs(caught.exception.__cause__, later)

    def test_retained_proof_does_not_use_a_later_committed_watermark_as_return_time(self):
        token = self.kernel._begin_budget_sample("original")
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        try:
            with self.assertRaises(BudgetClockUnknownError) as caught:
                capture_completion_time(context)
            proof = caught.exception._completion_clock_proof
            context._drain_completion_readers(time.monotonic() + 1)
            self.kernel._finish_budget_sample(token, "original", self.envelope)
            token = None
            self.wall[0] = proof["sample"]["wall_at"] + 1
            with self.kernel._transaction() as (_connection, _timestamp):
                pass
            with self.assertRaisesRegex(BudgetClockUnknownError,
                    "completion_clock_original_floor_unproven"):
                resolve_completion_time(self.kernel, self.lease, proof, context,
                    deadline=time.monotonic() + .1)
        finally:
            context._drain_completion_readers(time.monotonic() + 1)
            if token is not None:
                self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_retained_proof_waits_for_real_foreign_ack_without_another_wall_sample(self):
        token = self.kernel._begin_budget_sample("original")
        original_token = token
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        try:
            with self.assertRaises(BudgetClockUnknownError) as original:
                capture_completion_time(context)
            proof = original.exception._completion_clock_proof
            before = json.loads(json.dumps(proof))
            context._drain_completion_readers(time.monotonic() + 1)
            with patch.object(completion_clock_module, "_connect_reservation",
                              side_effect=AssertionError("invalid proof opened storage")):
                with self.assertRaises(StorageIsolationError):
                    resolve_completion_time(self.kernel, replace(self.lease, lease_id="another-lease"),
                        proof, context, deadline=time.monotonic() + .1)
                incompatible = json.loads(json.dumps(proof))
                incompatible["sample"]["domain_id"] = "another-original-domain"
                with self.assertRaises(BudgetClockUnknownError):
                    resolve_completion_time(self.kernel, self.lease, incompatible, context,
                        deadline=time.monotonic() + .1)
            with patch.object(self.kernel, "_wall_time", side_effect=AssertionError("recovery sampled new wall time")):
                with self.assertRaisesRegex(BudgetClockUnknownError, "budget_clock_sample_unresolved:sampling"):
                    resolve_completion_time(self.kernel, self.lease, proof, context,
                        deadline=time.monotonic() + .1)
            self.assertEqual(token, self.kernel._connection.execute(
                "SELECT token FROM kernel_budget_samples").fetchone()[0])
            self.assertEqual(before, proof)
            self.kernel._finish_budget_sample(token, "original", self.envelope)
            token = None
            context._drain_completion_readers(time.monotonic() + 1)
            with patch.object(self.kernel, "_wall_time", side_effect=AssertionError("recovery sampled new wall time")):
                completed_at, captured = resolve_completion_time(self.kernel, self.lease, proof, context,
                    deadline=time.monotonic() + .1)
            self.assertGreaterEqual(completed_at, proof["sample"]["wall_at"])
            self.assertEqual(proof["sample"]["elapsed_at"], captured.checkpoint.elapsed_at)
            self.assertEqual(before, proof)
            self.evidence["records"].append({"original_proof": proof,
                "foreign_token": original_token, "resolved_at": completed_at,
                "recovery_wall_samples": 0})
        finally:
            context._drain_completion_readers(time.monotonic() + 1)
            if token is not None:
                self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_actual_own_captured_failed_ack_has_factual_time_without_discharging_guard(self):
        owner, token, captured = self.owned_capture()
        writer = sqlite3.connect(self.kernel.db_path, timeout=0)
        writer.execute("BEGIN IMMEDIATE")
        try:
            with self.assertRaises(sqlite3.OperationalError):
                owner.finish_pending(captured, timeout_seconds=.05)
            before = self.floor()
            calls_before = self.wall_calls
            pending = owner._pending
            statements = []
            self.kernel._connection.set_trace_callback(statements.append)
            try:
                with self.assertRaises(sqlite3.OperationalError) as busy:
                    capture_completion_time(self.context)
            finally:
                self.kernel._connection.set_trace_callback(None)
            self.assertEqual([], statements, "factual completion touched the live Kernel writer")
            self.assertEqual(1, self.wall_calls-calls_before)
            self.assertEqual('database is locked', str(busy.exception))
            self.assertEqual(.1, busy.exception._completion_clock_proof['timeout_seconds'])
            self.assertIs(pending, owner._pending)
            self.assertIs(owner, self.kernel._budget_sample_owners[token])
            self.assertEqual(before, self.floor())
            self.assertEqual(token, self.kernel._connection.execute(
                "SELECT token FROM kernel_budget_samples").fetchone()[0])
            writer.rollback()
            completed_at = capture_completion_time(self.context)
            self.assertGreaterEqual(completed_at, captured.checkpoint.wall_at)
            self.evidence["records"].append({"original_owned_token": token,
                "captured": captured.to_dict(), "completed_at_after_release": completed_at,
                "guard_still_pending": True, "watermark_unchanged": before})
        finally:
            writer.rollback()
            writer.close()
            self.finish_owned_capture(owner, token, captured)

    def test_actual_own_armed_uncaptured_guard_cannot_supply_return_time(self):
        owner, token, captured = self.owned_capture(captured=False)
        try:
            with self.assertRaisesRegex(BudgetClockUnknownError, "budget_clock_sample_unresolved:sampling"):
                capture_completion_time(self.context)
            self.assertEqual((token, None), owner._pending)
            self.assertIs(owner, self.kernel._budget_sample_owners[token])
        finally:
            self.finish_owned_capture(owner, token, captured)

    def test_actual_unregistered_captured_owner_does_not_exempt_original_guard(self):
        token = self.kernel._begin_budget_sample("original")
        owner = _KernelBudgetCapture(self.kernel, "original")
        owner._captured(token, self.envelope)
        self.context._budget_capture = owner
        try:
            with self.assertRaisesRegex(BudgetClockUnknownError, "budget_clock_sample_unresolved:sampling"):
                capture_completion_time(self.context)
            self.assertNotIn(token, self.kernel._budget_sample_owners)
        finally:
            self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_actual_extra_foreign_guard_prevents_own_captured_exemption(self):
        owner, token, captured = self.owned_capture()
        foreign = "foreign-extra-token"
        with contextlib.closing(sqlite3.connect(self.kernel.db_path, timeout=0)) as writer, writer:
            writer.execute("INSERT INTO kernel_budget_samples(token,execution_id,reason) VALUES(?,?,'sampling')",
                (foreign, "original"))
        try:
            with self.assertRaisesRegex(BudgetClockUnknownError, "budget_clock_sample_unresolved:sampling"):
                capture_completion_time(self.context)
            self.assertEqual({token, foreign}, {row[0] for row in self.kernel._connection.execute(
                "SELECT token FROM kernel_budget_samples")})
        finally:
            self.kernel._finish_budget_sample(foreign, "original", self.envelope)
            self.finish_owned_capture(owner, token, captured)

    def test_actual_original_parent_sample_fences_only_matching_ancestry(self):
        child = replace(self.command, execution_id="child", idempotency_key="child", causation_id="original")
        self.kernel.submit_child(child, self.lease,
            self.envelope.derive(source="tool", origin_id="child-call", timeout_seconds=5))
        lease = self.kernel.claim_and_start("child-owner", execution_id="child", child_pool=True)
        envelope = self.kernel.prepare_execution_budget(lease).enter_handler(
            child.timeout_seconds, origin_id="execution:child")
        envelope = self.kernel.confirm_handler_entry(lease, envelope)
        context = SimpleNamespace(_kernel=self.kernel, lease=lease, _budget_envelope=envelope)
        token = self.kernel._begin_budget_sample("original")
        try:
            with self.assertRaisesRegex(BudgetClockUnknownError, "budget_clock_sample_unresolved:sampling"):
                capture_completion_time(context)
        finally:
            self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_actual_parent_guard_remains_unknown_with_child_own_captured_fact(self):
        child = replace(self.command, execution_id="child", idempotency_key="child", causation_id="original")
        self.kernel.submit_child(child, self.lease,
            self.envelope.derive(source="tool", origin_id="child-call", timeout_seconds=5))
        lease = self.kernel.claim_and_start("child-owner", execution_id="child", child_pool=True)
        envelope = self.kernel.prepare_execution_budget(lease).enter_handler(
            child.timeout_seconds, origin_id="execution:child")
        envelope = self.kernel.confirm_handler_entry(lease, envelope)
        context = SimpleNamespace(_kernel=self.kernel, lease=lease, _budget_envelope=envelope)
        owner, token, captured = self.owned_capture(context)
        parent_token = self.kernel._begin_budget_sample("original")
        try:
            with self.assertRaisesRegex(BudgetClockUnknownError, "budget_clock_sample_unresolved:sampling"):
                capture_completion_time(context)
            self.assertEqual({token, parent_token}, {row[0] for row in self.kernel._connection.execute(
                "SELECT token FROM kernel_budget_samples")})
        finally:
            self.kernel._finish_budget_sample(parent_token, "original", self.envelope)
            self.finish_owned_capture(owner, token, captured)

    def test_actual_existing_guard_ack_within_original_window_reuses_return_sample(self):
        read_floor = completion_clock_module._read_floor

        def raw(error):
            return {"type": type(error).__name__, "message": str(error),
                "sqlite_errorcode": getattr(error, "sqlite_errorcode", None),
                "sqlite_errorname": getattr(error, "sqlite_errorname", None)}

        completed_at = None
        for attempt in range(1, 4):
            token = self.kernel._begin_budget_sample("original")
            calls_before = self.wall_calls
            errors = []
            refused = threading.Event()
            record = {"attempt": attempt, "existing_guard_ack": token, "original_capture_timeout": .1,
                "ack_trigger": "actual_reader_guard_refusal", "read_refusals": 0}
            self.evidence["records"].append(record)

            def inspected(*args, **kwargs):
                try:
                    return read_floor(*args, **kwargs)
                except BudgetClockUnknownError as error:
                    record["read_refusals"] += 1
                    if "first_refusal_at" not in record:
                        record["first_refusal_at"] = time.monotonic()
                        record["first_refusal_error"] = raw(error)
                    refused.set()
                    raise

            def acknowledge():
                record["owner_started_at"] = time.monotonic()
                if not refused.wait(.5 if os.name == "nt" else .25):
                    errors.append("original reader never observed the actual guard")
                    return
                record["ack_started_at"] = time.monotonic()
                try:
                    self.kernel._finish_budget_sample(token, "original", self.envelope)
                    record["ack_committed"] = True
                except BaseException as error:
                    errors.append(repr(error))
                    record["ack_error"] = raw(error)
                finally:
                    # Successful return follows the actual original COMMIT.
                    record["ack_finished_at"] = time.monotonic()

            owner = threading.Thread(target=acknowledge)
            owner.start()
            retry_host_stall = False
            try:
                record["capture_started_at"] = time.monotonic()
                with patch.object(completion_clock_module, "_read_floor", side_effect=inspected):
                    completed_at = capture_completion_time(self.context)
                record["completed_at"] = completed_at
            except (sqlite3.OperationalError, InspectionBudgetExceeded) as error:
                record["capture_error"] = raw(error)
                if attempt < 3 and getattr(error, "_completion_clock_retryable", False) is True:
                    retry_host_stall = True
                else:
                    raise
            except BaseException as error:
                record["capture_error"] = raw(error)
                raise
            finally:
                record["capture_finished_at"] = time.monotonic()
                owner.join(5 if os.name == "nt" else 2)
                record["owner_alive_after_original_join"] = owner.is_alive()
                record["wall_samples"] = self.wall_calls - calls_before
                pending = self.kernel._connection.execute(
                    "SELECT token FROM kernel_budget_samples WHERE token=?", (token,)).fetchone()
                if pending is not None:
                    record["cleanup_ack_started_at"] = time.monotonic()
                    try:
                        self.kernel._finish_budget_sample(token, "original", self.envelope)
                    except BaseException as error:
                        record["cleanup_ack_error"] = raw(error)
                        raise
                    finally:
                        record["cleanup_ack_finished_at"] = time.monotonic()
            if not retry_host_stall:
                break
        self.assertEqual([], errors)
        self.assertGreater(record["read_refusals"], 0)
        self.assertTrue(record["ack_committed"])
        self.assertLessEqual(record["first_refusal_at"], record["ack_started_at"])
        self.assertEqual(1, self.wall_calls - calls_before)
        self.assertGreaterEqual(completed_at, self.envelope.checkpoint.wall_at)

    def test_actual_rollback_denial_preserves_original_guard_error_and_stops_retry(self):
        token = self.kernel._begin_budget_sample("original")
        reader_factory = completion_clock_module._connect_reservation
        read_floor = completion_clock_module._read_floor
        refusals = []

        def reader(*args, **kwargs):
            connection = reader_factory(*args, **kwargs)
            connection.set_authorizer(lambda action, first, second, database, source:
                sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_TRANSACTION and first == "ROLLBACK"
                else sqlite3.SQLITE_OK)
            return connection

        def record_refusal(*args, **kwargs):
            try:
                return read_floor(*args, **kwargs)
            except BudgetClockUnknownError as error:
                refusals.append(error)
                raise

        try:
            with patch.object(completion_clock_module, "_connect_reservation", side_effect=reader), \
                    patch.object(completion_clock_module, "_read_floor", side_effect=record_refusal):
                with self.assertRaises(BudgetClockUnknownError) as caught:
                    capture_completion_time(self.context)
            self.assertEqual(1, len(refusals))
            self.assertIs(refusals[0], caught.exception)
            self.assertIsInstance(caught.exception.__cause__, sqlite3.DatabaseError)
            self.assertEqual("not authorized", str(caught.exception.__cause__))
        finally:
            self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_actual_reader_unavailable_keeps_raw_busy_and_original_point_one_window(self):
        writer = self.rollback_journal_writer()
        calls_before = self.wall_calls
        began = time.monotonic()
        with self.assertRaises(sqlite3.OperationalError) as caught:
            capture_completion_time(self.context)
        elapsed = time.monotonic() - began
        self.assertEqual("database is locked", str(caught.exception))
        self.assertGreaterEqual(elapsed, .08)
        self.assertLess(elapsed, .3)
        self.assertEqual(1, self.wall_calls - calls_before)
        proof = caught.exception._completion_clock_proof
        writer.rollback()
        context = HandlerContext(self.command, self.lease,
            HandlerEffects(self.kernel, self.lease, lambda: True), budget_envelope=self.envelope)
        self.addCleanup(context.close)
        with patch.object(self.kernel, "_wall_time", side_effect=AssertionError("recovery sampled new wall time")):
            completed_at, captured = resolve_completion_time(self.kernel, self.lease,
                proof, context, deadline=time.monotonic() + .1)
        self.assertGreaterEqual(completed_at, proof["sample"]["wall_at"])
        self.assertEqual(proof["sample"]["elapsed_at"], captured.checkpoint.elapsed_at)
        self.evidence["records"].append({"actual_exclusive_writer": True,
            "original_capture_timeout": .1, "elapsed": elapsed,
            "error": type(caught.exception).__name__ + ": " + str(caught.exception),
            "wall_samples": self.wall_calls - calls_before})

    def test_own_sqlite_interrupt_retains_original_sample_only_after_physical_close(self):
        from dispatcher_sdk import storage_connection

        factory = completion_clock_module._connect_reservation
        physical_close = storage_connection._ParticipatingConnection.close
        for fail_close in (False, True):
            with self.subTest(fail_close=fail_close):
                readers, interruptions = [], []

                def opened(*args, **kwargs):
                    reader = factory(*args, **kwargs)
                    readers.append(reader)
                    return reader

                def close(reader):
                    if fail_close and reader in readers:
                        raise OSError("interrupted reader physical close failed")
                    physical_close(reader)

                def inspected(connection, lease, budget, **kwargs):
                    try:
                        connection.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL "
                            "SELECT x+1 FROM n) SELECT sum(x) FROM n").fetchone()
                    except sqlite3.OperationalError as error:
                        interruptions.append((error, budget.stopped_reason))
                        raise

                before = self.wall_calls
                try:
                    with patch.object(completion_clock_module, "_connect_reservation", side_effect=opened), \
                            patch.object(completion_clock_module, "_read_floor", side_effect=inspected), \
                            patch.object(storage_connection._ParticipatingConnection, "close", close):
                        with self.assertRaises(sqlite3.OperationalError) as caught:
                            capture_completion_time(self.context)
                    self.assertEqual(1, len(interruptions))
                    self.assertIs(interruptions[0][0], caught.exception)
                    self.assertEqual("interrupted", str(caught.exception))
                    self.assertEqual("timeout", interruptions[0][1])
                    self.assertEqual(1, self.wall_calls - before)
                    if fail_close:
                        self.assertIsInstance(caught.exception.__cause__, OSError)
                        self.assertFalse(hasattr(caught.exception, "_completion_clock_proof"))
                        self.assertEqual(1, readers[0].execute("SELECT 1").fetchone()[0])
                    else:
                        with self.assertRaises(sqlite3.ProgrammingError):
                            readers[0].execute("SELECT 1")
                        proof = caught.exception._completion_clock_proof
                        context = HandlerContext(self.command, self.lease,
                            HandlerEffects(self.kernel, self.lease, lambda: True),
                            budget_envelope=self.envelope)
                        self.addCleanup(context.close)
                        with patch.object(self.kernel, "_wall_time",
                                side_effect=AssertionError("recovery sampled new wall time")):
                            completed_at, captured = resolve_completion_time(self.kernel, self.lease,
                                proof, context, deadline=time.monotonic() + .1)
                        self.assertGreaterEqual(completed_at, proof["sample"]["wall_at"])
                        self.assertEqual(proof["sample"]["elapsed_at"], captured.checkpoint.elapsed_at)
                    self.evidence["records"].append({"own_progress_interrupt": str(caught.exception),
                        "sqlite_errorcode": getattr(caught.exception, "sqlite_errorcode", None),
                        "progress_stop_reason": interruptions[0][1], "physical_close_failed": fail_close,
                        "proof_retained": hasattr(caught.exception, "_completion_clock_proof")})
                finally:
                    for reader in readers:
                        physical_close(reader)

    def test_unrelated_sqlite_interrupt_does_not_publish_original_sample(self):
        interruptions = []

        def inspected(connection, lease, budget, **kwargs):
            connection.set_progress_handler(lambda: 1, 1)
            try:
                connection.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL "
                    "SELECT x+1 FROM n) SELECT sum(x) FROM n").fetchone()
            except sqlite3.OperationalError as error:
                interruptions.append((error, budget.stopped_reason))
                raise

        with patch.object(completion_clock_module, "_read_floor", side_effect=inspected):
            with self.assertRaises(sqlite3.OperationalError) as caught:
                capture_completion_time(self.context)
        self.assertIs(interruptions[0][0], caught.exception)
        self.assertEqual("interrupted", str(caught.exception))
        self.assertIsNone(interruptions[0][1])
        self.assertFalse(hasattr(caught.exception, "_completion_clock_proof"))
        self.evidence["records"].append({"unrelated_interrupt": str(caught.exception),
            "progress_stop_reason": interruptions[0][1], "proof_retained": False})

    def test_own_expiry_before_open_and_after_close_retains_original_sample(self):
        from dispatcher_sdk._inspection import InspectionBudgetExceeded
        from dispatcher_sdk import storage_connection

        original_read = completion_clock_module._read_completion_time
        physical_close = storage_connection._ParticipatingConnection.close
        for phase in ("before-open", "after-close"):
            with self.subTest(phase=phase):
                budgets, readers = [], []
                factory = completion_clock_module._connect_reservation

                def expire(budget):
                    while not budget.expired():
                        time.sleep(.001)

                def read(kernel, lease, envelope, sample, budget, owner, **kwargs):
                    budgets.append(budget)
                    if phase == "before-open":
                        expire(budget)
                    return original_read(kernel, lease, envelope, sample, budget, owner, **kwargs)

                def opened(*args, **kwargs):
                    reader = factory(*args, **kwargs)
                    readers.append(reader)
                    return reader

                def close(reader):
                    physical_close(reader)
                    if reader in readers and phase == "after-close":
                        expire(budgets[0])

                with patch.object(completion_clock_module, "_read_completion_time", side_effect=read), \
                        patch.object(completion_clock_module, "_connect_reservation", side_effect=opened), \
                        patch.object(storage_connection._ParticipatingConnection, "close", close):
                    with self.assertRaises(InspectionBudgetExceeded) as caught:
                        capture_completion_time(self.context)
                proof = caught.exception._completion_clock_proof
                self.assertEqual("timeout", budgets[0].stopped_reason)
                self.assertEqual(0 if phase == "before-open" else 1, len(readers))
                if readers:
                    with self.assertRaises(sqlite3.ProgrammingError):
                        readers[0].execute("SELECT 1")
                self.assertEqual(self.lease.to_dict(), proof["lease"])
                self.evidence["records"].append({"own_expiry_phase": phase,
                    "original_error": str(caught.exception), "proof_retained": True})

    def test_actual_progress_timeout_preserves_original_guard_refusal(self):
        token = self.kernel._begin_budget_sample("original")
        read_floor = completion_clock_module._read_floor
        refusals, interruptions = [], []

        def inspected(connection, lease, budget, **kwargs):
            if not refusals:
                try:
                    return read_floor(connection, lease, budget, **kwargs)
                except BudgetClockUnknownError as error:
                    refusals.append(error)
                    raise
            try:
                # The installed real SQLite progress handler stops this
                # unbounded read at the same original control deadline.
                connection.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL "
                    "SELECT x+1 FROM n) SELECT sum(x) FROM n").fetchone()
            except sqlite3.OperationalError as error:
                interruptions.append((error, budget.stopped_reason))
                raise

        try:
            with patch.object(completion_clock_module, "_read_floor", side_effect=inspected):
                with self.assertRaises(BudgetClockUnknownError) as caught:
                    capture_completion_time(self.context)
            self.assertIs(refusals[0], caught.exception)
            self.assertEqual(1, len(interruptions))
            self.assertEqual("interrupted", str(interruptions[0][0]))
            self.assertEqual("timeout", interruptions[0][1])
            self.evidence["records"].append({"original_refusal": str(caught.exception),
                "sqlite_interrupt": str(interruptions[0][0]),
                "progress_stop_reason": interruptions[0][1]})
        finally:
            self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_expired_window_does_not_replace_unrelated_sqlite_error(self):
        token = self.kernel._begin_budget_sample("original")
        read_floor = completion_clock_module._read_floor
        refusals, permanent_errors = [], []

        def inspected(connection, lease, budget, **kwargs):
            if not refusals:
                try:
                    return read_floor(connection, lease, budget, **kwargs)
                except BudgetClockUnknownError as error:
                    refusals.append(error)
                    raise
            # A deadline observed outside the progress callback must not
            # convert an actual permanent SQL error into the earlier guard.
            while not budget.expired():
                time.sleep(.001)
            connection.set_progress_handler(None, 0)
            try:
                connection.execute("SELECT * FROM absent_completion_table")
            except sqlite3.OperationalError as error:
                permanent_errors.append(error)
                raise

        try:
            with patch.object(completion_clock_module, "_read_floor", side_effect=inspected):
                with self.assertRaises(sqlite3.OperationalError) as caught:
                    capture_completion_time(self.context)
            self.assertIs(permanent_errors[0], caught.exception)
            self.assertEqual("no such table: absent_completion_table", str(caught.exception))
            self.assertFalse(hasattr(caught.exception, "_completion_clock_proof"))
        finally:
            self.kernel._finish_budget_sample(token, "original", self.envelope)

    def test_actual_released_reader_contention_reuses_original_return_sample(self):
        floor = self.floor()
        writer = self.rollback_journal_writer()
        original_wall = self.wall[0]
        calls_before = self.wall_calls
        contention = threading.Event()
        samples = []
        is_contention = completion_clock_module.is_sqlite_contention

        def sample(**kwargs):
            result = sample_clock(**kwargs)
            samples.append(result)
            return result

        def observe_contention(error):
            result = is_contention(error)
            if result:
                contention.set()
            return result

        def release():
            contention.wait(1)
            self.wall[0] = original_wall + 1000
            writer.rollback()

        releaser = threading.Thread(target=release)
        releaser.start()
        try:
            with patch.object(completion_clock_module, "sample_clock", side_effect=sample), \
                    patch.object(completion_clock_module, "is_sqlite_contention", side_effect=observe_contention):
                completed_at = capture_completion_time(self.context)
        finally:
            releaser.join(2)
        self.assertFalse(releaser.is_alive())
        self.assertTrue(contention.is_set())
        self.assertEqual(1, self.wall_calls - calls_before)
        self.assertEqual(1, len(samples))
        self.assertEqual(original_wall, samples[0].wall_at)
        expected = max(samples[0].wall_at,
            self.envelope.recheckpoint(sample=samples[0]).checkpoint.wall_at, floor)
        self.assertEqual(expected, completed_at)
        self.evidence["records"].append({"original_wall": original_wall,
            "later_wall": self.wall[0], "completed_at": completed_at,
            "sample": samples[0].to_dict(), "watermark": floor,
            "contention_observed": True, "wall_samples": 1})

    def test_revoked_original_lease_still_has_factual_return_time(self):
        self.kernel.cancel("original", lease=self.lease, reason="actual original cancellation")
        before = self.floor()
        completed_at = capture_completion_time(self.context)
        self.assertGreaterEqual(completed_at, before)
        self.assertEqual("cancelled", self.kernel.get("original").state)
        self.assertEqual(before, self.floor())

    def test_missing_storage_and_incompatible_retained_domain_do_not_fabricate_time(self):
        original_path = self.kernel.db_path
        self.kernel.db_path = str(self.root / "missing.sqlite3")
        try:
            with self.assertRaises(sqlite3.OperationalError):
                capture_completion_time(self.context)
            self.assertFalse(Path(self.kernel.db_path).exists())
        finally:
            self.kernel.db_path = original_path
        self.context._budget_envelope = replace(self.envelope,
            checkpoint=replace(self.envelope.checkpoint, domain_id="another-clock-domain"))
        with self.assertRaisesRegex(BudgetClockUnknownError, "continuity"):
            capture_completion_time(self.context)

    def test_oversized_identity_and_missing_current_schema_are_explicit_unknowns(self):
        self.context.lease = replace(self.lease, execution_id="x"*4097)
        with self.assertRaisesRegex(StorageIsolationError, "oversized"):
            capture_completion_time(self.context)
        self.context.lease = self.lease
        bad = self.root / "unsupported.sqlite3"
        with contextlib.closing(sqlite3.connect(bad)) as connection, connection:
            connection.execute("CREATE TABLE kernel_schema_meta(component,schema_version)")
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',4)")
        original_path = self.kernel.db_path
        self.kernel.db_path = str(bad)
        try:
            with self.assertRaisesRegex(StorageIsolationError, "current Kernel schema"):
                capture_completion_time(self.context)
        finally:
            self.kernel.db_path = original_path

    def test_actual_malformed_watermark_and_cyclic_ancestry_remain_unknown(self):
        with contextlib.closing(sqlite3.connect(self.kernel.db_path, timeout=0)) as writer, writer:
            writer.execute("UPDATE kernel_execution_limits SET parent_execution_id=?,"
                "parent_attempt=?,parent_fence=? WHERE execution_id=?",
                (self.lease.execution_id, self.lease.attempt, self.lease.fence, self.lease.execution_id))
        with self.assertRaisesRegex(BudgetClockUnknownError, "ancestry"):
            capture_completion_time(self.context)
        with contextlib.closing(sqlite3.connect(self.kernel.db_path, timeout=0)) as writer, writer:
            writer.execute("UPDATE kernel_execution_limits SET parent_execution_id=NULL,"
                "parent_attempt=NULL,parent_fence=NULL WHERE execution_id=?", (self.lease.execution_id,))
            writer.execute("PRAGMA ignore_check_constraints=ON")
            writer.execute("UPDATE kernel_clock SET watermark='malformed' WHERE singleton=1")
        with self.assertRaisesRegex(StorageIsolationError, "watermark"):
            capture_completion_time(self.context)

    def test_custom_kernel_preserves_bounded_original_clock_method(self):
        deadlines = []

        class CustomKernel(SQLiteKernel):
            def current_time(inner):
                deadlines.append(inner._control_deadline)
                return 123.0

        kernel = CustomKernel(":memory:")
        try:
            context = SimpleNamespace(_kernel=kernel)
            began = time.monotonic()
            self.assertEqual(123.0, capture_completion_time(context))
            self.assertEqual(1, len(deadlines))
            self.assertGreater(deadlines[0], began)
            self.assertLessEqual(deadlines[0], began + .11)
        finally:
            kernel.close()

    def test_same_sample_conservative_fraction_floor_is_not_rounded_down(self):
        checkpoint = replace(self.envelope.checkpoint, wall_at=float(2**53), elapsed_at=1.)
        self.context._budget_envelope = replace(self.envelope, checkpoint=checkpoint)
        sample = replace(checkpoint, wall_at=self.wall[0], elapsed_at=2.)
        with patch.object(completion_clock_module, "sample_clock", return_value=sample):
            completed_at = capture_completion_time(self.context)
        self.assertEqual(float(2**53 + 2), completed_at)
        self.evidence["records"].append({"retained_floor": checkpoint.to_dict(),
            "fixed_sample": sample.to_dict(), "completed_at": completed_at,
            "exact_floor_integer": 2**53 + 1})

    def test_actual_oversized_sql_scalars_are_rejected_before_python_decoding(self):
        # text_factory detects text before decoding; CheckedCursor detects a
        # returned blob before the completion-clock consumer receives it.
        reader_factory = completion_clock_module._connect_reservation

        class CheckedCursor:
            def __init__(self, cursor):
                self.cursor = cursor

            @staticmethod
            def check(row):
                if row is not None and any(isinstance(value, bytes) and len(value) > 8192
                                           for value in row):
                    raise AssertionError("oversized SQL blob reached completion-clock code")
                return row

            def fetchone(self):
                return self.check(self.cursor.fetchone())

            def fetchall(self):
                return [self.check(row) for row in self.cursor.fetchall()]

        class CheckedConnection:
            def __init__(self, connection):
                self.connection = connection

            def __getattr__(self, name):
                return getattr(self.connection, name)

            def execute(self, *args, **kwargs):
                return CheckedCursor(self.connection.execute(*args, **kwargs))

        def bounded_reader(*args, **kwargs):
            connection = reader_factory(*args, **kwargs)

            def decode(value):
                if len(value) > 8192:
                    raise AssertionError("oversized SQL scalar reached Python decoding")
                return value.decode("utf-8")

            connection.text_factory = decode
            return CheckedConnection(connection)

        original_path = self.kernel.db_path
        try:
            with contextlib.closing(bounded_reader(Path(original_path), timeout=0)) as reader:
                with self.assertRaisesRegex(AssertionError, "oversized SQL blob"):
                    reader.execute("SELECT ?", (b"x" * 400000,)).fetchone()
            for index, (table, field) in enumerate((
                    ("kernel_schema_meta", "schema_version"), ("kernel_clock", "watermark"),
                    ("kernel_executions", "attempt"), ("kernel_executions", "fence"),
                    ("kernel_execution_limits", "parent_attempt"),
                    ("kernel_execution_limits", "parent_fence"))):
                for scalar_type, oversized in (("text", "x"*400000), ("blob", b"x"*400000)):
                    with self.subTest(field=field, scalar_type=scalar_type):
                        case_record = {"field": field, "scalar_type": scalar_type,
                            "attempts": []}
                        self.evidence["records"].append(case_record)
                        path = self.root / ("malformed-"+str(index)+"-"+scalar_type+".sqlite3")
                        with contextlib.closing(sqlite3.connect(path)) as writer, writer:
                            writer.execute("CREATE TABLE kernel_schema_meta(component,schema_version)")
                            from dispatcher_sdk.execution_kernel._sqlite_schema import KERNEL_STORAGE_SCHEMA_VERSION
                            writer.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',?)",
                                (KERNEL_STORAGE_SCHEMA_VERSION,))
                            writer.execute("CREATE TABLE kernel_clock(singleton,watermark)")
                            writer.execute("INSERT INTO kernel_clock VALUES(1,?)", (self.floor(),))
                            writer.execute("CREATE TABLE kernel_executions(execution_id,attempt,fence)")
                            writer.execute("INSERT INTO kernel_executions VALUES(?,?,?)",
                                (self.lease.execution_id, self.lease.attempt, self.lease.fence))
                            writer.execute("CREATE TABLE kernel_budget_samples(token,execution_id,reason)")
                            writer.execute("CREATE TABLE kernel_execution_limits(execution_id,"
                                "parent_execution_id,parent_attempt,parent_fence)")
                            writer.execute("INSERT INTO kernel_execution_limits VALUES(?,'parent',1,1)",
                                (self.lease.execution_id,))
                            writer.execute("UPDATE "+table+" SET "+field+"=?", (oversized,))
                        self.kernel.db_path = str(path)
                        with patch.object(completion_clock_module, "_connect_reservation", side_effect=bounded_reader):
                            rejection = self.capture_oversized_scalar_rejection(
                                capture_completion_time, case_record)
                        self.assertIsInstance(rejection, StorageIsolationError)
                        expected_reason = {
                            "schema_version": "requires the current Kernel schema",
                            "watermark": "watermark row is unavailable or malformed",
                            "attempt": "execution identity is malformed",
                            "fence": "execution identity is malformed",
                            "parent_attempt": "parent identity is malformed",
                            "parent_fence": "parent identity is malformed",
                        }[field]
                        self.assertIn(expected_reason, str(rejection))
                        case_record["result"] = type(rejection).__name__
                        case_record["rejection_reason"] = str(rejection)
                        case_record["elapsed_seconds"] = case_record["retry_elapsed_seconds"]
                        self.assertLessEqual(case_record["elapsed_seconds"], .5)
                        self.kernel.db_path = original_path
        finally:
            self.kernel.db_path = original_path

    def test_oversized_scalar_retry_controls_fail_closed_and_are_bounded(self):
        timeout_record = {"control": "three attributed timeouts", "attempts": []}
        self.evidence["records"].append(timeout_record)
        injected = []

        def always_timeout(context, *, timeout_seconds):
            injected.append(timeout_seconds)
            error = InspectionBudgetExceeded("injected capture timeout")
            error._completion_clock_retryable = True
            error._completion_clock_proof = {
                "lease": context.lease.to_dict(),
                "budget_envelope": context._budget_envelope.to_dict(),
                "sample": context._budget_envelope.checkpoint.to_dict(),
                "timeout_seconds": timeout_seconds,
            }
            raise error

        started = time.monotonic()
        with self.assertRaises(InspectionBudgetExceeded) as exhausted:
            self.capture_oversized_scalar_rejection(always_timeout, timeout_record)
        elapsed = time.monotonic() - started
        self.assertIsNone(exhausted.exception.__cause__)
        self.assertEqual([.1, .1, .1], injected)
        self.assertEqual(3, len(timeout_record["attempts"]))
        self.assertTrue(all(attempt["capture_attributed_timeout"]
            for attempt in timeout_record["attempts"]))
        self.assertLess(elapsed, .5)
        timeout_record["elapsed_seconds"] = elapsed
        timeout_record["result"] = "last timeout propagated after three calls"

        close_record = {"control": "timeout with close cause", "attempts": []}
        self.evidence["records"].append(close_record)
        close_attempts = []
        close_failure = OSError("injected reader close failure")

        def close_timeout(context, *, timeout_seconds):
            close_attempts.append(timeout_seconds)
            error = InspectionBudgetExceeded("injected close-attributed timeout")
            error._completion_clock_retryable = True
            error._completion_clock_proof = {
                "lease": context.lease.to_dict(),
                "budget_envelope": context._budget_envelope.to_dict(),
                "sample": context._budget_envelope.checkpoint.to_dict(),
                "timeout_seconds": timeout_seconds,
            }
            raise error from close_failure

        with self.assertRaises(InspectionBudgetExceeded) as closed:
            self.capture_oversized_scalar_rejection(close_timeout, close_record)
        self.assertIs(close_failure, closed.exception.__cause__)
        self.assertEqual([.1], close_attempts)
        self.assertFalse(close_record["attempts"][0]["capture_attributed_timeout"])
        close_record["result"] = "close-caused timeout propagated after one call"

        valid_record = {"control": "valid capture", "attempts": []}
        self.evidence["records"].append(valid_record)

        with self.assertRaisesRegex(AssertionError, "without rejection"):
            self.capture_oversized_scalar_rejection(capture_completion_time, valid_record)
        self.assertEqual("returned_without_rejection", valid_record["attempts"][0]["outcome"])
        valid_record["result"] = "valid return rejected by fixture assertion"


if __name__ == "__main__":
    unittest.main()
