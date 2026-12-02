"""Entry preparation uses the same wall observation as its authority checks."""
import contextlib
from pathlib import Path
from contextlib import nullcontext
import json
import os
import sqlite3
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, BudgetEnvelope, sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel._process_runtime import _invoke_handler
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import HandlerExecutionError, StaleFenceError
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


_RETAINED_ENTRY_CLOCK_JUMPS = []


class FirstCaptureProcessProbe:
    __execution_kernel_revision__ = 'first-capture-process-v1'

    def __init__(self, root):
        self.root = root

    def __setstate__(self, state):
        self.__dict__.update(state)
        root = Path(self.root)
        capture = HandlerContext._capture_entry_budget
        begin = SQLiteKernel._begin_budget_sample
        def observed_begin(kernel, *args, **kwargs):
            try:
                return begin(kernel, *args, **kwargs)
            except sqlite3.OperationalError as error:
                (root / 'capture-contention').write_text(str(error))
                raise
        SQLiteKernel._begin_budget_sample = observed_begin
        def gated(context):
            (root / 'capture-ready').write_text(json.dumps({
                'startup_deadline': context._service_spec.get('_entry_startup_deadline'),
                'constraints': context.budget_envelope.to_dict()['constraints']}))
            deadline = time.monotonic() + 10
            while not (root / 'capture-release').exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError('first capture test gate expired')
                time.sleep(.005)
            return capture(context)
        HandlerContext._capture_entry_budget = gated

    def __call__(self, payload, context):
        (Path(self.root) / 'business').write_text('called')
        return 'ok'


class EntryPreparationTimestampTests(unittest.TestCase):
    def wait_for_parent_expiry(self, envelope, control_cutoff):
        # The control timer may expire before the native elapsed clock can
        # prove that the parent's work deadline has actually passed.
        observation_deadline = time.monotonic() + 2
        while True:
            view = envelope.view(sample=sample_clock(wall_time=envelope.checkpoint.wall_at))
            self.assertEqual('trusted', view.clock_status, view.to_dict())
            self.assertEqual('parent', view.limiting_source, view.to_dict())
            now = time.monotonic()
            if now >= control_cutoff and view.remaining_work_seconds == 0:
                return
            self.assertLess(now, observation_deadline, view.to_dict())
            time.sleep(.005)

    def test_first_capture_contention_expires_original_parent_budget(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel'
            kernel = SQLiteKernel(path)
            context = None
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                admitted = kernel._prepare_handler_entry(lease)
                begin = kernel._begin_budget_sample
                errors, refusals = [], []

                def blocked_begin(*args, **kwargs):
                    try:
                        return begin(*args, **kwargs)
                    except sqlite3.OperationalError as error:
                        errors.append(error)
                        self.wait_for_parent_expiry(pending, control_cutoff)
                        raise

                with contextlib.closing(sqlite3.connect(path, timeout=1)) as writer, writer:
                    writer.execute('BEGIN IMMEDIATE')
                    pending = admitted.derive(source='parent', origin_id='parent', timeout_seconds=.25)
                    control_cutoff = time.monotonic() + .25
                    context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                        budget_envelope=pending, service_spec={'entry_protocol': True, 'guard_budget': True,
                            '_entry_startup_deadline': time.monotonic() + 3})
                    with patch.object(kernel, '_begin_budget_sample', side_effect=blocked_begin):
                        outcome = _invoke_handler(lambda payload, ctx: self.fail('handler ran'), command, context,
                            on_entry_failed=lambda error, _: refusals.append(error))
                    writer.rollback()
                self.assertEqual(outcome['code'], 'execution_deadline_exhausted', outcome)
                self.assertEqual(outcome['limiting_source'], 'parent')
                self.assertEqual(outcome['details']['storage_error']['cause'], 'OperationalError')
                self.assertEqual(len(errors), 1)
                self.assertIs(refusals[0].__cause__, errors[0])
                self.assertIsNone(context._budget_capture._pending)
            finally:
                if context is not None:
                    context.close()
                kernel.close()

    def test_first_capture_expiry_and_revocation_do_not_arm_sampling(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                pending = kernel._prepare_handler_entry(lease)
                for kind in ('startup', 'parent', 'revoked'):
                    with self.subTest(kind=kind):
                        envelope = (pending.derive(source='parent', origin_id='parent', timeout_seconds=.02)
                                    if kind == 'parent' else pending)
                        if kind == 'parent':
                            self.wait_for_parent_expiry(envelope, time.monotonic() + .02)
                        context = HandlerContext(command, lease,
                            HandlerEffects(kernel, lease, lambda: kind != 'revoked'),
                            budget_envelope=envelope, service_spec={'entry_protocol': True, 'guard_budget': True,
                                '_entry_startup_deadline': time.monotonic() + (-1 if kind == 'startup' else 2)})
                        expected = TimeoutError if kind == 'startup' else HandlerExecutionError
                        with patch.object(kernel, '_begin_budget_sample', wraps=kernel._begin_budget_sample) as begin:
                            with self.assertRaises(expected) as raised:
                                context._capture_entry_budget()
                        begin.assert_not_called()
                        self.assertIsNone(context._budget_capture._pending)
                        if kind == 'parent':
                            self.assertEqual(raised.exception.code, 'execution_deadline_exhausted')
                            self.assertEqual(raised.exception.details['limiting_source'], 'parent')
                        elif kind == 'revoked':
                            self.assertEqual(raised.exception.code, 'execution_authority_revoked')
                        context.close()
            finally:
                kernel.close()

    @unittest.skipUnless(os.name == 'posix', 'requires POSIX process isolation')
    def test_process_first_capture_retries_real_writer_contention(self):
        from dispatcher_sdk.execution_kernel import Kernel
        from tests._acceptance_evidence import retained_directory
        with nullcontext(retained_directory('sdk-first-capture-process-')) as root:
            print('first_capture_evidence=' + str(root), flush=True)
            handler = FirstCaptureProcessProbe(str(root))
            runtime = Kernel.open_sqlite(root / 'kernel', {'work': handler}, isolation_mode='process')
            runtime.submit(runtime.command('work', execution_id='job', idempotency_key='job',
                correlation_id='job', timeout_seconds=10, payload={}))
            results, errors = [], []
            def run():
                try:
                    results.append(runtime.run_once(execution_id='job'))
                except BaseException as error:
                    errors.append(error)
            driver = threading.Thread(target=run)
            driver.start()
            try:
                deadline = time.monotonic() + 15
                while not (root / 'capture-ready').exists() and driver.is_alive() and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertTrue((root / 'capture-ready').exists(), errors)
                facts = json.loads((root / 'capture-ready').read_text())
                self.assertEqual(facts['constraints'], [])
                self.assertIsInstance(facts['startup_deadline'], float)
                with contextlib.closing(sqlite3.connect(root / 'kernel', timeout=2)) as db, db:
                    db.execute('BEGIN IMMEDIATE')
                    (root / 'capture-release').write_text('release')
                    time.sleep(.3)
                    self.assertFalse((root / 'business').exists())
                    db.rollback()
                driver.join(15)
                self.assertFalse(driver.is_alive())
                self.assertFalse(errors, errors)
                (root / 'runtime-result.json').write_text(json.dumps(results[0].to_dict(), indent=2))
                self.assertTrue((root / 'capture-contention').exists(),
                                'worker did not observe SQLite contention')
                self.assertTrue((root / 'business').exists())
                self.assertEqual(results[0].state, 'succeeded', results[0].to_dict())
            finally:
                (root / 'capture-release').write_text('release')
                driver.join(15)
                runtime.close()

    def test_first_capture_unresolved_sample_never_resamples(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                pending = kernel._prepare_handler_entry(lease)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                    budget_envelope=pending, service_spec={'entry_protocol': True, 'guard_budget': True,
                                                          '_entry_startup_deadline': time.monotonic() + 3})
                begin = kernel._begin_budget_sample
                def ambiguous(*args, **kwargs):
                    begin(*args, **kwargs)
                    raise TimeoutError('registration acknowledgement lost')
                with patch.object(kernel, '_begin_budget_sample', side_effect=ambiguous) as attempts:
                    with self.assertRaises(TimeoutError):
                        context._capture_entry_budget()
                self.assertEqual(attempts.call_count, 1)
                token, retained = context._budget_capture._pending
                self.assertIsNone(retained)
                self.assertEqual('sampling', kernel._connection.execute(
                    'SELECT reason FROM kernel_budget_samples WHERE token=?', (token,)).fetchone()[0])
            finally:
                # This intentionally unresolved marker has no recoverable fact.
                kernel._connection.close()

    def test_first_capture_retries_same_fact_after_real_sqlite_ack_contention(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel'
            kernel = SQLiteKernel(path)
            context = None
            request, locked = threading.Event(), threading.Event()
            errors, attempts = [], []
            def hold_writer():
                try:
                    if not request.wait(3):
                        raise TimeoutError('first capture ACK not reached')
                    with contextlib.closing(sqlite3.connect(path, timeout=1)) as db, db:
                        db.execute('BEGIN IMMEDIATE')
                        locked.set()
                        time.sleep(.3)
                        db.rollback()
                except BaseException as error:
                    errors.append(error)
                    locked.set()
            locker = None
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                pending = kernel._prepare_handler_entry(lease)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                    budget_envelope=pending, service_spec={'entry_protocol': True, 'guard_budget': True,
                                                          '_entry_startup_deadline': time.monotonic() + 3})
                locker = threading.Thread(target=hold_writer)
                locker.start()
                finish = kernel._finish_budget_sample
                def blocked_ack(token, execution_id, envelope, **kwargs):
                    if not attempts:
                        request.set()
                        if not locked.wait(3) or errors:
                            raise AssertionError(errors)
                    attempts.append((token, envelope))
                    return finish(token, execution_id, envelope, **kwargs)
                with patch.object(kernel, '_finish_budget_sample', side_effect=blocked_ack):
                    published = context._capture_entry_budget()
                self.assertGreaterEqual(len(attempts), 2)
                self.assertTrue(all(token == attempts[0][0] and envelope is attempts[0][1]
                                    for token, envelope in attempts))
                self.assertEqual(published.constraints, pending.constraints)
                self.assertIsNone(context._budget_capture._pending)
            finally:
                request.set()
                if locker is not None:
                    locker.join(3)
                if context is not None:
                    context.close()
                kernel.close()

    def test_runtime_first_capture_retries_real_writer_contention(self):
        from tests.test_runtime_delivery_v8_integration import RuntimeDeliveryV8IntegrationTests
        calls = []
        def handler(payload, context):
            calls.append('handler')
            return 'ok'
        handler.__execution_kernel_revision__ = 'first-capture-contention-v1'
        with TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = RuntimeDeliveryV8IntegrationTests().prepare(root, handler)
            requested, locked = threading.Event(), threading.Event()
            errors, beginnings, attempts = [], [], []
            def hold_writer():
                try:
                    if not requested.wait(3):
                        raise TimeoutError('first capture not reached')
                    with contextlib.closing(sqlite3.connect(root / 'kernel', timeout=1)) as db, db:
                        db.execute('BEGIN IMMEDIATE')
                        locked.set()
                        time.sleep(.3)
                        db.rollback()
                except BaseException as error:
                    errors.append(error)
                    locked.set()
            locker = threading.Thread(target=hold_writer)
            locker.start()
            entry_capture, begin = HandlerContext._capture_entry_budget, runtime.kernel._begin_budget_sample
            def held_capture(context):
                beginnings.append((context.budget_envelope, context._service_spec['_entry_startup_deadline']))
                requested.set()
                if not locked.wait(3) or errors:
                    raise AssertionError(errors)
                return entry_capture(context)
            def count_begin(*args, **kwargs):
                try:
                    return begin(*args, **kwargs)
                except sqlite3.OperationalError as error:
                    attempts.append(error)
                    raise
            try:
                with patch.object(HandlerContext, '_capture_entry_budget', held_capture), \
                     patch.object(runtime.kernel, '_begin_budget_sample', side_effect=count_begin):
                    result = runtime.run_once(execution_id='job')
                self.assertEqual(len(beginnings), 1)
                self.assertEqual(beginnings[0][0].constraints, ())
                self.assertTrue(attempts, 'real SQLite contention was not observed')
                self.assertEqual(calls, ['handler'])
                self.assertEqual(result.state, 'succeeded')
            finally:
                requested.set()
                locker.join(3)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_runtime_does_not_run_handler_after_post_ack_value_error(self):
        from tests.test_runtime_delivery_v8_integration import RuntimeDeliveryV8IntegrationTests
        from dispatcher_sdk.execution_kernel import runtime as runtime_module
        calls = []
        def handler(payload, context):
            calls.append('handler')
            return 'ok'
        handler.__execution_kernel_revision__ = 'entry-post-ack-error-v1'
        with TemporaryDirectory() as directory:
            runtime, activation = RuntimeDeliveryV8IntegrationTests().prepare(Path(directory), handler)
            finish = runtime.kernel._finish_budget_sample
            failures, outcomes = [], []
            invoke = runtime_module.invoke_handler
            def observe(*args, **kwargs):
                result = invoke(*args, **kwargs)
                outcomes.append(result)
                return result
            def post_ack(token, execution_id, envelope, **kwargs):
                result = finish(token, execution_id, envelope, **kwargs)
                if not failures and any(c.origin_id == 'execution:job' for c in envelope.constraints):
                    failures.append(None)
                    raise ValueError('post-ACK failure')
                return result
            try:
                with patch.object(runtime.kernel, '_finish_budget_sample', side_effect=post_ack), \
                     patch.object(runtime_module, 'invoke_handler', side_effect=observe):
                    runtime.run_once(execution_id='job')
                self.assertEqual(len(failures), 1)
                self.assertEqual(calls, [])
                self.assertEqual(outcomes[0]['code'], 'handler_error')
                self.assertEqual(outcomes[0]['message'], 'post-ACK failure')
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_expired_startup_authority_does_not_arm_entry_sample(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                envelope = kernel._prepare_handler_entry(lease)
                capture = _KernelBudgetCapture(kernel, 'entry')
                with patch.object(kernel, '_begin_budget_sample', wraps=kernel._begin_budget_sample) as begin:
                    with self.assertRaises(TimeoutError):
                        capture.guarded_entry(envelope, timeout_seconds=.1,
                            startup_deadline=time.monotonic() - 1,
                            make_entry=lambda current: current.enter_handler(10, origin_id='execution:entry'))
                begin.assert_not_called()
                self.assertIsNone(capture._pending)
            finally:
                kernel.close()

    def test_entry_sqlite_contention_until_parent_deadline_reports_cause(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel'
            kernel = SQLiteKernel(path)
            context, writers, calls = None, [], []
            errors, refusals = [], []
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                pending = kernel._prepare_handler_entry(lease).derive(
                    source='parent', origin_id='parent', timeout_seconds=.25)
                control_cutoff = time.monotonic() + .25
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                    budget_envelope=pending, service_spec={'entry_protocol': True, 'guard_budget': True})
                finish = kernel._finish_budget_sample
                def blocked_ack(token, execution_id, envelope, **kwargs):
                    if not any(c.origin_id == 'execution:entry' for c in envelope.constraints):
                        return finish(token, execution_id, envelope, **kwargs)
                    if not writers:
                        db = sqlite3.connect(path, timeout=1)
                        writers.append(db)
                        db.execute('BEGIN IMMEDIATE')
                    calls.append((token, envelope))
                    try:
                        return finish(token, execution_id, envelope, **kwargs)
                    except sqlite3.OperationalError as error:
                        errors.append(error)
                        self.wait_for_parent_expiry(envelope, control_cutoff)
                        raise
                with patch.object(kernel, '_finish_budget_sample', side_effect=blocked_ack):
                    outcome = _invoke_handler(lambda payload, ctx: self.fail('handler ran'), command, context,
                        on_entry_failed=lambda error, _: refusals.append(error))
                self.assertEqual(outcome['code'], 'execution_deadline_exhausted', outcome)
                self.assertEqual(outcome['limiting_source'], 'parent')
                self.assertEqual(outcome['details']['storage_error']['cause'], 'OperationalError')
                self.assertEqual(len(errors), 1)
                self.assertIs(refusals[0].__cause__, errors[0])
                self.assertEqual(len(calls), 1)
                token, retained = context._budget_capture._pending
                self.assertEqual(calls[0][0], token)
                self.assertIs(calls[0][1], retained)
            finally:
                for db in writers:
                    db.rollback()
                    db.close()
                if context is not None:
                    context.close()
                kernel.close()

    def test_entry_retry_stops_when_authority_is_revoked(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                envelope = kernel._prepare_handler_entry(lease)
                capture = _KernelBudgetCapture(kernel, 'entry')
                checks = []
                def authority():
                    checks.append(None)
                    if len(checks) == 3:
                        raise HandlerExecutionError('execution_authority_revoked', 'revoked')
                with patch.object(kernel, '_finish_budget_sample', side_effect=TimeoutError('busy')) as ack:
                    with self.assertRaises(HandlerExecutionError):
                        capture.guarded_entry(envelope, timeout_seconds=.1,
                            startup_deadline=time.monotonic() + 1, check_authority=authority,
                            make_entry=lambda current: current.enter_handler(10, origin_id='execution:entry'))
                self.assertEqual(ack.call_count, 1)
                _, retained = capture._pending
                self.assertIsNotNone(retained)
                capture.finish_pending(retained, timeout_seconds=1)
            finally:
                kernel.close()

    def test_runtime_retries_first_entry_begin_with_original_startup_bound(self):
        from tests.test_runtime_delivery_v8_integration import RuntimeDeliveryV8IntegrationTests
        calls = []
        def handler(payload, context):
            calls.append('handler')
            return 'ok'
        handler.__execution_kernel_revision__ = 'entry-begin-contention-v1'
        with TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = RuntimeDeliveryV8IntegrationTests().prepare(root, handler)
            requested, locked = threading.Event(), threading.Event()
            errors, begins, deadlines = [], [], []
            def hold_writer():
                try:
                    if not requested.wait(3):
                        raise TimeoutError('guarded entry not reached')
                    with contextlib.closing(sqlite3.connect(root / 'kernel', timeout=1)) as db, db:
                        db.execute('BEGIN IMMEDIATE')
                        locked.set()
                        time.sleep(.3)
                        db.rollback()
                except BaseException as error:
                    errors.append(error)
                    locked.set()
            locker = threading.Thread(target=hold_writer)
            locker.start()
            guarded, begin = _KernelBudgetCapture.guarded_entry, runtime.kernel._begin_budget_sample
            def held_guard(owner, envelope, **kwargs):
                deadlines.append(kwargs.get('startup_deadline'))
                self.assertEqual(envelope.constraints, ())
                requested.set()
                if not locked.wait(3) or errors:
                    raise AssertionError(errors)
                return guarded(owner, envelope, **kwargs)
            def count_begin(*args, **kwargs):
                try:
                    return begin(*args, **kwargs)
                except sqlite3.OperationalError as error:
                    begins.append(error)
                    raise
            try:
                with patch.object(_KernelBudgetCapture, 'guarded_entry', held_guard), \
                     patch.object(runtime.kernel, '_begin_budget_sample', side_effect=count_begin):
                    result = runtime.run_once(execution_id='job')
                self.assertTrue(begins, 'real SQLite contention was not observed')
                self.assertEqual(len(deadlines), 1)
                self.assertIsInstance(deadlines[0], float)
                self.assertEqual(calls, ['handler'])
                self.assertEqual(result.state, 'succeeded')
            finally:
                requested.set()
                locker.join(3)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_post_ack_unexpected_error_is_not_swallowed(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                envelope = kernel._prepare_handler_entry(lease)
                capture = _KernelBudgetCapture(kernel, 'entry')
                finish = kernel._finish_budget_sample
                def post_ack(*args, **kwargs):
                    finish(*args, **kwargs)
                    raise ValueError('post-ACK failure')
                with patch.object(kernel, '_finish_budget_sample', side_effect=post_ack):
                    with self.assertRaisesRegex(ValueError, 'post-ACK failure'):
                        capture.guarded_entry(envelope, timeout_seconds=.1,
                            make_entry=lambda current: current.enter_handler(10, origin_id='execution:entry'))
                self.assertIsNone(capture._pending)
                self.assertIsNotNone(capture._published)
            finally:
                kernel.close()

    def test_guarded_entry_retries_begin_after_real_sqlite_contention(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'kernel'
            kernel = SQLiteKernel(path)
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                envelope = kernel._prepare_handler_entry(lease).derive(
                    source='parent', origin_id='parent', timeout_seconds=2)
                capture = _KernelBudgetCapture(kernel, 'entry')
                locked = threading.Event()
                def hold_writer():
                    with contextlib.closing(sqlite3.connect(path, timeout=1)) as db, db:
                        db.execute('BEGIN IMMEDIATE')
                        locked.set()
                        time.sleep(.3)
                        db.rollback()
                locker = threading.Thread(target=hold_writer)
                locker.start()
                try:
                    self.assertTrue(locked.wait(2))
                    original = kernel._begin_budget_sample
                    calls = []
                    def begin(*args, **kwargs):
                        calls.append(None)
                        return original(*args, **kwargs)
                    start = time.monotonic()
                    remaining = envelope.view().remaining_work_seconds
                    with patch.object(kernel, '_begin_budget_sample', side_effect=begin):
                        result = capture.guarded_entry(envelope, timeout_seconds=.1,
                            work_deadline=start + remaining,
                            make_entry=lambda current: current.enter_handler(
                                10, origin_id='execution:entry'))
                    self.assertGreaterEqual(len(calls), 2)
                    self.assertEqual(result.constraints[0], envelope.constraints[0])
                finally:
                    locker.join(3)
                self.assertFalse(locker.is_alive())
            finally:
                kernel.close()

    def test_entry_projection_expired_parent_reports_deadline_and_retains_fact(self):
        with TemporaryDirectory() as directory:
            kernel = SQLiteKernel(Path(directory) / 'kernel')
            context = None
            calls = []
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                parent_timeout = 2.0 if os.name == 'nt' else .3
                pending = kernel._prepare_handler_entry(lease).derive(
                    source='parent', origin_id='parent', timeout_seconds=parent_timeout)
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                    budget_envelope=pending, service_spec={'entry_protocol': True, 'guard_budget': True})
                original = BudgetEnvelope.enter_handler
                def delayed(*args, **kwargs):
                    remaining = pending.view().remaining_work_seconds or 0.0
                    time.sleep(max(.15, remaining + .07))
                    return original(*args, **kwargs)
                def handler(payload, ctx):
                    calls.append('handler')
                with patch.object(BudgetEnvelope, 'enter_handler', delayed):
                    outcome = _invoke_handler(handler, command, context)
                self.assertEqual(calls, [])
                self.assertEqual(outcome['code'], 'execution_deadline_exhausted')
                self.assertEqual(outcome['kind'], 'timeout')
                self.assertEqual(outcome['limiting_source'], 'parent')
                token, fact = context._budget_capture._pending
                self.assertEqual(fact.constraints[0], pending.constraints[0])
                self.assertEqual('sampling', kernel._connection.execute(
                    'SELECT reason FROM kernel_budget_samples WHERE token=?', (token,)).fetchone()[0])
            finally:
                if context is not None:
                    context.close()
                kernel.close()

    def test_runtime_retries_same_entry_fact_after_sqlite_ack_contention(self):
        from tests.test_runtime_delivery_v8_integration import RuntimeDeliveryV8IntegrationTests

        calls = []
        def handler(payload, context):
            calls.append('handler')
            return 'ok'
        handler.__execution_kernel_revision__ = 'entry-ack-contention-v1'
        with TemporaryDirectory() as directory:
            root = Path(directory)
            runtime, activation = RuntimeDeliveryV8IntegrationTests().prepare(root, handler)
            requested, locked = threading.Event(), threading.Event()
            lock_errors, attempts, errors = [], [], []
            def hold_writer():
                try:
                    if not requested.wait(3):
                        raise TimeoutError('entry ACK not reached')
                    with contextlib.closing(sqlite3.connect(root / 'kernel', timeout=1)) as db, db:
                        db.execute('BEGIN IMMEDIATE')
                        locked.set()
                        time.sleep(.3)
                        db.rollback()
                except BaseException as error:
                    lock_errors.append(error)
                    locked.set()
            locker = threading.Thread(target=hold_writer)
            locker.start()
            finish = runtime.kernel._finish_budget_sample
            def finish_entry(token, execution_id, envelope, **kwargs):
                if (not attempts and any(c.origin_id == 'execution:job' for c in envelope.constraints)
                        or attempts and token == attempts[0][0]):
                    attempts.append((token, envelope))
                    if len(attempts) == 1:
                        requested.set()
                        if not locked.wait(3) or lock_errors:
                            raise AssertionError(lock_errors)
                    try:
                        return finish(token, execution_id, envelope, **kwargs)
                    except sqlite3.OperationalError as error:
                        errors.append(error)
                        raise
                return finish(token, execution_id, envelope, **kwargs)
            try:
                with patch.object(runtime.kernel, '_finish_budget_sample', side_effect=finish_entry):
                    result = runtime.run_once(execution_id='job')
                locker.join(3)
                self.assertFalse(locker.is_alive())
                self.assertFalse(lock_errors, lock_errors)
                self.assertTrue(errors, 'real SQLite contention was not observed')
                self.assertGreaterEqual(len(attempts), 2)
                self.assertTrue(all(token == attempts[0][0] and fact is attempts[0][1]
                                    for token, fact in attempts))
                self.assertEqual(calls, ['handler'])
                self.assertEqual(result.state, 'succeeded')
            finally:
                requested.set()
                locker.join(3)
                runtime.close()
                activation.close(deadline_at=time.monotonic() + 2)

    def test_new_pending_entry_uses_authorized_transaction_sample(self):
        from tests._acceptance_evidence import retained_directory
        with nullcontext(retained_directory('sdk-entry-clock-jump-')) as directory:
            base = time.time()
            wall = [base]
            kernel = SQLiteKernel(Path(directory) / 'kernel.sqlite3', now=lambda: wall[0])
            context = None
            try:
                command = ExecutionCommandV2('entry', 'entry', 'run', 'run', None,
                    'work', 1, RetryPolicy(), 10, {})
                kernel.submit(command)
                lease = kernel.claim_and_start('owner', execution_id='entry')
                reads = []

                def changing_wall():
                    reads.append(None)
                    return base + (1 if len(reads) == 1 else 1000)

                with patch.object(kernel, '_wall_time', side_effect=changing_wall):
                    pending = kernel._prepare_handler_entry(lease)
                self.assertEqual(len(reads), 1)
                watermark = kernel._connection.execute(
                    'SELECT watermark FROM kernel_clock WHERE singleton=1').fetchone()[0]
                self.assertEqual(watermark, base + 1)
                # Native elapsed projection may make the checkpoint slightly
                # later than its wall anchor; it must not include the jump.
                self.assertLess(pending.checkpoint.wall_at, lease.expires_at)
                self.assertEqual(kernel.get_execution_limits('entry')['entry_state'], 'pending')

                # A later actual jump is still seen by the guarded entry
                # sampler, and expired lease authority cannot be confirmed.
                wall[0] = base + 1000
                context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                    budget_envelope=pending, service_spec={'entry_protocol': True, 'guard_budget': True})
                with self.assertRaises(StaleFenceError):
                    context._enter_handler()
                self.assertFalse(context._entered)
                self.assertEqual(kernel.get_execution_limits('entry')['entry_state'], 'pending')
                self.assertIsNotNone(context._budget_capture._pending)
            finally:
                if context is not None:
                    context.close()
                if context is not None and context._budget_capture._pending is not None:
                    with self.assertRaisesRegex(BudgetClockUnknownError, 'budget_clock_cleanup_pending'):
                        kernel.close()
                    _RETAINED_ENTRY_CLOCK_JUMPS.append((directory, kernel, context, context._budget_capture))
                else:
                    kernel.close()
