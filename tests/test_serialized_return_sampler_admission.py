"""Competing live samplers must not make an untouched return fact unknown."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.budget import sample_clock
from dispatcher_sdk.execution_kernel.budget_capture import _KernelBudgetCapture
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.sqlite import SQLiteKernel


class SerializedReturnSamplerAdmissionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='sdk-sampler-admission-')
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.kernel = SQLiteKernel(root / 'kernel')
        self.addCleanup(self.kernel.close)
        self.items = {}
        for name in ('a', 'b'):
            command = ExecutionCommandV2(name, name, 'run', 'corr', None, 'work', 1, RetryPolicy(), 5, {})
            self.kernel.submit(command)
            lease = self.kernel.claim_and_start('worker-' + name, execution_id=name, lease_seconds=30, completion_admission_version=1)
            self.kernel._register_completion_intent(lease, intent_id='intent-' + name,
                kernel_store_id=self.kernel._completion_clock_store_id, runtime_source_id='source',
                journal_path=str(root / ('journal-' + name)), journal_incarnation_id='incarnation', timeout_seconds=.5)
            envelope = self.kernel.prepare_execution_budget(lease).enter_handler(5, origin_id='execution:' + name)
            envelope = self.kernel.confirm_handler_entry(lease, envelope)
            context = HandlerContext(command, lease, HandlerEffects(self.kernel, lease, lambda: True), budget_envelope=envelope)
            self.addCleanup(context.close)
            self.items[name] = (lease, context)

    def worker(self, name, deadline, results):
        lease, context = self.items[name]
        active = threading.Event()
        active.set()
        owner = self.kernel._register_handler_completion_owner(lease, active, threading.Event())
        try:
            results[name] = self.kernel._capture_owned_return(owner, lease, context,
                {'kind': 'ok', 'value': name}, _work_deadline=deadline)
        except Exception as error:
            capture = context._return_budget_capture
            results[name] = (error, None if capture is None else capture._pending,
                None if capture is None else capture._serialized_sample_started)
        finally:
            self.kernel._release_handler_completion_owner(owner)

    def test_two_serialized_returns_contend_before_either_samples(self):
        original_begin = self.kernel._begin_budget_sample
        armed_a, attempted_b = threading.Event(), threading.Event()
        tokens = {}
        def begin(execution_id, **kwargs):
            if execution_id == 'b':
                if not armed_a.wait(1):
                    raise AssertionError('first sampler did not arm')
                try:
                    token = original_begin(execution_id, **kwargs)
                    tokens[execution_id] = token
                    return token
                finally:
                    attempted_b.set()
            token = original_begin(execution_id, **kwargs)
            tokens[execution_id] = token
            armed_a.set()
            if not attempted_b.wait(1):
                raise AssertionError('second sampler did not attempt admission')
            return token
        deadline = time.monotonic() + 3
        results = {}
        with patch.object(self.kernel, '_begin_budget_sample', side_effect=begin):
            threads = [threading.Thread(target=self.worker, args=(name, deadline, results)) for name in ('a', 'b')]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(4)
                self.assertFalse(thread.is_alive())
        self.assertEqual(set(results), {'a', 'b'})
        failures = {name: result for name, result in results.items() if isinstance(result[0], Exception)}
        self.assertFalse(failures, f'original cutoff={deadline}; armed tokens={tokens}; failures={failures}')
        self.assertEqual(self.items['a'][0], results['a'][1].lease)
        self.assertEqual(self.items['b'][0], results['b'][1].lease)

    def test_foreign_normal_sampler_clears_before_exact_return_token_finishes(self):
        original_begin = self.kernel._begin_budget_sample
        original_finish = self.kernel._finish_budget_sample
        armed_a, foreign_armed, return_attempted = threading.Event(), threading.Event(), threading.Event()
        foreign_errors, tokens, facts = [], {}, []
        diagnostics = []
        def begin(execution_id, **kwargs):
            token = original_begin(execution_id, **kwargs)
            if execution_id == 'a':
                tokens['a'] = token
                armed_a.set()
                if not foreign_armed.wait(3):
                    raise AssertionError('foreign sampler did not arm')
            return token
        def finish(token, execution_id, envelope, **kwargs):
            if execution_id == 'a':
                self.assertEqual(token, tokens['a'])
                return_attempted.set()
                facts.append((kwargs['_owner']._serialized_sample_started, kwargs['_owner']._pending))
            entered = time.monotonic()
            try:
                result = original_finish(token, execution_id, envelope, **kwargs)
            except Exception as error:
                diagnostics.append((execution_id, entered, time.monotonic(),
                    type(error).__name__, str(error), type(error.__cause__).__name__))
                raise
            diagnostics.append((execution_id, entered, time.monotonic(), 'acknowledged'))
            return result
        def foreign():
            try:
                if not armed_a.wait(3):
                    raise AssertionError('return sampler did not arm')
                lease, context = self.items['b']
                owner = _KernelBudgetCapture(self.kernel, 'b')
                token = self.kernel._begin_budget_sample('b', _owner=owner, _lease=lease, timeout_seconds=2.0)
                tokens['b'] = token
                fact = context.budget_envelope.recheckpoint(sample=sample_clock())
                owner._captured(token, fact)
                foreign_armed.set()
                if not return_attempted.wait(3):
                    raise AssertionError('return sampler did not try its marker')
                threading.Event().wait(.15)
                owner.finish_pending(context.budget_envelope, timeout_seconds=2.0)
            except Exception as error:
                foreign_errors.append(error)
                foreign_armed.set()
        deadline = time.monotonic() + 5
        results = {}
        with patch.object(self.kernel, '_begin_budget_sample', side_effect=begin), \
                patch.object(self.kernel, '_finish_budget_sample', side_effect=finish):
            threads = [threading.Thread(target=foreign), threading.Thread(target=self.worker, args=('a', deadline, results))]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(6)
                self.assertFalse(thread.is_alive())
        self.assertFalse(foreign_errors, str(foreign_errors))
        self.assertFalse(isinstance(results['a'][0], Exception),
                         f'original cutoff={deadline}; tokens={tokens}; finish attempts={facts}; '
                         f'result={results["a"]}; finish diagnostics={diagnostics}')
        self.assertTrue(all(not started and pending == (tokens['a'], None) for started, pending in facts))
        capture = self.items['a'][1]._return_budget_capture
        self.assertEqual(capture._published_token, tokens['a'])
        self.assertIsNotNone(capture._serialized_sample)
        self.assertIsNotNone(capture._serialized_fact)

    def test_pre_sample_inspection_cutoff_retries_the_same_owned_marker(self):
        from dispatcher_sdk.execution_kernel import completion_clock
        original = completion_clock._read_floor
        attempts = []
        def floor(connection, lease, budget, **kwargs):
            if kwargs.get('_serialized_guard_signal') and kwargs.get('owned_token') is not None:
                attempts.append(kwargs.get('owned_token'))
                if len(attempts) == 1:
                    budget.deadline = time.monotonic() - 1
            return original(connection, lease, budget, **kwargs)
        results = {}
        deadline = time.monotonic() + 2
        with patch.object(completion_clock, '_read_floor', side_effect=floor):
            self.worker('a', deadline, results)
        self.assertFalse(isinstance(results['a'][0], Exception), repr(results['a']))
        self.assertGreaterEqual(len(attempts), 2)
        self.assertEqual(set(attempts), {attempts[0]})
        capture = self.items['a'][1]._return_budget_capture
        self.assertEqual(capture._published_token, attempts[0])
        self.assertIsNotNone(capture._serialized_sample)
        self.assertLess(time.monotonic(), deadline)

    def test_pre_sample_inspection_with_cause_is_not_retried(self):
        from dispatcher_sdk._inspection import InspectionBudgetExceeded
        from dispatcher_sdk.execution_kernel import completion_clock
        original = completion_clock._read_floor
        attempts = []
        error = InspectionBudgetExceeded('inspection with uncertain cleanup')
        def floor(connection, lease, budget, **kwargs):
            if kwargs.get('owned_token') is not None:
                attempts.append(kwargs['owned_token'])
                raise error from RuntimeError('cleanup failure')
            return original(connection, lease, budget, **kwargs)
        results = {}
        with patch.object(completion_clock, '_read_floor', side_effect=floor):
            self.worker('a', time.monotonic() + 2, results)
        self.assertIs(results['a'][0], error)
        self.assertEqual(len(attempts), 1)
        self.assertFalse(results['a'][2])

    def test_post_sample_inspection_failure_does_not_resample(self):
        from dispatcher_sdk._inspection import InspectionBudgetExceeded
        original = self.kernel._finish_budget_sample
        attempts = []
        error = InspectionBudgetExceeded('after sample publication')
        def finish(*args, **kwargs):
            attempts.append(args[0])
            original(*args, **kwargs)
            raise error
        results = {}
        with patch.object(self.kernel, '_finish_budget_sample', side_effect=finish):
            self.worker('a', time.monotonic() + 2, results)
        self.assertIs(results['a'][0], error)
        self.assertEqual(len(attempts), 1)
        self.assertTrue(results['a'][2])

    def test_pre_sample_inspection_rejects_changed_owner(self):
        self.assert_pre_sample_refusal('owner')

    def test_pre_sample_inspection_rejects_changed_pending(self):
        self.assert_pre_sample_refusal('pending')

    def test_pre_sample_inspection_rejects_unknown_transaction(self):
        self.assert_pre_sample_refusal('transaction')

    def test_pre_sample_inspection_rejects_unknown_commit(self):
        self.assert_pre_sample_refusal('commit')

    def assert_pre_sample_refusal(self, mode):
        from dispatcher_sdk._inspection import InspectionBudgetExceeded
        original_finish = self.kernel._finish_budget_sample
        original_release = self.kernel._release_handler_completion_owner
        attempts, saved = [], {}
        error = InspectionBudgetExceeded('pre-sample ' + mode)
        def finish(token, execution_id, envelope, **kwargs):
            owner = kwargs['_owner']
            attempts.append(token)
            saved.update(owner=owner, token=token, pending=owner._pending)
            if mode == 'owner':
                self.kernel._budget_sample_owners[token] = object()
            elif mode == 'pending':
                owner._pending = ('different-token', None)
            elif mode == 'transaction':
                self.kernel._transaction_cleanup_unknown = (error,)
            else:
                self.kernel._commit_connection_unknown = object()
            raise error
        def release(owner):
            # Undo only injected in-memory faults before normal SDK cleanup.
            if saved:
                capture = saved['owner']
                capture._pending = saved['pending']
                self.kernel._budget_sample_owners[saved['token']] = capture
            self.kernel._transaction_cleanup_unknown = None
            self.kernel._commit_connection_unknown = None
            return original_release(owner)
        results = {}
        try:
            with patch.object(self.kernel, '_finish_budget_sample', side_effect=finish), \
                    patch.object(self.kernel, '_release_handler_completion_owner', side_effect=release):
                self.worker('a', time.monotonic() + 2, results)
            self.assertIs(results['a'][0], error)
            self.assertEqual(len(attempts), 1)
            self.assertFalse(results['a'][2])
        finally:
            # Complete the untouched retained marker through the SDK for
            # fixture cleanup; never rewrite SDK tables or rearm a return.
            if saved:
                lease, context = self.items['a']
                capture = saved['owner']
                with capture._lock:
                    original_finish(saved['token'], lease.execution_id,
                        context.budget_envelope, timeout_seconds=.5,
                        _owner=capture, _capture_lease=lease)

    def test_pre_sample_inspection_stops_at_original_work_cutoff(self):
        from dispatcher_sdk._inspection import InspectionBudgetExceeded
        attempts = []
        error = InspectionBudgetExceeded('original work cutoff')
        deadline = time.monotonic() + .3
        def finish(token, execution_id, envelope, **kwargs):
            attempts.append(token)
            threading.Event().wait(max(0, deadline - time.monotonic()) + .005)
            while time.monotonic() <= deadline:
                time.sleep(.002)
            raise error
        results = {}
        with patch.object(self.kernel, '_finish_budget_sample', side_effect=finish):
            self.worker('a', deadline, results)
        self.assertIs(results['a'][0], error)
        self.assertEqual(len(attempts), 1)
        self.assertEqual(results['a'][1], (attempts[0], None))
        self.assertFalse(results['a'][2])

    def test_pre_marker_inspection_cutoff_retries_without_arming_twice(self):
        from dispatcher_sdk.execution_kernel import completion_clock
        original = completion_clock._read_floor
        inspections = []
        def floor(connection, lease, budget, **kwargs):
            if kwargs.get('_serialized_guard_signal'):
                inspections.append(kwargs.get('owned_token'))
                if len(inspections) == 1:
                    budget.deadline = time.monotonic() - 1
            return original(connection, lease, budget, **kwargs)
        from dispatcher_sdk.execution_kernel import supervision
        original_begin = self.kernel._begin_budget_sample
        armed = []
        def begin(*args, **kwargs):
            token = original_begin(*args, **kwargs)
            armed.append(token)
            return token
        results = {}
        with patch.object(completion_clock, '_read_floor', side_effect=floor), \
                patch.object(self.kernel, '_begin_budget_sample', side_effect=begin), \
                patch.object(supervision, 'sample_clock', wraps=supervision.sample_clock) as raw_sample:
            self.worker('a', time.monotonic() + 2, results)
        self.assertFalse(isinstance(results['a'][0], Exception), repr(results['a']))
        self.assertEqual(inspections[:2], [None, None])
        self.assertEqual(len(armed), 1)
        self.assertEqual(raw_sample.call_count, 1)
        tokens = [token for token in inspections if token is not None]
        capture = self.items['a'][1]._return_budget_capture
        self.assertEqual(set(tokens), {capture._published_token})
        self.assertIsNotNone(capture._serialized_sample)

    def test_pre_marker_inspection_rejects_uncertain_marker(self):
        self.assert_pre_marker_refusal('marker')

    def test_pre_marker_inspection_rejects_pending_owner(self):
        self.assert_pre_marker_refusal('pending')

    def test_pre_marker_inspection_rejects_started_sample(self):
        self.assert_pre_marker_refusal('sample')

    def test_pre_marker_inspection_rejects_cleanup_cause(self):
        self.assert_pre_marker_refusal('cause')

    def test_pre_marker_inspection_rejects_unknown_transaction(self):
        self.assert_pre_marker_refusal('transaction')

    def test_pre_marker_inspection_rejects_unknown_commit(self):
        self.assert_pre_marker_refusal('commit')

    def test_pre_marker_inspection_preserves_original_cutoff(self):
        self.assert_pre_marker_refusal('cutoff')

    def test_pre_marker_inspection_preserves_revocation(self):
        self.assert_pre_marker_refusal('revoked')

    def assert_pre_marker_refusal(self, mode):
        from dispatcher_sdk._inspection import InspectionBudgetExceeded
        from dispatcher_sdk.execution_kernel.errors import StorageIsolationError
        original_release = self.kernel._release_handler_completion_owner
        attempts, saved = [], {}
        error = InspectionBudgetExceeded('pre-marker ' + mode)
        deadline = time.monotonic() + (.15 if mode == 'cutoff' else 2)
        def begin(execution_id, **kwargs):
            capture = kwargs['_owner']
            attempts.append(execution_id)
            saved['capture'] = capture
            if mode == 'marker':
                error.budget_sample_token = 'uncertain-token'
            elif mode == 'pending':
                capture._pending = ('uncertain-token', None)
            elif mode == 'sample':
                capture._serialized_sample_started = True
            elif mode == 'cause':
                raise error from RuntimeError('uncertain cleanup')
            elif mode == 'transaction':
                self.kernel._transaction_cleanup_unknown = (error,)
            elif mode == 'commit':
                self.kernel._commit_connection_unknown = object()
            elif mode == 'cutoff':
                threading.Event().wait(max(0, deadline-time.monotonic()) + .005)
                while time.monotonic() <= deadline:
                    time.sleep(.002)
            elif mode == 'revoked':
                for registered in self.kernel._handler_completion_owners.values():
                    registered[3].set()
            raise error
        def release(owner):
            # Undo only the in-memory injected fault. No marker was written.
            if saved:
                saved['capture']._pending = None
                saved['capture']._serialized_sample_started = False
            self.kernel._transaction_cleanup_unknown = None
            self.kernel._commit_connection_unknown = None
            return original_release(owner)
        results = {}
        with patch.object(self.kernel, '_begin_budget_sample', side_effect=begin), \
                patch.object(self.kernel, '_release_handler_completion_owner', side_effect=release):
            self.worker('a', deadline, results)
        if mode == 'revoked':
            self.assertIsInstance(results['a'][0], StorageIsolationError)
        else:
            self.assertIs(results['a'][0], error)
        self.assertEqual(attempts, ['a'])
        self.assertIsNone(saved['capture']._serialized_sample)
