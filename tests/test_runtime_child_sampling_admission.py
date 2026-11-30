"""Live sampling fences child admission without permanently failing transient races."""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError
from dispatcher_sdk.execution_kernel.errors import ExecutionNotFoundError


def handler(payload, context):
    return payload


class ChildSamplingAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.runtime = Kernel.open_sqlite(Path(self.temp.name) / 'kernel.sqlite',
                                          {'handler': handler}, isolation_mode='thread')
        self.kernel = self.runtime.kernel
        parent = self.runtime.command('handler', execution_id='parent', idempotency_key='parent',
                                      correlation_id='root', timeout_seconds=20, payload={})
        self.kernel.submit(parent)
        self.lease = self.kernel.claim_and_start('owner')
        envelope = self.kernel.prepare_execution_budget(self.lease).enter_handler(20, origin_id='execution:parent')
        self.envelope = self.kernel.confirm_handler_entry(self.lease, envelope)
        self.token = None

    def tearDown(self):
        if self.token is not None:
            self.kernel._finish_budget_sample(self.token, 'parent', self.envelope, timeout_seconds=2)
        self.runtime.close()
        self.temp.cleanup()

    def command(self, identity):
        return self.runtime.command('handler', execution_id=identity, idempotency_key=identity,
                                    correlation_id='root', timeout_seconds=10, payload={})

    def exercise_release(self, adopt):
        command = self.command('child')
        if adopt:
            self.kernel.submit(command)
        self.token = self.kernel._begin_budget_sample('parent', timeout_seconds=2)
        observed = threading.Event()
        operation_name = 'adopt_child' if adopt else 'submit_child'
        original = getattr(self.kernel, operation_name)
        def capture(*args, **kwargs):
            try:
                return original(*args, **kwargs)
            except BudgetClockUnknownError:
                observed.set()
                raise
        setattr(self.kernel, operation_name, capture)
        outcome = []
        def invoke():
            try:
                if adopt:
                    value = self.runtime.adopt_child('child', parent_lease=self.lease,
                                                     budget_envelope=self.envelope, timeout_seconds=2)
                else:
                    value = self.runtime.submit_child(command, parent_lease=self.lease,
                                                      budget_envelope=self.envelope, timeout_seconds=2)
                outcome.append(value)
            except BaseException as exc:
                outcome.append(exc)
        thread = threading.Thread(target=invoke)
        thread.start()
        try:
            self.assertTrue(observed.wait(1))
            self.assertTrue(thread.is_alive())
            self.kernel._finish_budget_sample(self.token, 'parent', self.envelope, timeout_seconds=2)
            self.token = None
            thread.join(2)
            self.assertFalse(thread.is_alive())
            self.assertEqual(len(outcome), 1)
            self.assertFalse(isinstance(outcome[0], BaseException), repr(outcome[0]))
            self.assertEqual(self.kernel.get_execution_limits('child')['parent_execution_id'], 'parent')
        finally:
            setattr(self.kernel, operation_name, original)
            thread.join(3)

    def test_submit_waits_for_live_sample(self):
        self.exercise_release(False)

    def test_adopt_waits_for_live_sample(self):
        self.exercise_release(True)

    def test_unresolved_marker_preserves_unknown_at_original_limits(self):
        self.token = self.kernel._begin_budget_sample('parent', timeout_seconds=2)
        for adopt in (False, True):
            for bound in ('timeout', 'work'):
                with self.subTest(adopt=adopt, bound=bound):
                    identity = ('adopt-' if adopt else 'submit-') + bound
                    command = self.command(identity)
                    if adopt:
                        self.kernel.submit(command)
                    # Construct each work constraint immediately before its own
                    # call, not before the preceding case consumes time.
                    envelope = (self.envelope.derive(source='tool', origin_id=identity,
                                                    timeout_seconds=.08)
                                if bound == 'work' else self.envelope)
                    timeout = None if bound == 'work' else .08
                    before = time.monotonic()
                    with self.assertRaisesRegex(BudgetClockUnknownError, '^budget_clock_sample_unresolved:sampling$'):
                        if adopt:
                            self.runtime.adopt_child(identity, parent_lease=self.lease,
                                                     budget_envelope=envelope, timeout_seconds=timeout)
                        else:
                            self.runtime.submit_child(command, parent_lease=self.lease,
                                                      budget_envelope=envelope, timeout_seconds=timeout)
                    elapsed = time.monotonic() - before
                    self.assertGreater(elapsed, .025)
                    self.assertLess(elapsed, .8)
                    if adopt:
                        self.assertEqual(self.kernel.get(identity).state, 'queued')
                        self.assertIsNone(self.kernel.get_execution_limits(identity))
                    else:
                        with self.assertRaises(ExecutionNotFoundError):
                            self.kernel.get(identity)

    def test_other_clock_error_is_not_retried(self):
        for adopt in (False, True):
            with self.subTest(adopt=adopt):
                command = self.command('other-' + str(adopt))
                if adopt:
                    self.kernel.submit(command)
                method = 'adopt_child' if adopt else 'submit_child'
                with patch.object(self.kernel, method,
                                  side_effect=BudgetClockUnknownError('different uncertainty')) as call:
                    with self.assertRaisesRegex(BudgetClockUnknownError, '^different uncertainty$'):
                        if adopt:
                            self.runtime.adopt_child(command.execution_id, parent_lease=self.lease,
                                                     budget_envelope=self.envelope, timeout_seconds=1)
                        else:
                            self.runtime.submit_child(command, parent_lease=self.lease,
                                                      budget_envelope=self.envelope, timeout_seconds=1)
                    self.assertEqual(call.call_count, 1)

    def test_cancel_parent_during_sampling_wait_refuses_child(self):
        self.token = self.kernel._begin_budget_sample('parent', timeout_seconds=2)
        observed = threading.Event()
        original = self.kernel.submit_child
        def capture(*args, **kwargs):
            try:
                return original(*args, **kwargs)
            except BudgetClockUnknownError:
                observed.set()
                raise
        outcome = []
        def invoke():
            try:
                outcome.append(self.runtime.submit_child(self.command('cancel-child'), parent_lease=self.lease,
                                                         budget_envelope=self.envelope, timeout_seconds=2))
            except BaseException as error:
                outcome.append(error)
        with patch.object(self.kernel, 'submit_child', side_effect=capture):
            thread = threading.Thread(target=invoke)
            thread.start()
            try:
                self.assertTrue(observed.wait(1))
                self.kernel.cancel(self.lease)
                self.kernel._finish_budget_sample(self.token, 'parent', self.envelope, timeout_seconds=2)
                self.token = None
                thread.join(2)
                self.assertFalse(thread.is_alive())
                self.assertEqual(len(outcome), 1)
                self.assertIsInstance(outcome[0], Exception)
                self.assertNotIsInstance(outcome[0], BudgetClockUnknownError)
                with self.assertRaises(ExecutionNotFoundError):
                    self.kernel.get('cancel-child')
            finally:
                thread.join(3)


if __name__ == '__main__':
    unittest.main()
