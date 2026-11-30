"""Entry timeout requires an independently expired original work cutoff."""
from dataclasses import replace
from types import SimpleNamespace
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import HandlerExecutionError
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, BudgetClockUnknownError, DeadlineConstraint, sample_clock
from dispatcher_sdk.execution_kernel._process_runtime import (
    _NativeBudgetCutoff, _confirm_handler_entry, _capture_budget_until)


class NativeEntryCutoffTests(unittest.TestCase):
    def check_cutoff(self, variant, expected):
        checkpoint = sample_clock()
        envelope = BudgetEnvelope((DeadlineConstraint('execution:test', 'execution', checkpoint.wall_at - 1),),
                                  checkpoint, started_at=checkpoint.wall_at - 2)
        cutoff = _NativeBudgetCutoff(time.monotonic() - 1, time.monotonic(), False, envelope)
        if variant == 'hard':
            cutoff = replace(cutoff, hard=True)
        elif variant == 'different-authority':
            cutoff = replace(cutoff, envelope=BudgetEnvelope(
                (DeadlineConstraint('execution:other', 'execution', checkpoint.wall_at - 1),),
                checkpoint, started_at=envelope.started_at))
        elif variant == 'not-observed':
            cutoff = replace(cutoff, observed_monotonic=cutoff.deadline_monotonic - 1)
        error = BudgetClockUnknownError('retained sampling failure')
        error.__cause__ = ValueError('clock invalid') if variant == 'clock-error' else TimeoutError('admission elapsed')
        error.budget_sample_token = 'original-uncertain-token'
        if variant != 'missing':
            error.budget_native_cutoff = cutoff

        class Context:
            budget_envelope = envelope
            effects = SimpleNamespace(_is_active=lambda: True)
            def _sample(self):
                return sample_clock(wall_time=checkpoint.wall_at)
            @property
            def budget(self):
                raise error

        # Keep the originally established local timer fixed while testing
        # the provenance checks on the later retained cutoff witness.
        with patch.object(BudgetEnvelope, 'deadline_monotonic', return_value=time.monotonic() - 2), \
                self.assertRaises(HandlerExecutionError) as raised:
            _confirm_handler_entry(Context())
        self.assertEqual(raised.exception.code, expected)
        self.assertIs(raised.exception.__cause__, error)
        self.assertEqual(error.budget_sample_token, 'original-uncertain-token')
        if variant != 'missing':
            self.assertEqual(raised.exception.details['budget_sample_token'], error.budget_sample_token)

    def test_exact_original_work_cutoff_refuses_entry_without_clearing_sample(self):
        self.check_cutoff('exact', 'execution_deadline_exhausted')

    def test_missing_or_unrelated_cutoff_preserves_unknown(self):
        for variant in ('missing', 'hard', 'different-authority', 'not-observed', 'clock-error'):
            with self.subTest(variant=variant):
                self.check_cutoff(variant, 'budget_clock_unknown')

    def test_expired_before_capture_requires_no_pending_sample(self):
        checkpoint = sample_clock()
        envelope = BudgetEnvelope((DeadlineConstraint('execution:test', 'execution', checkpoint.wall_at - 1),),
                                  checkpoint, started_at=checkpoint.wall_at - 2)
        for variant in ('exact', 'cause', 'token', 'fact', 'pending'):
            with self.subTest(variant=variant):
                try:
                    _capture_budget_until(envelope, lambda *a: self.fail('sample attempted'), time.monotonic() - 1)
                except BudgetClockUnknownError as error:
                    captured_error = error
                if variant == 'cause':
                    captured_error.__cause__ = ValueError('invalid clock')
                elif variant == 'token':
                    captured_error.budget_sample_token = 'uncertain'
                elif variant == 'fact':
                    captured_error.budget_sample_envelope = envelope
                class Context:
                    budget_envelope = envelope
                    _budget_capture = SimpleNamespace(_pending=('uncertain', None) if variant == 'pending' else None)
                    def _sample(self):
                        return sample_clock(wall_time=checkpoint.wall_at)
                    effects = SimpleNamespace(_is_active=lambda: True)
                    @property
                    def budget(self):
                        raise captured_error
                with patch.object(BudgetEnvelope, 'deadline_monotonic', return_value=time.monotonic() - 2), \
                        self.assertRaises(HandlerExecutionError) as raised:
                    _confirm_handler_entry(Context())
                self.assertEqual('execution_deadline_exhausted' if variant == 'exact' else 'budget_clock_unknown',
                                 raised.exception.code)
                self.assertIs(raised.exception.__cause__, captured_error)

    def test_pre_sample_admission_timeout_keeps_original_unadvanced_floor(self):
        checkpoint = sample_clock()
        envelope = BudgetEnvelope((DeadlineConstraint('execution:test', 'execution', checkpoint.wall_at + .02),),
                                  checkpoint, started_at=checkpoint.wall_at)
        captured = []

        def unavailable(current, *, timeout_seconds):
            self.assertEqual(current, envelope)
            raise TimeoutError('admission refused before sampling')

        class Context:
            budget_envelope = envelope
            effects = SimpleNamespace(_is_active=lambda: True)
            def _sample(self):
                return sample_clock(wall_time=checkpoint.wall_at)
            @property
            def budget(self):
                try:
                    return _capture_budget_until(envelope, unavailable, time.monotonic() + .02)
                except BudgetClockUnknownError as error:
                    captured.append(error)
                    raise

        with self.assertRaises(HandlerExecutionError) as raised:
            _confirm_handler_entry(Context())
        self.assertEqual(raised.exception.code, 'execution_deadline_exhausted')
        self.assertIs(raised.exception.__cause__, captured[0])
        self.assertEqual(captured[0].budget_native_cutoff.envelope, envelope)
        self.assertIsNone(captured[0].budget_sample_token)
