"""A pre-entry failure cannot borrow another sampler's refusal identity."""
from dataclasses import replace
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel.context import HandlerContext
from tests import test_handler_entry_contention as entry_fixture


class ThreadPreentryRefusalGatingTests(unittest.TestCase):
    def test_mismatched_refusal_never_authorizes_a_timeout(self):
        for mode in ('error', 'owner', 'kernel', 'connection', 'execution_id'):
            with self.subTest(mode=mode):
                altered = []
                capture = HandlerContext._capture_budget
                def capture_with_wrong_proof(context, *args, **kwargs):
                    try:
                        return capture(context, *args, **kwargs)
                    except Exception as error:
                        cause = error.__cause__
                        proof = getattr(cause, '_sdk_clean_budget_begin_refusal', None)
                        if proof is not None and getattr(error, 'budget_native_cutoff', None) is not None:
                            value = 'other' if mode == 'execution_id' else object()
                            cause._sdk_clean_budget_begin_refusal = replace(proof, **{mode: value})
                            altered.append(mode)
                        raise
                case = entry_fixture.HandlerEntryContentionTests()
                with patch.object(HandlerContext, '_capture_budget', capture_with_wrong_proof):
                    current, evidence = case.run_entry(exhaust=True)
                self.assertTrue(altered, evidence)
                self.assertEqual([], evidence['business_calls'], evidence)
                self.assertEqual('running', current.state, evidence)
                self.assertIsNone(current.result, evidence)
