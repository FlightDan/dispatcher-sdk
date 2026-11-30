"""A proven on-time return remains distinct from its later SDK decision."""

import contextlib
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import SQLiteKernel
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, ClockCheckpoint, DeadlineConstraint
from dispatcher_sdk.execution_kernel.context import HandlerContext, HandlerEffects
from dispatcher_sdk.execution_kernel.contracts import ExecutionCommandV2, ExecutionResultV2, RetryPolicy
from dispatcher_sdk.execution_kernel.errors import StorageIsolationError


class LateCompletionDecisionTests(unittest.TestCase):
    def test_tightened_return_cutoff_uses_conservative_rounded_floor(self):
        anchor = ClockCheckpoint(1700000080.7362332, 1000075.8960085672, "domain")
        sample = ClockCheckpoint(1700000080.7362332, 1000075.9692303671, "domain")
        original = BudgetEnvelope((DeadlineConstraint("execution:job", "execution", 1700000081),), anchor)
        floor = original.recheckpoint(sample=sample).checkpoint.wall_at
        self.assertLess(original.view(sample=sample).observed_at, floor)
        tightened = BudgetEnvelope((DeadlineConstraint("execution:job", "execution", floor),), anchor)
        with self.assertRaises(ValueError):
            SQLiteKernel._assert_boundary_return_budget(original, tightened, sample)

    def test_on_time_return_can_be_decided_after_original_work_deadline(self):
        directory_owner = tempfile.TemporaryDirectory(prefix="sdk-late-decision-")
        self.addCleanup(directory_owner.cleanup)
        with contextlib.nullcontext(directory_owner.name) as directory:
            root = Path(directory)
            kernel = SQLiteKernel(root / "kernel.sqlite")
            self.addCleanup(kernel.close)
            command = ExecutionCommandV2(
                "late-decision", "key", "registry", "corr", None, "work", 1,
                RetryPolicy(), 1.0, {},
            )
            kernel.submit(command)
            lease = kernel.claim_and_start(
                "owner", execution_id=command.execution_id,
                lease_seconds=10, completion_admission_version=1,
            )
            kernel._register_completion_intent(
                lease, intent_id="intent", kernel_store_id=kernel._completion_clock_store_id,
                runtime_source_id="runtime", journal_path=str(root / "journal"),
                journal_incarnation_id="incarnation", timeout_seconds=.5,
            )
            budget = kernel.prepare_execution_budget(lease).enter_handler(
                1.0, origin_id="execution:" + command.execution_id,
            )
            budget = kernel.confirm_handler_entry(lease, budget)
            context = HandlerContext(
                command, lease, HandlerEffects(kernel, lease, lambda: True),
                budget_envelope=budget,
            )
            self.addCleanup(context.close)
            active = threading.Event()
            active.set()
            stopped = threading.Event()
            owner = kernel._register_handler_completion_owner(lease, active, stopped)
            self.addCleanup(kernel._release_handler_completion_owner, owner)
            token, observation = kernel._capture_owned_return(
                owner, lease, context, {"kind": "ok", "value": {"actual": "value"}},
            )
            started = kernel.get(command.execution_id).started_at
            result = ExecutionResultV2(
                "result", command.execution_id, "succeeded", lease.attempt, lease.fence,
                [], started, max(started, observation.completed_at), "corr", None,
                {"actual": "value"}, None,
            )
            self.assertGreater(observation.envelope.view(sample=observation.sample).remaining_work_seconds, 0)
            deadline = observation.envelope.deadline_monotonic(sample=observation.sample)
            self.assertIsNotNone(deadline)
            threading.Event().wait(max(0, deadline - time.monotonic()) + .1)
            self.assertGreater(time.monotonic(), deadline)
            snapshot = kernel._complete_owned_handler_result(
                owner, lease, result, authority_lock=threading.Lock(), captured_return=token,
            )
            self.assertEqual(snapshot.state, "succeeded")
            self.assertEqual(snapshot.result.to_dict(), result.to_dict())
            authority = kernel._get_completion_delivery_authority("intent", timeout_seconds=.5)
            self.assertEqual(authority["decision"], result.to_dict())
            self.assertEqual(authority["return"]["outcome"]["value"], {"actual": "value"})

    def test_lease_expiring_during_decision_rolls_back_result_and_authority(self):
        directory_owner = tempfile.TemporaryDirectory(prefix="sdk-late-decision-expiry-")
        self.addCleanup(directory_owner.cleanup)
        with contextlib.nullcontext(directory_owner.name) as directory:
            root = Path(directory)
            kernel = SQLiteKernel(root / "kernel.sqlite")
            self.addCleanup(kernel.close)
            command = ExecutionCommandV2(
                "expiring-decision", "key", "registry", "corr", None, "work", 1,
                RetryPolicy(), 1.0, {},
            )
            kernel.submit(command)
            lease = kernel.claim_and_start(
                "owner", execution_id=command.execution_id,
                lease_seconds=3.0, completion_admission_version=1,
            )
            kernel._register_completion_intent(
                lease, intent_id="intent", kernel_store_id=kernel._completion_clock_store_id,
                runtime_source_id="runtime", journal_path=str(root / "journal"),
                journal_incarnation_id="incarnation", timeout_seconds=.5,
            )
            budget = kernel.prepare_execution_budget(lease).enter_handler(
                1.0, origin_id="execution:" + command.execution_id,
            )
            budget = kernel.confirm_handler_entry(lease, budget)
            context = HandlerContext(command, lease, HandlerEffects(kernel, lease, lambda: True),
                                     budget_envelope=budget)
            self.addCleanup(context.close)
            active = threading.Event()
            active.set()
            owner = kernel._register_handler_completion_owner(lease, active, threading.Event())
            self.addCleanup(kernel._release_handler_completion_owner, owner)
            token, observation = kernel._capture_owned_return(
                owner, lease, context, {"kind": "ok", "value": "original"},
            )
            started = kernel.get(command.execution_id).started_at
            result = ExecutionResultV2(
                "result", command.execution_id, "succeeded", lease.attempt, lease.fence,
                [], started, max(started, observation.completed_at), "corr", None, "original", None,
            )
            original_check = kernel._assert_boundary_return_budget

            def expire_during_check(*args):
                self.assertLess(time.time(), lease.expires_at)
                threading.Event().wait(max(0, lease.expires_at - time.time()) + .1)
                return original_check(*args)

            with patch.object(kernel, "_assert_boundary_return_budget", side_effect=expire_during_check):
                with self.assertRaises(StorageIsolationError):
                    kernel._complete_owned_handler_result(
                        owner, lease, result, authority_lock=threading.Lock(), captured_return=token,
                    )
            self.assertEqual(kernel.get(command.execution_id).state, "running")
            self.assertIsNone(kernel._get_completion_delivery_authority("intent", timeout_seconds=.5))


if __name__ == "__main__":
    unittest.main()
