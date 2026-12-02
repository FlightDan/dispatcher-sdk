from __future__ import annotations

from contextlib import nullcontext
import multiprocessing
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.execution_kernel import ExecutionCommandV2, Kernel, RetryPolicy
from dispatcher_sdk.orchestrator import Orchestrator


class Clock:
    def __init__(self, value=100.0):
        self.value = value

    def __call__(self):
        return self.value


def echo(payload, context):
    return payload


def mutate_file(payload, context):
    with open(payload["invocations"], "a", encoding="utf-8") as invocation:
        invocation.write(str(context.lease.attempt) + "\n")

    def perform():
        with open(payload["marker"], "a", encoding="utf-8") as marker:
            marker.write("mutation\n")
            marker.flush()
            os.fsync(marker.fileno())
        if payload["crash_window"] == "before_commit":
            os._exit(37)
        return {"receipt": payload["operation_id"], "content": "mutation\n"}

    # These cases witness an Effect crash with a confirmed clock. Exclude a
    # concurrent monitor arm during that phase; a crash after an unconfirmed
    # sampling marker must instead keep recovery fenced (covered separately).
    gate = context._budget_lock if context.lease.attempt == 1 else nullcontext()
    with gate:
        if context.lease.attempt == 1:
            capture = context._budget_capture
            assert context._entry_confirmed, "fixture crashed before confirmed handler entry"
            assert capture is None or capture._pending is None, "fixture has a pending clock fact"
            with context._kernel._control_lock(.1):
                guard = context._kernel._connection.execute(
                    "SELECT token FROM kernel_budget_samples WHERE execution_id=? LIMIT 1",
                    (context.lease.execution_id,)).fetchone()
                assert guard is None, "fixture has an unresolved durable sampling guard"
        response = context.effects.execute_once(
            payload["effect_id"], "append-file", payload, perform
        )
        if payload["crash_window"] == "after_commit" and context.lease.attempt == 1:
            os._exit(38)
        return response


# The same deployment and handler code is used before and after every restart.
echo.__execution_kernel_revision__ = "sdk-recovery-echo-v1"
mutate_file.__execution_kernel_revision__ = "sdk-recovery-file-v1"
HANDLERS = {"echo": echo, "mutate": mutate_file}


def run_worker(path, now):
    # Both the initial execution and replay run here. An erroneous replay of
    # perform must fail the child exit-code assertion, never exit the test runner.
    runtime = Kernel.open_sqlite(
        path, HANDLERS, now=Clock(now), lease_seconds=2, isolation_mode="thread"
    )
    try:
        runtime.run_once()
    finally:
        runtime.close()


class SDKRecoveryTests(unittest.TestCase):
    def setUp(self):
        if self._testMethodName == "test_restart_waits_for_persisted_lease_then_backoff_without_business_retry":
            from tests._acceptance_evidence import retained_directory
            from tests._storage_evidence import StorageEvidence
            root = retained_directory("sdk-restart-publication-")
            self.storage_evidence = StorageEvidence(root, self)
            self.storage_evidence.start(include_kernel=True)
            self.addCleanup(self.storage_evidence.stop)
            self.addCleanup(self.storage_evidence.save)
        else:
            temporary = tempfile.TemporaryDirectory()
            self.addCleanup(temporary.cleanup)
            root = Path(temporary.name)
        self.path = root / "recovery.sqlite3"
        self.marker = root / "mutation.txt"
        self.invocations = root / "invocations.txt"
        self.clock = Clock()
        self.open_stack()

    def tearDown(self):
        if hasattr(self, "storage_evidence"):
            self.storage_evidence.save(phase="before_cleanup")

    def open_stack(self):
        self.runtime = Kernel.open_sqlite(
            self.path, HANDLERS, now=self.clock, lease_seconds=2, isolation_mode="thread"
        )
        self.addCleanup(self.runtime.close)
        self.sdk = Orchestrator(
            self.path, self.runtime.kernel, runtime=self.runtime, clock=self.clock
        )

    def restart(self):
        revision = self.runtime.registry_revision
        self.runtime.close()
        self.open_stack()
        self.assertEqual(self.runtime.registry_revision, revision)

    def register(self, *, handler="echo", attempts=2, backoff=7, payload=None):
        self.command = ExecutionCommandV2(
            execution_id="execution", idempotency_key="original-key",
            registry_revision=self.runtime.registry_revision, correlation_id="run",
            causation_id=None, handler_id=handler, handler_contract_version=1,
            retry_policy=RetryPolicy(
                max_attempts=attempts, initial_backoff_seconds=backoff,
                backoff_multiplier=1, max_backoff_seconds=backoff,
            ),
            timeout_seconds=20, payload={"input": "frozen"} if payload is None else payload,
        )
        self.original_command = self.command.to_dict()
        self.sdk.create_run("run", command_id="create")
        self.sdk.apply_operations(
            "run", command_id="dispatch", expected_revision=0,
            application_state={"business_repairs_used": 0},
            operations=[
                {"kind": "add_task", "task_id": "task", "command": self.original_command},
                {"kind": "dispatch", "task_id": "task"},
            ],
        )
        self.assertEqual(self.sdk.flush(), 1)

    def assert_business_unchanged(self):
        state = self.sdk.get_run("run")
        self.assertEqual(state["state"], "running")
        self.assertEqual(state["application_state"], {"business_repairs_used": 0})
        attempts = state["tasks"]["task"]["attempts"]
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0]["command"], self.original_command)
        self.assertEqual(self.sdk.inspect_execution("execution").command.to_dict(),
                         self.original_command)

    def child_worker(self, expected_exit):
        process = multiprocessing.get_context("spawn").Process(
            target=run_worker, args=(str(self.path), self.clock.value)
        )
        process.start()
        try:
            process.join(30 if os.name == "nt" else 15)
            self.assertFalse(process.is_alive(), "recovery worker exceeded its deadline")
            self.assertEqual(process.exitcode, expected_exit)
        finally:
            if process.is_alive():
                process.kill()
                process.join(5)
            process.close()

    def test_restart_waits_for_persisted_lease_then_backoff_without_business_retry(self):
        self.register()
        lease = self.runtime.kernel.claim_and_start(
            "lost-worker", registry_revision=self.runtime.registry_revision
        )
        self.sdk.sync()
        before = self.sdk.inspect_execution("execution")
        self.assertGreater(lease.expires_at, self.clock.value + self.runtime.lease_seconds)
        self.clock.value = lease.expires_at - 0.25
        self.restart()
        for _ in range(3):
            self.assertEqual(self.runtime.reap(), [])
            self.assertEqual(self.sdk.flush(), 0)
            self.assertIsNone(self.runtime.run_once())
            self.sdk.sync()
            self.assertEqual(self.sdk.inspect_execution("execution"), before)
            self.assert_business_unchanged()

        self.clock.value = lease.expires_at
        self.assertEqual(len(self.runtime.reap()), 1)
        queued = self.sdk.inspect_execution("execution")
        self.assertEqual(queued.state, "queued")
        self.assertEqual(queued.attempt, 1)
        self.assertEqual(queued.redelivery_count, 1)
        self.assertEqual(queued.next_attempt_at, self.clock.value + 7)
        self.clock.value = queued.next_attempt_at - 0.25
        self.restart()
        for _ in range(3):
            self.assertIsNone(self.runtime.run_once())
            self.sdk.sync()
            self.assertEqual(self.sdk.inspect_execution("execution"), queued)
            self.assert_business_unchanged()
        self.clock.value = queued.next_attempt_at
        from dispatcher_sdk.execution_kernel import runtime as runtime_module
        from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, sample_clock
        import json
        import traceback

        publication = {"original_command": self.original_command, "passes": [], "results": []}
        original_result = self.runtime._outcome_result

        def retained_result(*args):
            result = original_result(*args)
            publication["results"].append(result.to_dict())
            return result

        # A factual publication retry may return running; it does not permit
        # another handler call or restart either execution's original budget.
        with patch.object(runtime_module, "invoke_handler", wraps=runtime_module.invoke_handler) as business, \
                patch.object(self.runtime, "_outcome_result", side_effect=retained_result):
            try:
                terminal = self.runtime.run_once()
                publication["original_return"] = terminal.to_dict()
                limits = self.runtime.kernel.get_execution_limits("execution")
                envelope = BudgetEnvelope.from_dict(limits["envelope"])
                native_deadline = envelope.deadline_monotonic(
                    sample=sample_clock(wall_time=self.clock.value))
                self.assertIsNotNone(native_deadline)
                publication["original_budget"] = envelope.to_dict()
                # Share the API's existing .5-second maintenance allowance,
                # further limited by the original execution's remaining time.
                deadline = min(native_deadline, time.monotonic() + .5)
                publication["maintenance_deadline"] = deadline
                while terminal.state == "running" and time.monotonic() < deadline:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    reports = self.runtime.recover_completions(timeout_seconds=min(.1, remaining))
                    publication["passes"].append(list(reports))
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    with self.runtime.kernel._control_lock(min(.1, remaining)):
                        terminal = self.runtime.kernel.get("execution")
                    if terminal.state == "running":
                        time.sleep(min(.005, max(0., deadline - time.monotonic())))
                self.assertEqual(business.call_count, 1)
                self.assertEqual(terminal.state, "succeeded")
                self.assertEqual(publication["results"], [terminal.result.to_dict()])
                final_budget = BudgetEnvelope.from_dict(
                    self.runtime.kernel.get_execution_limits("execution")["envelope"])
                self.assertEqual(final_budget.constraints, envelope.constraints)
                self.assertEqual(final_budget.started_at, envelope.started_at)
                publication["canonical_return"] = terminal.to_dict()
            except BaseException as error:
                publication["raw_error"] = traceback.format_exception(type(error), error, error.__traceback__)
                raise
            finally:
                publication["business_calls"] = business.call_count
                self.storage_evidence.save(phase="original-publication", checkpoint=publication)
                (self.path.parent / "publication.json").write_text(json.dumps(publication, indent=2))
        self.sdk.sync()
        self.assertEqual(terminal.state, "succeeded")
        self.assertEqual(terminal.attempt, 2)
        self.assertGreater(terminal.fence, lease.fence)
        self.assertEqual(terminal.result.value, self.original_command["payload"])
        self.assertEqual(len(self.runtime.kernel.result_outbox()), 1)
        self.assert_business_unchanged()

    def effect_crash(self, window, attempts):
        self.register(handler="mutate", attempts=attempts, backoff=0, payload={
            "marker": str(self.marker), "effect_id": "file-effect",
            "invocations": str(self.invocations),
            "operation_id": "original-operation", "crash_window": window,
        })
        self.runtime.close()
        self.child_worker(37 if window == "before_commit" else 38)
        self.open_stack()
        running = self.sdk.inspect_execution("execution")
        self.assertEqual(running.state, "running")
        self.assertEqual(running.attempt, 1)
        self.assertIsNone(running.result)
        self.assertEqual(self.marker.read_text(encoding="utf-8"), "mutation\n")
        self.assertEqual(self.runtime.kernel.result_outbox(), [])
        limits = self.runtime.kernel.get_execution_limits("execution")
        self.assertEqual(limits["entry_state"], "confirmed")
        self.assertIsNotNone(limits["envelope"]["started_at"])
        # The spawned process owned the thread-mode producer and was joined
        # above. Recover only that exact generation, while recording that its
        # final diagnostic evidence may have been lost with the process.
        kernel = self.runtime.kernel
        producers = kernel.lifecycle_list_open_producers()['producers']
        matches = [p for p in producers if (p['execution_id'], p['attempt'], p['fence']) ==
                   (running.execution_id, running.attempt, running.fence)]
        self.assertEqual(len(matches), 1)
        token = matches[0]['token']
        journal = self.runtime._settlement_journal
        def verify(credential, operation, identity, event):
            proof = (event or {}).get('proof', {})
            committed = operation == 'ack' and journal.lifecycle_receipt_committed(
                {key: identity[key] for key in ('execution_id', 'attempt', 'fence')},
                event['phase'], event['payload'], store_id=event['store_id'],
                outbox_sequence=event['sequence'])
            return {'allowed': True, 'expires_at': kernel._wall_time() + 1000,
                    'producer_dead': operation == 'recover' and proof.get('joined') is True,
                    'evidence_unknown_acknowledged': proof.get('unknown_acknowledged') is True,
                    'receiver_committed': committed}
        kernel._lifecycle_verifier = verify
        identity = (running.execution_id, running.attempt, running.fence)
        self.assertTrue(kernel.lifecycle_recover_producer(token,
            {'joined': True, 'unknown_acknowledged': True}, identity=identity))
        self.runtime._retry_diagnostic_notes(time.monotonic() + 2, wait_for_writer=True)
        self.assertIsNone(kernel.lifecycle_peek(execution_id=running.execution_id))
        return running

    def assert_effect_replay(self, running):
        self.runtime.close()
        self.child_worker(0)
        self.open_stack()
        self.runtime.recover_completions(timeout_seconds=5)
        self.sdk.sync()
        terminal = self.sdk.inspect_execution("execution")
        self.assertEqual(terminal.state, "succeeded")
        self.assertEqual(terminal.attempt, 2)
        self.assertGreater(terminal.fence, running.fence)
        self.assertEqual(terminal.result.value,
                         {"receipt": "original-operation", "content": "mutation\n"})
        self.assertEqual(terminal.result.effect_ids, ["file-effect"])
        self.assertEqual(self.marker.read_text(encoding="utf-8"), "mutation\n")
        self.assertEqual(len(self.runtime.kernel.result_outbox()), 1)
        self.assert_business_unchanged()

    def assert_effect_recovery_budget_exhausted(self, running):
        before = self.runtime.kernel.get_effect("file-effect")
        cutoff = self.runtime.kernel.get_execution_limits("execution")["envelope"]["constraints"]
        self.assertLess(cutoff[0]["deadline_at"], self.clock.value)
        self.runtime.close()
        self.child_worker(0)
        self.open_stack()
        self.runtime.recover_completions(timeout_seconds=5)
        self.sdk.sync()
        terminal = self.sdk.inspect_execution("execution")
        self.assertEqual(terminal.state, "timed_out", terminal.result.error)
        self.assertEqual(terminal.result.error.code, "handler_timeout")
        self.assertEqual(terminal.attempt, 2)
        self.assertGreater(terminal.fence, running.fence)
        self.assertEqual(self.runtime.kernel.get_execution_limits("execution")["envelope"]["constraints"], cutoff)
        self.assertEqual(self.runtime.kernel.get_effect("file-effect"), before)
        self.assertEqual(before.response, {"receipt": "original-operation", "content": "mutation\n"})
        self.assertEqual(self.invocations.read_text(), "1\n")
        self.assertEqual(self.marker.read_text(), "mutation\n")
        self.assertEqual(len(self.runtime.kernel.result_outbox()), 1)
        self.assert_business_unchanged()

    def test_crash_after_mutation_requires_explicit_applied_resolution_at_one_attempt(self):
        running = self.effect_crash("before_commit", 1)
        self.assertEqual(self.runtime.kernel.get_effect("file-effect").state, "performing")
        self.clock.value = running.lease.expires_at
        self.runtime.reap()
        self.sdk.sync()
        parked = self.sdk.inspect_execution("execution")
        self.assertEqual(parked.state, "recovery_required")
        self.assertEqual(parked.recovery_effect_id, "file-effect")
        self.assertIsNone(parked.result)
        self.assertEqual(self.runtime.kernel.result_outbox(), [])
        self.assert_business_unchanged()
        self.restart()
        effect = self.runtime.kernel.get_effect("file-effect")
        self.assertEqual(effect.state, "indeterminate")
        self.assertEqual(self.runtime.pending_recoveries()[0].execution_id, "execution")
        response = {"receipt": "original-operation", "content": self.marker.read_text()}
        resolved = self.sdk.resolve_effect(
            "file-effect", decision="applied", response=response,
            expected_revision=effect.revision, recovery_id="reconciled-file",
        )
        self.assertEqual(resolved.state, "committed")
        self.assertEqual(self.sdk.inspect_execution("execution").state, "queued")
        self.assert_effect_recovery_budget_exhausted(running)

    def test_committed_effect_survives_crash_and_expired_recovery_denies_business(self):
        running = self.effect_crash("after_commit", 2)
        self.assertEqual(self.runtime.kernel.get_effect("file-effect").state, "committed")
        self.clock.value = running.lease.expires_at
        self.runtime.reap()
        self.sdk.sync()
        self.assertEqual(self.sdk.inspect_execution("execution").state, "queued")
        self.assertEqual(self.runtime.pending_recoveries(), [])
        self.assert_effect_recovery_budget_exhausted(running)

    def test_explicit_applied_recovery_within_original_budget_reuses_response(self):
        running = self.effect_crash("before_commit", 1)
        # The host witnessed child death and reconciles immediately while the
        # original deadline remains live, using the supported recovery signal.
        cutoff = self.runtime.kernel.get_execution_limits("execution")["envelope"]["constraints"]
        self.runtime.kernel.require_effect_recovery(running.lease, "file-effect")
        effect = self.runtime.kernel.get_effect("file-effect")
        self.sdk.resolve_effect("file-effect", decision="applied",
            response={"receipt": "original-operation", "content": self.marker.read_text()},
            expected_revision=effect.revision, recovery_id="immediate-reconciliation")
        self.assert_effect_replay(running)
        self.assertEqual(self.invocations.read_text(), "1\n2\n")
        self.assertEqual(self.runtime.kernel.get_execution_limits("execution")["envelope"]["constraints"], cutoff)


if __name__ == "__main__":
    unittest.main()
