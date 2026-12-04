"""Controller authority failures through the actual SDK, synthetic models."""
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.execution_kernel import CASConflictError, EffectRecoveryRequiredError, Kernel, RetryPolicy
try:
    from tests.test_agents_coordination import tool
except ModuleNotFoundError:
    from test_agents_coordination import tool


def value(response):
    return json.loads(response["content"][0]["text"])


class ControllerFailureTests(unittest.TestCase):
    def require_loopback(self):
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(str(exc))

    def test_controller_failure_after_model_success_cannot_finish_run_successfully(self):
        self.require_loopback()
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                return RuntimeResult("DONE", None)
        spec = ApplicationSpec({"root": {"access": {"invoke": ["root"]}}},
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 90 if os.name == "nt" else 30}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                execute = app.coordination.execute
                def fail_after_children(run_id, context):
                    execute(run_id, context)
                    raise RuntimeError("synthetic controller failure after quiescence")
                app.coordination.execute = fail_after_children
                invocation = app.root("work")
                self.assertEqual(invocation.wait(45 if os.name == "nt" else 15), "DONE")
                with self.assertRaises(AgentExecutionError):
                    invocation.run.wait(45 if os.name == "nt" else 15)
                self.assertEqual(invocation.run.snapshot["state"], "failed")
                self.assertEqual(invocation.state, "succeeded")

    def test_controller_recovery_is_public_after_all_models_succeeded(self):
        self.require_loopback()
        entered, release = threading.Event(), threading.Event()
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                return RuntimeResult("DONE", None)
        spec = ApplicationSpec({"root": {"access": {"invoke": ["root"]}}},
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 90 if os.name == "nt" else 35}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                execute = app.coordination.execute
                def pause_after_children(run_id, context):
                    result = execute(run_id, context)
                    def unresolved():
                        entered.set()
                        if not release.wait(45 if os.name == "nt" else 15):
                            raise RuntimeError("synthetic gate timed out")
                        return result
                    return context.effects.execute_once("controller-cleanup:" + run_id,
                        "synthetic.controller.cleanup", {}, unresolved)
                app.coordination.execute = pause_after_children
                invocation = app.root("work")
                try:
                    self.assertEqual(invocation.wait(45 if os.name == "nt" else 15), "DONE")
                    self.assertTrue(entered.wait(20 if os.name == "nt" else 5))
                    saved = app.store.controller(invocation.run.run_id)
                    snapshot = app.runtime.kernel.get(saved["command"]["execution_id"])
                    with self.assertRaises(EffectRecoveryRequiredError):
                        app.runtime.cancel(snapshot.execution_id, expected_revision=snapshot.revision,
                                           reason="synthetic controller revocation")
                    self.assertEqual(invocation.run.snapshot["state"], "recovery_required")
                    with self.assertRaises(AgentExecutionError) as raised:
                        invocation.run.wait(10 if os.name == "nt" else 2)
                    self.assertEqual(raised.exception.snapshot["state"], "recovery_required")
                    self.assertEqual(app.orchestrator.get_run(invocation.run.run_id)["state"], "running")
                    self.assertTrue(all(row["state"] == "succeeded" for row in app.store.run_rows(invocation.run.run_id)))
                finally:
                    release.set()

    def test_suspended_callers_at_capacity_return_explicit_deadlock_failure(self):
        self.require_loopback()
        seen, responses = [], []
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                seen.append(request.agent)
                if request.agent in {"root", "middle"}:
                    target = "middle" if request.agent == "root" else "leaf"
                    responses.append(value(tool(context, "agent_call", agent=target, input="work", request_id=target)))
                return RuntimeResult("DONE", None)
        spec = ApplicationSpec({
            "root": {}, "middle": {"access": {"invoke": ["root"]}},
            "leaf": {"access": {"invoke": ["middle"]}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 1},
                     "budget": {"seconds": 120 if os.name == "nt" else 40}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                # Reduce the host semaphore to reproduce saturation with two
                # actual SDK callers. This does not alter Kernel storage.
                app.coordination._wait_slots = threading.BoundedSemaphore(2)
                invocation = app.root("work")
                try:
                    output = invocation.wait(60 if os.name == "nt" else 20)
                except Exception as exc:
                    rows = app.store.run_rows(invocation.run.run_id)
                    facts = {'seen': seen, 'responses': responses,
                             'waiting': dict(app._waiting),
                             'waiters': list(app.coordination._waiters),
                             'rows': [{'agent': row['agent'], 'state': row['state'],
                                       'result': row['result'],
                                       'diagnostics': app.store.diagnostics(row['invocation_id'])}
                                      for row in rows]}
                    if hasattr(exc, 'add_note'):
                        exc.add_note(json.dumps(facts, sort_keys=True))
                    else:
                        raise AssertionError(json.dumps(facts, sort_keys=True)) from exc
                    raise
                self.assertEqual(output, "DONE")
                with self.assertRaises(AgentExecutionError):
                    invocation.run.wait(30 if os.name == "nt" else 10)
                self.assertEqual(seen, ["root", "middle"])
                leaf = next(row for row in app.store.run_rows(invocation.run.run_id) if row["agent"] == "leaf")
                self.assertEqual(leaf["result"]["value"]["failure"]["code"], "agent_capacity_deadlock")
                self.assertIsNotNone(leaf["command"])
                self.assertEqual(invocation.run.snapshot["state"], "failed")

    def test_adopt_race_with_worker_claim_preserves_submitted_child_and_rejects_unbound(self):
        for bound in (True, False):
            with self.subTest(bound=bound), tempfile.TemporaryDirectory() as directory:
                child_entered, release_child = threading.Event(), threading.Event()
                workers, raced_errors = [], []
                runtime_ref = SimpleNamespace(runtime=None)

                def child_handler(payload, context):
                    child_entered.set()
                    if not release_child.wait(15 if os.name == "nt" else 5):
                        raise TimeoutError("child release timed out")
                    return "DONE"
                child_handler.__execution_kernel_revision__ = "adopt-race-v1"

                def parent_handler(payload, context):
                    active_runtime = runtime_ref.runtime
                    child_id = payload["child_id"]
                    child_cmd = active_runtime.command(
                        "child",
                        execution_id=child_id,
                        idempotency_key=child_id,
                        correlation_id=child_id,
                        timeout_seconds=30 if os.name == "nt" else 15,
                        retry_policy=RetryPolicy(max_attempts=1),
                        payload={},
                    )
                    if payload["bound"]:
                        active_runtime.submit_child(
                            child_cmd,
                            parent_lease=context.lease,
                            budget_envelope=context.budget_envelope.derive(
                                source="tool", origin_id=child_id, timeout_seconds=30 if os.name == "nt" else 15
                            ),
                        )
                    else:
                        active_runtime.submit(child_cmd)
                    return context.children.wait_for(
                        child_id,
                        request_id="wait-" + child_id,
                        timeout_seconds=30 if os.name == "nt" else 15,
                    )
                parent_handler.__execution_kernel_revision__ = "adopt-race-v1"

                runtime = Kernel.open_sqlite(
                    Path(directory) / "kernel.sqlite3",
                    {"parent": parent_handler, "child": child_handler},
                    isolation_mode="thread",
                    max_thread_workers=4,
                    child_capacity=2,
                    max_child_depth=1,
                )
                runtime_ref.runtime = runtime
                try:
                    original_adopt = runtime.adopt_child

                    def adopt_after_worker_claim(execution_id, **kwargs):
                        worker = threading.Thread(target=lambda: runtime.run_once(execution_id=execution_id))
                        workers.append(worker)
                        worker.start()
                        if not child_entered.wait(15 if os.name == "nt" else 5):
                            raise TimeoutError("child worker did not claim before adopt_child")
                        try:
                            return original_adopt(execution_id, **kwargs)
                        except CASConflictError as exc:
                            raced_errors.append(str(exc))
                            raise
                        finally:
                            release_child.set()

                    child_id = "bound-child" if bound else "unbound-child"
                    parent_id = "parent-" + child_id
                    runtime.submit(
                        runtime.command(
                            "parent",
                            execution_id=parent_id,
                            idempotency_key=parent_id,
                            correlation_id=parent_id,
                            timeout_seconds=45 if os.name == "nt" else 20,
                            retry_policy=RetryPolicy(max_attempts=1),
                            payload={"bound": bound, "child_id": child_id},
                        )
                    )
                    with patch.object(runtime, "adopt_child", side_effect=adopt_after_worker_claim):
                        parent_result = runtime.run_once(execution_id=parent_id)
                    release_child.set()
                    for worker in workers:
                        worker.join(15 if os.name == "nt" else 5)
                    self.assertEqual(raced_errors, ["only a queued child may acquire inherited limits"])
                    self.assertEqual(runtime.kernel.get(child_id).state, "succeeded")
                    if bound:
                        self.assertEqual(parent_result.state, "succeeded")
                        self.assertEqual(parent_result.result.value["value"], "DONE")
                    else:
                        self.assertEqual(parent_result.state, "failed")
                        self.assertIn("only a queued child may acquire inherited limits",
                                      parent_result.result.error.message)
                finally:
                    release_child.set()
                    for worker in workers:
                        worker.join(15 if os.name == "nt" else 5)
                    runtime.close()
