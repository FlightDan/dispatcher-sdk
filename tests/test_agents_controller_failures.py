"""Controller authority failures through the actual SDK, synthetic models."""
import json
import tempfile
import threading
import time
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.execution_kernel import EffectRecoveryRequiredError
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
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 30}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                execute = app.coordination.execute
                def fail_after_children(run_id, context):
                    execute(run_id, context)
                    raise RuntimeError("synthetic controller failure after quiescence")
                app.coordination.execute = fail_after_children
                invocation = app.root("work")
                self.assertEqual(invocation.wait(15), "DONE")
                with self.assertRaises(AgentExecutionError):
                    invocation.run.wait(15)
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
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 35}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                execute = app.coordination.execute
                def pause_after_children(run_id, context):
                    result = execute(run_id, context)
                    def unresolved():
                        entered.set()
                        if not release.wait(15):
                            raise RuntimeError("synthetic gate timed out")
                        return result
                    return context.effects.execute_once("controller-cleanup:" + run_id,
                        "synthetic.controller.cleanup", {}, unresolved)
                app.coordination.execute = pause_after_children
                invocation = app.root("work")
                try:
                    self.assertEqual(invocation.wait(15), "DONE")
                    self.assertTrue(entered.wait(5))
                    saved = app.store.controller(invocation.run.run_id)
                    snapshot = app.runtime.kernel.get(saved["command"]["execution_id"])
                    with self.assertRaises(EffectRecoveryRequiredError):
                        app.runtime.cancel(snapshot.execution_id, expected_revision=snapshot.revision,
                                           reason="synthetic controller revocation")
                    self.assertEqual(invocation.run.snapshot["state"], "recovery_required")
                    with self.assertRaises(AgentExecutionError) as raised:
                        invocation.run.wait(2)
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
                     "budget": {"seconds": 40}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                # Reduce the host semaphore to reproduce saturation with two
                # actual SDK callers. This does not alter Kernel storage.
                app.coordination._wait_slots = threading.BoundedSemaphore(2)
                invocation = app.root("work")
                try:
                    output = invocation.wait(20)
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
                    invocation.run.wait(10)
                self.assertEqual(seen, ["root", "middle"])
                leaf = next(row for row in app.store.run_rows(invocation.run.run_id) if row["agent"] == "leaf")
                self.assertEqual(leaf["result"]["value"]["failure"]["code"], "agent_capacity_deadlock")
                self.assertIsNotNone(leaf["command"])
                self.assertEqual(invocation.run.snapshot["state"], "failed")
