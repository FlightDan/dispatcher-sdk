"""Real AgentApp/Kernel and ToolServer; model adapter is synthetic."""
import json
import os
import socket
import tempfile
import unittest
from urllib.error import URLError
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.validation import ValidationResult


def post(endpoint, token, name, arguments):
    request = Request(endpoint + "/call", data=json.dumps({"name": name, "arguments": arguments}).encode(),
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with urlopen(request, timeout=10 if os.name == "nt" else 2) as response:
        return json.load(response)


class SyntheticAdapter:
    def __init__(self, values=()):
        self.values = values
        self.requests = []
        self.previous = None
        self.stale_denied = False

    def capabilities(self):
        return {"resume": True, "synthetic": True}

    def execute(self, request, context):
        step = len(self.requests)
        self.requests.append(request)
        context.bind_session("goal-session")
        context.charge_turn()
        if self.previous:
            try:
                post(*self.previous, "artifact_publish", {"name": "answer", "value": "STALE"})
            except (URLError, OSError, TimeoutError):
                self.stale_denied = True
            else:
                raise AssertionError("previous tool endpoint remained accessible")
        self.previous = (context.tool_endpoint, context.tool_token)
        if step < len(self.values):
            result = post(*self.previous, "artifact_publish", {"name": "answer", "value": self.values[step]})
            if result.get("isError"):
                raise AssertionError("artifact publication failed")
        return RuntimeResult("response-" + str(step), "goal-session")


class GoalIntegrationTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def _wait_timeout(self):
        return 45 if os.name == "nt" else 15

    def _replay_timeout(self):
        return 15 if os.name == "nt" else 5

    def spec(self, goal=False, required=False):
        config = {"runtime": {"model": "test/model"},
                  "output": {"declared": {"answer": {"type": "text"}},
                             "required": ["answer"] if required else []}}
        if goal:
            config["completion"] = {"mode": "goal", "validator": "check"}
        return ApplicationSpec({"writer": config})

    def test_response_default_executes_once_and_stable_replay(self):
        adapter = SyntheticAdapter()
        with AgentApp(self.spec(), state_dir=self.temp.name, adapter=adapter) as app:
            first = app.writer("task", request_id="stable")
            self.assertEqual(first.wait(self._wait_timeout()), "response-0")
            again = app.writer("task", request_id="stable")
            self.assertEqual(again.invocation_id, first.invocation_id)
            self.assertEqual(again.wait(self._replay_timeout()), "response-0")
            self.assertEqual(len(adapter.requests), 1)

    def test_goal_continuation_keeps_identity_budget_and_artifact_versions(self):
        adapter = SyntheticAdapter(("OLD", "NEW"))
        seen = []
        def validate(ctx):
            seen.append((ctx.response, ctx.artifacts, ctx.session))
            return ValidationResult("continue", {"fix": "change answer"}) if len(seen) == 1 else ValidationResult("passed")
        with AgentApp(self.spec(True, True), state_dir=self.temp.name, adapter=adapter, validators={"check": validate}) as app:
            invocation = app.writer("task", request_id="stable-goal")
            self.assertEqual(invocation.wait(self._wait_timeout()), "response-1")
            self.assertEqual(len(adapter.requests), 2)
            first, second = adapter.requests
            for attr in ("invocation_id", "agent", "workspace", "state_dir", "deadline", "config"):
                self.assertEqual(getattr(first, attr), getattr(second, attr), attr)
            self.assertIsNone(first.session_id)
            self.assertEqual(second.session_id, "goal-session")
            self.assertEqual(second.input, {"validator_feedback": {"feedback": {"fix": "change answer"}, "missing_outputs": []}})
            self.assertEqual(seen, [("response-0", {"answer": "OLD"}, "goal-session"),
                                    ("response-1", {"answer": "NEW"}, "goal-session")])
            self.assertTrue(adapter.stale_denied)
            self.assertEqual(app.store.artifact_history(invocation.invocation_id, "answer"),
                             [{"version": 1, "step": 0, "value": "OLD"},
                              {"version": 2, "step": 1, "value": "NEW"}])
            self.assertEqual(invocation.artifacts, {"answer": "NEW"})
            self.assertEqual(invocation.run.usage["agent_calls"]["spent"], 1)
            self.assertEqual(invocation.run.usage["model_turns"]["spent"], 2)
            self.assertEqual(app.writer("task", request_id="stable-goal").wait(self._replay_timeout()), "response-1")
            self.assertEqual(len(adapter.requests), 2)

    def test_downstream_binding_uses_revised_goal_artifact_and_version(self):
        writer = SyntheticAdapter(("OLD", "NEW"))
        received = []

        class GraphAdapter:
            def capabilities(self):
                return writer.capabilities()

            def execute(self, request, context):
                if request.agent == "writer":
                    return writer.execute(request, context)
                received.append(request.input)
                context.bind_session("consumer-session")
                context.charge_turn()
                return RuntimeResult("consumed", "consumer-session")

        spec = ApplicationSpec({
            "writer": {"completion": {"mode": "goal", "validator": "check"},
                       "output": {"declared": {"answer": {"type": "text"}}, "required": ["answer"]}},
            "consumer": {"inputs": {"value": {"ref": "writer.artifacts.answer"}}},
        }, defaults={"runtime": {"model": "test/model"}})

        def validate(ctx):
            return ValidationResult("passed" if ctx.artifacts.get("answer") == "NEW" else "continue")

        with AgentApp(spec, state_dir=self.temp.name, adapter=GraphAdapter(), validators={"check": validate}) as app:
            invocation = app.writer("task", request_id="goal-graph")
            invocation.run.wait(self._wait_timeout())
            self.assertEqual(received, [{"value": "NEW"}])
            self.assertEqual(app.store.artifact_history(invocation.invocation_id, "answer"), [
                {"version": 1, "step": 0, "value": "OLD"},
                {"version": 2, "step": 1, "value": "NEW"},
            ])
            consumer = next(row for row in app.store.run_rows(invocation.run.run_id) if row["agent"] == "consumer")
            self.assertEqual(consumer["bindings"], [{
                "agent": "writer", "invocation_id": invocation.invocation_id,
                "member": "artifacts.answer", "path": ["value"], "version": 2,
            }])

    def test_missing_required_output_cannot_pass(self):
        seen = []
        def validate(ctx):
            seen.append(ctx.artifacts)
            return ValidationResult("passed" if len(seen) == 1 else "blocked")
        adapter = SyntheticAdapter()
        with AgentApp(self.spec(True, True), state_dir=self.temp.name, adapter=adapter, validators={"check": validate}) as app:
            invocation = app.writer("task")
            with self.assertRaises(AgentExecutionError):
                invocation.wait(self._wait_timeout())
            self.assertEqual(invocation.state, "failed")
            self.assertEqual(len(adapter.requests), 2)
            self.assertEqual(adapter.requests[1].input["validator_feedback"]["missing_outputs"], ["answer"])
            self.assertEqual(invocation.snapshot["result"]["value"]["failure"]["code"], "goal_blocked")

    def test_blocked_and_validator_failure_are_terminal_without_replay(self):
        def raises(_):
            raise RuntimeError("private-secret")
        cases = [(lambda _: ValidationResult("blocked", "needs input"), "goal_blocked"),
                 (raises, "validator_execution_failed"),
                 (lambda _: {"status": "passed"}, "invalid_validator_result")]
        for validator, code in cases:
            with self.subTest(code=code), tempfile.TemporaryDirectory() as directory:
                adapter = SyntheticAdapter()
                with AgentApp(self.spec(True), state_dir=directory, adapter=adapter, validators={"check": validator}) as app:
                    invocation = app.writer("task", request_id="stable")
                    with self.assertRaises(AgentExecutionError):
                        invocation.wait(self._wait_timeout())
                    self.assertEqual(invocation.state, "failed")
                    failure = invocation.snapshot["result"]["value"]["failure"]
                    self.assertEqual(failure["code"], code)
                    self.assertNotIn("private-secret", str(failure))
                    same = app.writer("task", request_id="stable")
                    with self.assertRaises(AgentExecutionError):
                        same.wait(self._replay_timeout())
                    self.assertEqual(len(adapter.requests), 1)

    def test_unknown_validator_rejected_before_admission(self):
        adapter = SyntheticAdapter()
        with AgentApp(self.spec(True), state_dir=self.temp.name, adapter=adapter) as app:
            with self.assertRaisesRegex(ValueError, "registered host validator"):
                app.writer("task", request_id="not-admitted")
            self.assertEqual(adapter.requests, [])
            self.assertIsNone(app.store.by_request("not-admitted"))

    def test_resume_capability_required_before_admission(self):
        for report in ({}, {"resume": False}, {"resume": 1}):
            with self.subTest(report=report), tempfile.TemporaryDirectory() as directory:
                adapter = SyntheticAdapter()
                adapter.capabilities = lambda: report
                with AgentApp(self.spec(True), state_dir=directory, adapter=adapter,
                              validators={"check": lambda _: ValidationResult("passed")}) as app:
                    with self.assertRaisesRegex(ValueError, "resume support"):
                        app.writer("task", request_id="not-admitted")
                    self.assertEqual(adapter.requests, [])
                    self.assertIsNone(app.store.by_request("not-admitted"))

    def test_response_validator_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "requires goal completion"):
            ApplicationSpec({"writer": {"completion": {"mode": "response", "validator": "check"}}})

    def test_blocked_root_does_not_dispatch_dependent(self):
        spec = ApplicationSpec({
            "root": {"completion": {"mode": "goal", "validator": "check"}},
            "consumer": {"inputs": {"value": {"ref": "root.output"}}},
        }, defaults={"runtime": {"model": "test/model"}})
        adapter = SyntheticAdapter()
        with AgentApp(spec, state_dir=self.temp.name, adapter=adapter,
                      validators={"check": lambda _: ValidationResult("blocked")}) as app:
            root = app.root("task")
            with self.assertRaises(AgentExecutionError):
                root.run.wait(self._wait_timeout())
            self.assertEqual([request.agent for request in adapter.requests], ["root"])
            consumer = next(row for row in app.store.run_rows(root.run.run_id) if row["agent"] == "consumer")
            self.assertEqual(consumer["state"], "failed")
            self.assertIsNone(consumer["command"])
            self.assertEqual(consumer["result"]["value"]["failure"]["code"], "upstream_failure")

    def test_continuation_exhausts_budget_without_replay(self):
        spec = ApplicationSpec({"writer": {"runtime": {"model": "test/model"},
            "completion": {"mode": "goal", "validator": "check"}, "budget": {"model_turns": 1}}})
        adapter = SyntheticAdapter()
        with AgentApp(spec, state_dir=self.temp.name, adapter=adapter,
                      validators={"check": lambda _: ValidationResult("continue")}) as app:
            invocation = app.writer("task", request_id="budget")
            with self.assertRaises(AgentExecutionError):
                invocation.wait(self._wait_timeout())
            self.assertEqual(invocation.state, "failed")
            self.assertEqual(invocation.snapshot["result"]["value"]["failure"]["code"], "budget_exhausted")
            self.assertEqual(invocation.run.usage["model_turns"]["spent"], 1)
            self.assertEqual(len(adapter.requests), 2)
            self.assertEqual(adapter.requests[1].session_id, "goal-session")
            with self.assertRaises(AgentExecutionError):
                app.writer("task", request_id="budget").wait(self._replay_timeout())
            self.assertEqual(len(adapter.requests), 2)


if __name__ == "__main__":
    unittest.main()
