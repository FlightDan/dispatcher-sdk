"""Real Kernel/Orchestrator integration; adapters here are explicitly synthetic.

These tests establish SDK plumbing, not OpenCode/model acceptance.
"""
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.store import AgentConflictError


class ToolAdapter:
    def __init__(self):
        self.calls = []

    def capabilities(self):
        return {"synthetic": True}

    def execute(self, request, context):
        self.calls.append(request.invocation_id)
        context.bind_session("test-session:" + request.invocation_id)
        context.charge_turn()
        def tool(name, arguments):
            body = json.dumps({"name": name, "arguments": arguments}).encode()
            req = Request(context.tool_endpoint + "/call", data=body,
                          headers={"Authorization": "Bearer " + context.tool_token,
                                   "Content-Type": "application/json"})
            with urlopen(req, timeout=5) as response:
                return json.load(response)
        written = tool("file_write", {"path": "result.txt", "content": request.input})
        if written.get("isError"):
            raise RuntimeError("allowed write failed")
        published = tool("artifact_publish", {"name": "answer", "value": "result.txt"})
        if published.get("isError"):
            raise RuntimeError("publish failed")
        denied = tool("file_write", {"path": "../escape.txt", "content": "denied"})
        if not denied.get("isError"):
            raise RuntimeError("path escape succeeded")
        return RuntimeResult(request.input, "test-session:" + request.invocation_id, {"synthetic": True})


class AgentApplicationTests(unittest.TestCase):
    def spec(self):
        return ApplicationSpec({"writer": {
            "runtime": {"model": "test/model"},
            "files": {"write": ["result.txt"]},
            "output": {"required": ["answer"], "declared": {"answer": {"type": "file"}}},
        }})

    def require_loopback(self):
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")

    def test_sdk_result_artifact_replay_and_reopen(self):
        if not FileTools._supported():
            self.skipTest("Linux openat2 required")
        self.require_loopback()
        adapter = ToolAdapter()
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=adapter) as app:
                first = app.writer("first value", request_id="stable-one")
                self.assertEqual(first.wait(15), "first value")
                self.assertEqual(first.artifacts, {"answer": "first value"})
                self.assertEqual(first.run.snapshot["state"], "succeeded")
                same = app.agent("writer")("first value", request_id="stable-one")
                self.assertEqual(first.invocation_id, same.invocation_id)
                with self.assertRaises(AgentConflictError):
                    app.writer("changed", request_id="stable-one")
                second = app.writer("second value", request_id="stable-two")
                self.assertEqual(second.wait(15), "second value")
                self.assertNotEqual(first.run.run_id, second.run.run_id)
                self.assertEqual(len(adapter.calls), 2)
                self.assertEqual(app.budget.inspect(first.run.run_id, "agents", "model_turns")["spent"], 1)
            with AgentApp(self.spec(), state_dir=directory, adapter=adapter) as app:
                same = app.writer("first value", request_id="stable-one")
                self.assertEqual(same.wait(5), "first value")
                self.assertEqual(len(adapter.calls), 2)
                self.assertEqual(same.artifacts, {"answer": "first value"})

    def test_exclusive_host_and_explicit_unsupported(self):
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(self.spec(), state_dir=directory, adapter=ToolAdapter()) as app:
                with self.assertRaisesRegex(RuntimeError, "another agent host"):
                    AgentApp(self.spec(), state_dir=directory, adapter=ToolAdapter())
                with self.assertRaises(ValueError):
                    app.writer("x", request_id="")
                service = ApplicationSpec({"service": {"lifetime": "service", "runtime": {"model": "test/model"}}})
                with tempfile.TemporaryDirectory() as other:
                    with AgentApp(service, state_dir=other, adapter=ToolAdapter()) as second:
                        with self.assertRaisesRegex(ValueError, "same-session runtime resume"):
                            second.service("x", session_key="a")

    def test_frozen_prompt_replay_survives_deleted_source(self):
        if not FileTools._supported():
            self.skipTest("Linux openat2 required")
        self.require_loopback()
        with tempfile.TemporaryDirectory() as directory:
            prompt = Path(directory) / "prompt.txt"
            prompt.write_text("Frozen task instructions", encoding="utf-8")
            spec = ApplicationSpec({"writer": {**self.spec().agent("writer").to_dict(), "prompt": str(prompt)}})
            adapter = ToolAdapter()
            with AgentApp(spec, state_dir=Path(directory) / "state", adapter=adapter) as app:
                first = app.writer("value", request_id="frozen")
                self.assertEqual(first.wait(15), "value")
                prompt.unlink()
                same = app.writer("value", request_id="frozen")
                self.assertEqual(same.invocation_id, first.invocation_id)
                self.assertEqual(same.wait(2), "value")
                self.assertEqual(len(adapter.calls), 1)
            with AgentApp(spec, state_dir=Path(directory) / "state", adapter=adapter) as app:
                same = app.writer("value", request_id="frozen")
                self.assertEqual(same.wait(2), "value")
                self.assertEqual(len(adapter.calls), 1)
                with self.assertRaises(FileNotFoundError):
                    app.writer("new input", request_id="new-frozen")

    def test_prompt_content_edit_creates_effective_configuration_version(self):
        self.require_loopback()
        class PromptAdapter:
            def execute(self, request, context):
                context.charge_turn()
                context.bind_session("prompt:" + request.invocation_id)
                return RuntimeResult(request.prompt, "prompt:" + request.invocation_id)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "prompt.txt"
            path.write_text("first instructions", encoding="utf-8")
            spec = ApplicationSpec({"writer": {"prompt": str(path), "runtime": {"model": "test/model"}}})
            with AgentApp(spec, state_dir=Path(directory) / "state", adapter=PromptAdapter()) as app:
                first = app.writer(request_id="first-prompt")
                self.assertEqual(first.wait(15), "first instructions")
                path.write_text("second instructions", encoding="utf-8")
                second = app.writer(request_id="second-prompt")
                self.assertEqual(second.wait(15), "second instructions")
                self.assertNotEqual(first.snapshot["config_version"], second.snapshot["config_version"])
                self.assertEqual(app.writer(request_id="first-prompt").wait(2), "first instructions")

    def test_definite_runtime_rejection_is_failure_not_unknown(self):
        self.require_loopback()
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
        with tempfile.TemporaryDirectory() as directory:
            spec = ApplicationSpec({"writer": {"runtime": {"model": "test/model"}}})
            with AgentApp(spec, state_dir=directory, adapter=OpenCodeAdapter(executable="missing-agent-binary")) as app:
                invocation = app.writer("not forwarded", request_id="rejected")
                with self.assertRaises(AgentExecutionError):
                    invocation.wait(15)
                self.assertEqual(invocation.state, "failed")
                failure = invocation.snapshot["result"]["value"]["failure"]
                self.assertEqual(failure["type"], "OpenCodeConfigurationError")
                diagnostic = next(item for item in invocation.snapshot['diagnostics']
                                  if item['phase'] == 'runtime')
                self.assertEqual(diagnostic['failure_locations'][0]['type'],
                                 'OpenCodeConfigurationError')
                self.assertTrue(diagnostic['failure_locations'][0]['frames'])
                self.assertEqual(app.budget.inspect(invocation.run.run_id, "agents", "model_turns")["spent"], 0)

    def test_two_producers_bind_once_and_run_waits_for_consumer(self):
        self.require_loopback()
        gate, slow_started = threading.Event(), threading.Event()
        calls = []
        received = []

        class GraphAdapter:
            def execute(self, request, context):
                context.charge_turn()
                context.bind_session("graph:" + request.invocation_id)
                calls.append(request.agent)
                if request.agent == "slow":
                    slow_started.set()
                    if not gate.wait(10):
                        raise TimeoutError("test gate")
                if request.agent == "consumer":
                    received.append(request.input)
                    return RuntimeResult(request.input, "graph:" + request.invocation_id)
                return RuntimeResult(request.agent + ":" + str(request.input), "graph:" + request.invocation_id)

        spec = ApplicationSpec({
            "seed": {"runtime": {"model": "test/model"}},
            "fast": {"runtime": {"model": "test/model"}, "inputs": {"seed": {"ref": "seed.output"}}},
            "slow": {"runtime": {"model": "test/model"}, "inputs": {"seed": {"ref": "seed.output"}}},
            "consumer": {"runtime": {"model": "test/model"}, "inputs": {
                "left": {"ref": "fast.output"}, "right": {"ref": "slow.output"}}},
        })
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=GraphAdapter()) as app:
                seed = app.seed("start", request_id="graph")
                self.assertEqual(seed.wait(15), "seed:start")
                self.assertTrue(slow_started.wait(10))
                self.assertNotIn("consumer", calls)
                with self.assertRaises(TimeoutError):
                    seed.run.wait(.05)
                gate.set()
                seed.run.wait(20)
                self.assertEqual(calls.count("consumer"), 1)
                self.assertEqual(set(calls), {"seed", "fast", "slow", "consumer"})
                self.assertEqual(received, [{"left": "fast:{'seed': 'seed:start'}", "right": "slow:{'seed': 'seed:start'}"}])
                rows = app.store.run_rows(seed.run.run_id)
                self.assertEqual(len(rows), 4)
                self.assertEqual(len({row["run_id"] for row in rows}), 1)
                consumer = next(row for row in rows if row["agent"] == "consumer")
                producers = {row["agent"]: row["invocation_id"] for row in rows}
                self.assertEqual({item["invocation_id"] for item in consumer["bindings"]}, {producers["fast"], producers["slow"]})
                self.assertEqual(app.budget.inspect(seed.run.run_id, "agents", "agent_calls")["spent"], 4)
                self.assertEqual(app.budget.inspect(seed.run.run_id, "agents", "model_turns")["spent"], 4)
                same = app.seed("start", request_id="graph")
                same.run.wait(2)
                self.assertEqual(same.invocation_id, seed.invocation_id)
                self.assertEqual(len(calls), 4)
            with AgentApp(spec, state_dir=directory, adapter=GraphAdapter()) as reopened:
                same = reopened.seed("start", request_id="graph")
                same.run.wait(2)
                self.assertEqual(len(calls), 4)

    def test_incomplete_graph_rejected_and_unsupported_budget_rejected(self):
        spec = ApplicationSpec({
            "one": {}, "other_entry": {},
            "consumer": {"dependencies": ["one", "other_entry"], "inputs": {"task": "consume"}},
        }, defaults={"runtime": {"model": "test/model"}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=ToolAdapter()) as app:
                with self.assertRaisesRegex(ValueError, "outside this root graph"):
                    app.one("start")
                self.assertEqual(app.store.pending(), [])
        for budget in ({"tokens": 1},):
            spec = ApplicationSpec({"one": {"budget": budget}}, defaults={"runtime": {"model": "test/model"}})
            with tempfile.TemporaryDirectory() as directory:
                with AgentApp(spec, state_dir=directory, adapter=ToolAdapter()) as app:
                    with self.assertRaisesRegex(ValueError, "token budgets require the SDK-owned OpenCode proxy"):
                        app.one("start")
                    self.assertEqual(app.store.pending(), [])

    def test_failed_input_node_never_dispatches_and_terminal_cancel_is_idempotent(self):
        self.require_loopback()
        calls = []
        class MissingOutputAdapter:
            def execute(self, request, context):
                calls.append(request.agent)
                context.charge_turn()
                context.bind_session("missing:" + request.invocation_id)
                return RuntimeResult("response without required output", "missing:" + request.invocation_id)
        spec = ApplicationSpec({
            "root": {"output": {"required": ["answer"], "declared": {"answer": "text"}}},
            "consumer": {"inputs": {"value": {"ref": "root.output"}}},
        }, defaults={"runtime": {"model": "test/model"}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=MissingOutputAdapter()) as app:
                root = app.root("task", request_id="failed-input")
                with self.assertRaises(AgentExecutionError):
                    root.run.wait(15)
                self.assertEqual(calls, ["root"])

                consumer = next(row for row in app.store.run_rows(root.run.run_id) if row["agent"] == "consumer")
                self.assertEqual(consumer["state"], "failed")
                self.assertIsNone(consumer["command"])
                self.assertEqual(consumer["result"]["value"]["failure"]["code"], "upstream_failure")
                # Recreate the exact finish/sidecar-close window. The SDK receipt
                # must close the plan on restart without recomputing its state.
                run_id = root.run.run_id
                with app.store.transaction() as db:
                    db.execute("UPDATE agent_plans SET closed=0 WHERE run_id=?", (run_id,))
                    db.execute("UPDATE agent_dependency_plan_modes SET ended=0 WHERE run_id=?", (run_id,))
                root.cancel()
                self.assertEqual(root.run.snapshot["state"], "failed")
                self.assertFalse(app.store.get(root.invocation_id)["cancel_requested"])
                self.assertTrue(app.store.plan(root.run.run_id)["closed"])
            with AgentApp(spec, state_dir=directory, adapter=MissingOutputAdapter()) as app:
                same = app.root("task", request_id="failed-input")
                with self.assertRaises(AgentExecutionError):
                    same.run.wait(2)
                self.assertEqual(calls, ["root"])

    def test_knowledge_admission_orders_host_cancel_and_preserves_racing_kernel_effect(self):
        self.require_loopback()
        for origin in ("host", "kernel"):
            with self.subTest(origin=origin), tempfile.TemporaryDirectory() as directory:
                admitted, release, cancel_started = threading.Event(), threading.Event(), threading.Event()
                finish_runtime = threading.Event()
                responses, cancellation_errors = [], []
                class WritingAdapter:
                    def execute(self, request, context):
                        context.charge_turn()
                        context.bind_session("write:" + request.invocation_id)
                        req = Request(context.tool_endpoint + "/call", data=json.dumps({"name": "knowledge_write", "arguments": {
                            "name": "facts", "value": "admitted", "expected_version": None}}).encode(),
                            headers={"Authorization": "Bearer " + context.tool_token, "Content-Type": "application/json"})
                        try:
                            with urlopen(req, timeout=10) as response:
                                responses.append(response.status)
                        except Exception as exc:
                            responses.append(type(exc).__name__)
                        if not finish_runtime.wait(10):
                            raise TimeoutError("test runtime settlement gate")
                        return RuntimeResult("settled", "write:" + request.invocation_id)
                spec = ApplicationSpec({"worker": {"knowledge": {"write": ["facts"]}}},
                                       defaults={"runtime": {"model": "test/model"}})
                with AgentApp(spec, state_dir=directory, adapter=WritingAdapter()) as app:
                    commit = app.knowledge_store._commit
                    def pause_after_guard(name, value, expected_version, guard):
                        if guard is None:
                            return commit(name, value, expected_version, None)
                        def checked():
                            guard()
                            admitted.set()
                            if not release.wait(10):
                                raise TimeoutError("test admission gate")
                        return commit(name, value, expected_version, checked)
                    app.knowledge_store._commit = pause_after_guard
                    invocation = app.worker("write", request_id="cancel-write")
                    self.assertTrue(admitted.wait(10))
                    row = app.store.get(invocation.invocation_id)
                    original_execution = app.runtime.kernel.get(row["command"]["execution_id"])
                    def cancel():
                        cancel_started.set()
                        try:
                            if origin == "host":
                                invocation.cancel()
                            else:
                                execution = app.runtime.kernel.get(row["command"]["execution_id"])
                                app.runtime.cancel(execution.execution_id, expected_revision=execution.revision,
                                                   reason="test external revocation", timeout_seconds=.5)
                        except Exception as exc:
                            cancellation_errors.append(type(exc).__name__)
                    canceller = threading.Thread(target=cancel)
                    canceller.start()
                    self.assertTrue(cancel_started.wait(2))
                    if origin == "host":
                        time.sleep(.03)
                        self.assertTrue(canceller.is_alive())
                        self.assertFalse(app.store.get(invocation.invocation_id)["cancel_requested"])
                    else:
                        canceller.join(2)
                        self.assertFalse(canceller.is_alive())
                    release.set()
                    canceller.join(10)
                    self.assertFalse(canceller.is_alive())
                    finish_runtime.set()
                    with self.assertRaises(AgentExecutionError):
                        invocation.wait(10)
                    snapshot = app.runtime.kernel.get(row["command"]["execution_id"])
                    effect_id = "runtime:" + invocation.invocation_id
                    effect = app.runtime.kernel.get_effect(effect_id)
                    self.assertEqual((effect.execution_id, effect.attempt, effect.fence, effect.lease_id),
                        (original_execution.execution_id, original_execution.attempt,
                         original_execution.fence, original_execution.lease.lease_id))
                    self.assertEqual((snapshot.execution_id, snapshot.attempt, snapshot.fence),
                        (original_execution.execution_id, original_execution.attempt, original_execution.fence))
                    self.assertEqual(effect.request, {"invocation_id": invocation.invocation_id})
                    if origin == "host" and invocation.state == "cancelled":
                        # Cooperative cancellation can let this exact local
                        # runtime settle before its original grace expires.
                        # Cancellation alone is never proof of settlement.
                        self.assertEqual(effect.state, "committed")
                        self.assertIsNotNone(effect.committed_at)
                        self.assertEqual(effect.response["outcome"], "succeeded")
                        self.assertEqual(effect.response["output"], "settled")
                        self.assertIn(snapshot.state, {"succeeded", "cancelled"})
                        self.assertIsNotNone(snapshot.result)
                    else:
                        self.assertEqual(invocation.state, "recovery_required")
                        self.assertEqual(effect.state, "indeterminate")
                        self.assertEqual(snapshot.state, "recovery_required")
                        self.assertEqual(snapshot.recovery_effect_id, effect_id)
                    self.assertEqual(cancellation_errors, [] if origin == "host" else ["EffectRecoveryRequiredError"])
                    self.assertNotEqual(invocation.run.snapshot["state"], "succeeded")
                    self.assertEqual(app.knowledge_store.read("facts"), {"name": "facts", "version": 1, "value": "admitted"})
                    # A suppressed/unknown response does not authorize replay:
                    # the original CAS version remains the durable evidence.
                    from dispatcher_sdk.agents import KnowledgeConflictError
                    with self.assertRaises(KnowledgeConflictError):
                        app.knowledge_store.commit("facts", "replay", None)
                    self.assertEqual(app.knowledge_store.read("facts")["version"], 1)
                    self.assertTrue(responses)

    def test_bound_knowledge_tools_and_frozen_configuration_update(self):
        self.require_loopback()
        first_started, release = threading.Event(), threading.Event()
        observed = []
        class KnowledgeAdapter:
            def execute(self, request, context):
                context.charge_turn()
                context.bind_session("knowledge:" + request.invocation_id)
                if request.input == "first":
                    first_started.set()
                    if not release.wait(10):
                        raise TimeoutError("test gate")
                def tool(name, arguments):
                    req = Request(context.tool_endpoint + "/call", data=json.dumps({"name": name, "arguments": arguments}).encode(),
                        headers={"Authorization": "Bearer " + context.tool_token, "Content-Type": "application/json"})
                    with urlopen(req, timeout=5) as response:
                        return json.load(response)
                denied = tool("knowledge_write", {"name": "ungranted", "value": "denied", "expected_version": None})
                self_test.assertTrue(denied["isError"])
                self_test.assertEqual(json.loads(denied["content"][0]["text"])["error"]["code"], "knowledge_permission_denied")
                read = tool("knowledge_read", {"name": "facts", "version": 1})
                self_test.assertEqual(json.loads(read["content"][0]["text"])["value"], "original")
                conflict = tool("knowledge_write", {"name": "facts", "value": "overwrite", "expected_version": None})
                self_test.assertTrue(conflict["isError"])
                self_test.assertEqual(json.loads(conflict["content"][0]["text"])["error"]["code"], "knowledge_version_conflict")
                observed.append((request.input, request.config["tags"]))
                return RuntimeResult(request.config["tags"], "knowledge:" + request.invocation_id)
        self_test = self
        old = ApplicationSpec({"worker": {"tags": ["old"], "knowledge": {"read": ["facts"], "write": ["facts"]}}},
                              defaults={"runtime": {"model": "test/model"}})
        new = ApplicationSpec({"worker": {"tags": ["new"], "knowledge": {"read": ["facts"], "write": ["facts"]}}},
                              defaults={"runtime": {"model": "test/model"}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(old, state_dir=directory, adapter=KnowledgeAdapter()) as app:
                app.knowledge_store.commit("facts", "original", None)
                first = app.worker("first", request_id="before-update")
                self.assertTrue(first_started.wait(10))
                before = first.snapshot["config_version"]
                after = app.update_config(new)
                second = app.worker("second", request_id="after-update")
                self.assertNotEqual(before, after)
                self.assertEqual(second.wait(15), ["new"])
                release.set()
                self.assertEqual(first.wait(15), ["old"])
                self.assertEqual(first.snapshot["config_version"], before)
                self.assertEqual(second.snapshot["config_version"], after)
                self.assertEqual(app.knowledge_store.read("facts"), {"name": "facts", "version": 1, "value": "original"})
                with self.assertRaises(KeyError):
                    app.knowledge_store.read("ungranted")
                self.assertEqual(set((value, tuple(tags)) for value, tags in observed), {("first", ("old",)), ("second", ("new",))})



if __name__ == "__main__":
    unittest.main()
