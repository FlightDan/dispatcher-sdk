"""Real AgentApp group tools exercised with explicitly synthetic models."""
import json
import os
import socket
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import AgentExecutionError


def call(context, tool_name, **arguments):
    request = Request(
        context.tool_endpoint + "/call",
        data=json.dumps({"name": tool_name, "arguments": arguments}).encode(),
        headers={
            "Authorization": "Bearer " + context.tool_token,
            "Content-Type": "application/json",
            "Connection": "close",
        },
    )
    with urlopen(request, timeout=90 if os.name == "nt" else 45) as response:
        return json.load(response)


def value(reply):
    if reply.get("isError"):
        raise AssertionError("tool failed: " + json.dumps(reply))
    return json.loads(reply["content"][0]["text"])


class GroupIntegrationTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")

    def test_group_fanout_replay_bindings_and_run_isolation(self):
        records, locks = {}, threading.Lock()
        class Adapter:
            def execute(self, request, context):
                context.bind_session("group:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "root":
                    marker = request.input
                    data = {"started": [threading.Event(), threading.Event()], "gate": threading.Event(), "replies": {}}
                    with locks:
                        previous = records.get("A")
                        records[marker] = data
                    if previous:
                        data["replies"]["foreign"] = call(context, "agent_group_wait", group_id=previous["group"])
                    group = value(call(context, "agent_group_open", request_id="open"))["group_id"]
                    data["group"] = group
                    data["replies"]["unclosed"] = call(context, "agent_group_wait", group_id=group)
                    try:
                        sends = []
                        for index in (0, 1):
                            data["stage"] = "send-" + str(index)
                            args = {"group_id": group, "agent": "coder", "input": {"marker": marker, "index": index, "group": group},
                                    "request_id": "member-" + str(index)}
                            result = value(call(context, "agent_group_send", **args))
                            sends.append(result)
                            if index == 0:
                                data["duplicate_send"] = value(call(context, "agent_group_send", **args))
                        data["stage"] = "wait-for-coder-entry"
                        if not all(event.wait(45 if os.name == "nt" else 20) for event in data["started"]):
                            raise TimeoutError("both coders did not enter concurrently")
                        data["sends"] = sends
                        data["stage"] = "close"
                        data["closed"] = value(call(context, "agent_group_close", group_id=group, request_id="close"))
                        data["duplicate_close"] = value(call(context, "agent_group_close", group_id=group, request_id="close"))
                        data["replies"]["after_close"] = call(context, "agent_group_send", group_id=group,
                            agent="coder", input="late", request_id="late")
                    except Exception as exc:
                        # Preserve the actual failing boundary without changing
                        # the concurrency or inherited deadline assertions.
                        data["failure"] = {"stage": data["stage"], "type": type(exc).__name__,
                            "message": str(exc), "coder_entered": [event.is_set() for event in data["started"]]}
                        raise
                    finally:
                        data["gate"].set()
                    data["wait"] = value(call(context, "agent_group_wait", group_id=group))
                    data["review"] = value(call(context, "agent_group_call", group_id=group, agent="reviewer",
                                                input="review", request_id="review"))
                    return RuntimeResult(marker, "group:" + request.invocation_id)
                if request.agent == "coder":
                    task = request.input
                    data = records[task["marker"]]
                    if task["index"] == 0:
                        data["replies"]["owner"] = call(context, "agent_group_wait", group_id=task["group"])
                    data["started"][task["index"]].set()
                    if not data["gate"].wait(60 if os.name == "nt" else 30):
                        raise TimeoutError("coder gate")
                    answer = task["marker"] + str(task["index"])
                    value(call(context, "artifact_publish", name="answer", value=answer))
                    return RuntimeResult(answer, "group:" + request.invocation_id)
                members = request.input["group"]["members"]
                combined = "|".join(item["artifacts"]["answer"] for item in members)
                value(call(context, "artifact_publish", name="answer", value=combined))
                return RuntimeResult(combined, "group:" + request.invocation_id)
        spec = ApplicationSpec({
            "root": {"trigger": {"mode": "call"}},
            "coder": {"trigger": {"mode": "call"}, "access": {"send": ["root"]},
                      "output": {"required": ["answer"], "declared": {"answer": "text"}}},
            "reviewer": {"trigger": {"mode": "call"}, "access": {"invoke": ["root"]},
                         "output": {"required": ["answer"], "declared": {"answer": "text"}}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 4},
                     "budget": {"seconds": 180 if os.name == "nt" else 120, "agent_calls": 12, "model_turns": 12}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                for marker in ("A", "B"):
                    root = app.root(marker, request_id="root-" + marker)
                    try:
                        outcome = root.run.wait(160 if os.name == "nt" else 100)
                    except AgentExecutionError as exc:
                        data = records.get(marker, {})
                        self.fail(f"group run failed: {exc}; boundary={data.get('failure')}; replies={data.get('replies')}; snapshot={root.snapshot}")
                    self.assertEqual(outcome, marker)
                    data = records[marker]
                    rows = app.store.run_rows(root.run.run_id)
                    self.assertEqual(len(rows), 4)
                    self.assertTrue(all(row["run_id"] == root.run.run_id and row["problem_id"] == root.snapshot["problem_id"]
                                        and row["round"] == root.snapshot["round"] and row["state"] == "succeeded" for row in rows))
                    self.assertEqual(data["duplicate_send"], data["sends"][0])
                    ids = [result["invocation_id"] for result in data["sends"]]
                    self.assertEqual(data["closed"], data["duplicate_close"])
                    self.assertEqual(data["closed"]["members"], ids)
                    self.assertTrue(data["replies"]["unclosed"].get("isError"))
                    self.assertIn("agent_group_not_closed", json.dumps(data["replies"]["unclosed"]))
                    self.assertTrue(data["replies"]["after_close"].get("isError"))
                    self.assertTrue(data["replies"]["owner"].get("isError"))
                    self.assertIn("agent_permission_denied", json.dumps(data["replies"]["owner"]))
                    if marker == "B":
                        self.assertTrue(data["replies"]["foreign"].get("isError"))
                        self.assertIn("agent_scope_denied", json.dumps(data["replies"]["foreign"]))
                    members = data["wait"]["members"]
                    self.assertEqual(data["wait"]["status"], "succeeded")
                    self.assertEqual([row["invocation_id"] for row in members], ids)
                    self.assertEqual([row["artifacts"]["answer"] for row in members], [marker + "0", marker + "1"])
                    self.assertTrue(all(row["artifact_versions"] == {"answer": 1} for row in members))
                    self.assertEqual(data["review"]["artifacts"], {"answer": marker + "0|" + marker + "1"})
                    reviewer = next(row for row in rows if row["agent"] == "reviewer")
                    self.assertEqual(reviewer["input"]["group"], data["wait"])
                    self.assertEqual(reviewer["input"]["input"], "review")
                    bindings = reviewer["bindings"]
                    for index, identity in enumerate(ids):
                        base = {"group_id": data["group"], "invocation_id": identity, "agent": "coder",
                                "run_id": root.run.run_id, "problem_id": reviewer["problem_id"], "round": reviewer["round"]}
                        self.assertIn({**base, "member": "output", "path": ["group", "members", index, "output"]}, bindings)
                        self.assertIn({**base, "member": "artifacts.answer", "version": 1,
                                       "path": ["group", "members", index, "artifacts", "answer"]}, bindings)
                    self.assertEqual(len(bindings), 4)

    def test_unclosed_group_fails_finite_run(self):
        class Adapter:
            def execute(self, request, context):
                context.bind_session("group:" + request.invocation_id)
                context.charge_turn()
                value(call(context, "agent_group_open", request_id="left-open"))
                return RuntimeResult("done", "group:" + request.invocation_id)
        spec = ApplicationSpec({"root": {"trigger": {"mode": "call"}},
                                "unused": {"trigger": {"mode": "call"}, "access": {"send": ["root"]}}},
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 90 if os.name == "nt" else 60}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                root = app.root("task")
                with self.assertRaises(AgentExecutionError):
                    root.run.wait(75 if os.name == "nt" else 45)
                controller = app.store.controller(root.run.run_id)
                snapshot = app.runtime.kernel.get(controller["command"]["execution_id"])
                self.assertEqual(snapshot.result.value["failure"]["code"], "agent_group_unclosed")
                self.assertEqual(root.run.snapshot["state"], "failed")


if __name__ == "__main__":
    unittest.main()
