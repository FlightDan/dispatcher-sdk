"""Actual SDK authority and loopback tools, explicitly synthetic models."""
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


def tool(context, tool_name, **arguments):
    request = Request(context.tool_endpoint + "/call",
        data=json.dumps({"name": tool_name, "arguments": arguments}).encode(),
        headers={
            "Authorization": "Bearer " + context.tool_token,
            "Content-Type": "application/json",
            "Connection": "close",
        })
    with urlopen(request, timeout=90 if os.name == "nt" else 30) as response:
        return json.load(response)


class CoordinationTests(unittest.TestCase):
    def require_loopback(self):
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(str(exc))

    def test_live_controller_call_send_replay_permission_and_shared_budget(self):
        self.require_loopback()
        calls, receipts, failures = [], [], []
        gate, started = threading.Event(), threading.Event()

        class Adapter:
            def execute(self, request, context):
                calls.append((request.agent, request.invocation_id))
                context.bind_session("synthetic:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "planner":
                    denied = tool(context, "agent_call", agent="closed", input="deny", request_id="denied")
                    failures.append(denied)
                    first = tool(context, "agent_call", agent="worker", input="ONE", request_id="one")
                    receipts.append(first)
                    again = tool(context, "agent_call", agent="worker", input="ONE", request_id="one")
                    receipts.append(again)
                    sent = tool(context, "agent_send", agent="worker", input="TWO", request_id="two")
                    receipts.append(sent)
                    if any(item.get("isError") for item in receipts):
                        raise RuntimeError("controlled tool failed")
                    output = "PLANNED"
                else:
                    if request.input == "TWO":
                        started.set()
                        if not gate.wait(30 if os.name == "nt" else 15):
                            raise RuntimeError("test gate timed out")
                    output = request.input
                    published = tool(context, "artifact_publish", name="answer", value=output)
                    if published.get("isError"):
                        raise RuntimeError("publish failed")
                return RuntimeResult(output, "synthetic:" + request.invocation_id)

        spec = ApplicationSpec({
            "planner": {"trigger": {"mode": "call"}},
            "worker": {"trigger": {"mode": "call"}, "access": {"invoke": ["planner"], "send": ["planner"]},
                       "output": {"required": ["answer"], "declared": {"answer": "text"}}},
            "closed": {"trigger": {"mode": "call"}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 1},
                     "budget": {"seconds": 120 if os.name == "nt" else 60, "agent_calls": 8, "model_turns": 8}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                invocation = app.planner("plan", request_id="root")
                try:
                    self.assertEqual(invocation.wait(60 if os.name == "nt" else 25), "PLANNED")
                    self.assertTrue(started.wait(30 if os.name == "nt" else 5))
                    self.assertNotEqual(invocation.run.snapshot["state"], "succeeded")
                    self.assertTrue(failures[0]["isError"])
                    self.assertIn("agent_permission_denied", json.dumps(failures[0]))
                    self.assertEqual(receipts[0], receipts[1])
                finally:
                    gate.set()
                self.assertEqual(invocation.run.wait(60 if os.name == "nt" else 20), "PLANNED")
                self.assertEqual(sorted(role for role, _ in calls), ["planner", "worker", "worker"])
                rows = app.store.run_rows(invocation.run.run_id)
                self.assertEqual(len(rows), 3)
                self.assertEqual(invocation.run.usage["agent_calls"]["spent"], 3)
                self.assertEqual(invocation.run.usage["model_turns"]["spent"], 3)
                controller = app.store.controller(invocation.run.run_id)
                control_snapshot = app.runtime.kernel.get(controller["command"]["execution_id"])
                self.assertEqual(control_snapshot.state, "succeeded")
                for row in rows:
                    limits = app.runtime.kernel.get_execution_limits(row["command"]["execution_id"])
                    self.assertIn(control_snapshot.execution_id, json.dumps(limits))
                    self.assertEqual(row["run_id"], invocation.run.run_id)
                    self.assertEqual(row["state"], "succeeded")
                    if row["parent_invocation_id"]:
                        self.assertEqual(app.coordination.admission(row), "admitted")
                        self.assertLessEqual(row["deadline"], invocation.snapshot["deadline"])
                self.assertEqual(app.planner("plan", request_id="root").wait(15 if os.name == "nt" else 2), "PLANNED")
                self.assertEqual(len(calls), 3)


if __name__ == "__main__":
    unittest.main()
