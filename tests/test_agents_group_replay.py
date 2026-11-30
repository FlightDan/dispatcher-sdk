"""Group admission provenance through the real SDK tool and effect paths."""
import json
import socket
import tempfile
import unittest
from types import SimpleNamespace
from urllib.request import Request, urlopen
from unittest.mock import Mock

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.coordination import RunCoordination
from dispatcher_sdk.agents.tools import ToolCallError


def call(context, name, **arguments):
    request = Request(context.tool_endpoint + "/call",
        data=json.dumps({"name": name, "arguments": arguments}).encode(),
        headers={"Authorization": "Bearer " + context.tool_token, "Content-Type": "application/json"})
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def value(reply):
    if reply.get("isError"):
        raise AssertionError(reply)
    return json.loads(reply["content"][0]["text"])


class GroupReplayTests(unittest.TestCase):
    def test_service_target_is_rejected_before_admission(self):
        config = {"lifetime": "service", "access": {"invoke": ["root"], "send": ["root"]}}
        store = Mock()
        store.plan.return_value = {"document": {"roles": {"service": {"config": config}}}}
        app = SimpleNamespace(store=store)
        caller = SimpleNamespace(row={"run_id": "run", "agent": "root"})
        coordination = RunCoordination(app)
        for operation in ("agent_call", "agent_send", "agent_group_call", "agent_group_send"):
            with self.subTest(operation=operation), self.assertRaisesRegex(ToolCallError, "agent_service_session_required"):
                coordination.admit(caller, operation, {"agent": "service", "input": "x", "request_id": "id"})
        store.node.assert_not_called()

    def test_group_and_ordinary_calls_cannot_share_admission_identity(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(str(exc))
        observations = {}

        class Adapter:
            def execute(self, request, context):
                context.bind_session("replay:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "root":
                    group = value(call(context, "agent_group_open", request_id="open"))["group_id"]
                    member = value(call(context, "agent_group_send", group_id=group, agent="worker",
                                        input="member", request_id="member"))
                    value(call(context, "agent_group_close", group_id=group, request_id="close"))
                    results = value(call(context, "agent_group_wait", group_id=group))
                    ordinary = {"agent": "reviewer", "input": {"input": "review", "group": results},
                                "request_id": "shared"}
                    grouped = {"group_id": group, "agent": "reviewer", "input": "review", "request_id": "shared"}
                    if request.input == "ordinary-first":
                        first = call(context, "agent_call", **ordinary)
                        conflict = call(context, "agent_group_call", **grouped)
                        again = call(context, "agent_call", **ordinary)
                    else:
                        first = call(context, "agent_group_call", **grouped)
                        conflict = call(context, "agent_call", **ordinary)
                        again = call(context, "agent_group_call", **grouped)
                    changed = call(context, "agent_group_call", **{**grouped, "input": "changed"})
                    observations[request.input] = (group, member, first, conflict, again, changed)
                    return RuntimeResult("done", "replay:" + request.invocation_id)
                return RuntimeResult(request.input, "replay:" + request.invocation_id)

        spec = ApplicationSpec({
            "root": {"trigger": {"mode": "call"}},
            "worker": {"trigger": {"mode": "call"}, "access": {"send": ["root"]}},
            "reviewer": {"trigger": {"mode": "call"}, "access": {"invoke": ["root"]}},
        }, defaults={"runtime": {"model": "synthetic/model"},
                     "budget": {"seconds": 90, "agent_calls": 8, "model_turns": 8}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                for order in ("ordinary-first", "group-first"):
                    root = app.root(order, request_id=order)
                    self.assertEqual(root.run.wait(70), "done")
                    group, member, first, conflict, again, changed = observations[order]
                    self.assertEqual(value(first), value(again))
                    for reply in (conflict, changed):
                        self.assertTrue(reply.get("isError"), reply)
                        self.assertIn("agent_request_conflict", json.dumps(reply))
                    rows = app.store.run_rows(root.run.run_id)
                    reviewer = [row for row in rows if row["agent"] == "reviewer"]
                    self.assertEqual(len(reviewer), 1)
                    effect = app.runtime.kernel.get_effect("call-admit:" + root.invocation_id + ":shared")
                    self.assertEqual(effect.state, "committed")
                    self.assertEqual(effect.request, reviewer[0]["content"]["origin"]["request"])
                    if order == "group-first":
                        self.assertEqual(effect.request["operation"], "agent_group_call")
                        self.assertEqual(effect.request["group_id"], group)
                        self.assertEqual(effect.request["bindings"], reviewer[0]["bindings"])
                        self.assertEqual([binding["invocation_id"] for binding in reviewer[0]["bindings"]],
                                         [member["invocation_id"]])
                    else:
                        self.assertEqual(reviewer[0]["bindings"], [])
                        self.assertNotIn("operation", effect.request)


if __name__ == "__main__":
    unittest.main()
