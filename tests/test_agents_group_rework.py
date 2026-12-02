"""Real SDK group rework with synthetic model adapters; not native acceptance."""
import http.client
import json
import os
import socket
import tempfile
import time
import unittest
from urllib.error import URLError
from urllib.request import ProxyHandler, Request, build_opener

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


def _is_transient_loopback_error(exc):
    transient = (ConnectionAbortedError, ConnectionResetError, http.client.RemoteDisconnected)
    if isinstance(exc, transient):
        return True
    if isinstance(exc, URLError) and isinstance(exc.reason, transient):
        return True
    return False


_LOOPBACK_OPENER = build_opener(ProxyHandler({}))


def call(context, tool_name, *, app=None, invocation_id=None, **arguments):
    attempts = 2 if os.name == "nt" else 1
    body = json.dumps({"name": tool_name, "arguments": arguments}).encode()
    headers = {
        "Authorization": "Bearer " + context.tool_token,
        "Content-Type": "application/json",
        "Connection": "close",
    }
    timeout = 90 if os.name == "nt" else 70
    for attempt in range(attempts):
        request = Request(context.tool_endpoint + "/call", data=body, headers=headers)
        try:
            with _LOOPBACK_OPENER.open(request, timeout=timeout) as response:
                raw = response.read()
            return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            if attempt + 1 >= attempts or not _is_transient_loopback_error(exc):
                raise
            if (
                tool_name == "artifact_publish"
                and app is not None
                and invocation_id is not None
                and arguments.get("name") in app.store.artifacts(invocation_id)
            ):
                time.sleep(0.1)
                return {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps({"name": arguments["name"], "committed": True}),
                        }
                    ]
                }
            time.sleep(0.05)


def value(reply):
    if reply.get("isError"):
        raise AssertionError("tool error: " + json.dumps(reply))
    return json.loads(reply["content"][0]["text"])


class GroupReworkTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")

    def test_explicit_rework_carries_exact_review_and_round_bindings(self):
        recorded = {"negatives": {}}
        app_ref = {"app": None}
        class Adapter:
            def execute(self, request, context):
                context.bind_session("rework:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "root":
                    own = value(call(context, "agent_context"))["invocation_id"]
                    group0 = value(call(context, "agent_group_open", request_id="open"))["group_id"]
                    recorded["group0"] = group0
                    recorded["negatives"]["not_closed"] = call(context, "agent_group_rework", group_id=group0,
                        review_invocation_id=own, request_id="preclosed")
                    for index in (0, 1):
                        value(call(context, "agent_group_send", group_id=group0, agent="coder", input=f"draft{index}", request_id=f"draft-{index}"))
                    value(call(context, "agent_group_close", group_id=group0, request_id="close0"))
                    recorded["negatives"]["wrong_review"] = call(context, "agent_group_rework", group_id=group0,
                        review_invocation_id=own, request_id="wrong-review")
                    review0 = value(call(context, "agent_group_call", group_id=group0, agent="reviewer", input="review0", request_id="review0"))
                    recorded["review0"] = review0
                    args = {"group_id": group0, "review_invocation_id": review0["invocation_id"], "request_id": "rework"}
                    group1 = value(call(context, "agent_group_rework", **args))["group_id"]
                    recorded["group1"] = group1
                    recorded["replay"] = value(call(context, "agent_group_rework", **args))
                    recorded["negatives"]["successor"] = call(context, "agent_group_rework", group_id=group0,
                        review_invocation_id=review0["invocation_id"], request_id="second-successor")
                    for index in (0, 1):
                        value(call(context, "agent_group_send", group_id=group1, agent="coder", input=f"fixed{index}", request_id=f"fix-{index}"))
                    value(call(context, "agent_group_close", group_id=group1, request_id="close1"))
                    recorded["negatives"]["reviewer"] = call(context, "agent_group_call", group_id=group1,
                        agent="other_reviewer", input="wrong", request_id="wrong-role")
                    recorded["review1"] = value(call(context, "agent_group_call", group_id=group1,
                        agent="reviewer", input="review1", request_id="review1"))
                    return RuntimeResult("done", "rework:" + request.invocation_id)
                if request.agent == "coder":
                    task = request.input if type(request.input) is str else request.input["input"]
                    value(call(context, "artifact_publish", app=app_ref["app"], invocation_id=request.invocation_id, name="answer", value=task))
                    return RuntimeResult(task, "rework:" + request.invocation_id)
                answers = [item["artifacts"]["answer"] for item in request.input["group"]["members"]]
                answer = "reject:" + "|".join(answers) if request.input["input"] == "review0" else "accept:" + "|".join(answers)
                value(call(context, "artifact_publish", app=app_ref["app"], invocation_id=request.invocation_id, name="feedback", value=answer))
                return RuntimeResult(answer, "rework:" + request.invocation_id)
        spec = ApplicationSpec({
            "root": {"trigger": {"mode": "call"}},
            "coder": {"trigger": {"mode": "call"}, "access": {"send": ["root"]},
                      "output": {"required": ["answer"], "declared": {"answer": "text"}}},
            "reviewer": {"trigger": {"mode": "call"}, "access": {"invoke": ["root"]},
                         "output": {"required": ["feedback"], "declared": {"feedback": "text"}}},
            "other_reviewer": {"trigger": {"mode": "call"}, "access": {"invoke": ["root"]}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 240 if os.name == "nt" else 180, "agent_calls": 12, "model_turns": 16}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                app_ref["app"] = app
                root = app.root("start", request_id="root")
                self.assertEqual(root.run.wait(220 if os.name == "nt" else 175), "done")
                rows = app.store.run_rows(root.run.run_id)
                self.assertEqual(len(rows), 7)
                self.assertEqual(root.run.usage["agent_calls"]["spent"], 7)
                self.assertTrue(all(row["run_id"] == root.run.run_id and row["problem_id"] == root.snapshot["problem_id"]
                                    and row["state"] == "succeeded" for row in rows))
                self.assertTrue(all(row["parent_invocation_id"] == root.invocation_id for row in rows if row["agent"] != "root"))
                reviews = sorted((row for row in rows if row["agent"] == "reviewer"), key=lambda row: row["round"])
                self.assertEqual([row["round"] for row in reviews], [0, 1])
                self.assertNotEqual(reviews[0]["invocation_id"], reviews[1]["invocation_id"])
                self.assertNotEqual(reviews[0]["session_id"], reviews[1]["session_id"])
                group0 = app.store.group_get(recorded["group0"])
                group1 = app.store.group_get(recorded["group1"])
                self.assertEqual((group0["round"], group1["round"]), (0, 1))
                self.assertEqual(group1["lineage"], {"source_group_id": group0["group_id"],
                    "review_invocation_id": reviews[0]["invocation_id"], "logical_reviewer_id": reviews[0]["invocation_id"]})
                self.assertEqual(recorded["replay"], {"group_id": group1["group_id"]})
                feedback = reviews[1]["input"]["review_feedback"]
                self.assertEqual(feedback["invocation_id"], reviews[0]["invocation_id"])
                self.assertEqual(feedback["output"], "reject:draft0|draft1")
                self.assertEqual(feedback["artifacts"], {"feedback": "reject:draft0|draft1"})
                self.assertEqual(feedback["artifact_versions"], {"feedback": 1})
                self.assertEqual(reviews[1]["input"]["logical_reviewer_id"], reviews[0]["invocation_id"])
                self.assertTrue(all(binding in reviews[1]["bindings"] for binding in feedback["bindings"]))
                for group, expected in ((group0, ["draft0", "draft1"]), (group1, ["fixed0", "fixed1"])):
                    members = [next(row for row in rows if row["invocation_id"] == identity) for identity in group["members"]]
                    self.assertEqual([row["round"] for row in members], [group["round"]] * 2)
                    self.assertEqual([app.store.artifact_history(row["invocation_id"], "answer") for row in members],
                        [[{"version": 1, "step": 0, "value": item}] for item in expected])
                    if group is group1:
                        for member in members:
                            self.assertEqual(member["input"]["review_feedback"], feedback)
                            self.assertEqual(member["input"]["logical_reviewer_id"], reviews[0]["invocation_id"])
                            self.assertEqual(member["bindings"], feedback["bindings"])
                self.assertEqual(recorded["review1"]["output"], "accept:fixed0|fixed1")
                self.assertEqual(app.store.artifact_history(reviews[0]["invocation_id"], "feedback"),
                                 [{"version": 1, "step": 0, "value": "reject:draft0|draft1"}])
                for label, code in (("not_closed", "agent_group_not_closed"), ("wrong_review", "agent_rework_review_invalid"),
                                    ("successor", "agent_rework_conflict"), ("reviewer", "agent_rework_reviewer_mismatch")):
                    self.assertTrue(recorded["negatives"][label].get("isError"))
                    self.assertIn(code, json.dumps(recorded["negatives"][label]))


if __name__ == "__main__":
    unittest.main()
