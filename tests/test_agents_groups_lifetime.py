"""A sent child retains group authority after its root completes."""
import json
import os
import socket
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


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
    with urlopen(request, timeout=90 if os.name == "nt" else 25) as response:
        reply = json.load(response)
    if reply.get("isError"):
        raise AssertionError("tool failed: " + json.dumps(reply))
    return json.loads(reply["content"][0]["text"])


class GroupLifetimeTests(unittest.TestCase):
    def test_root_cancellation_blocks_sent_child_group_open(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        entered, release, attempted = threading.Event(), threading.Event(), threading.Event()
        outcomes = []

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                if request.agent == "root":
                    call(context, "agent_send", agent="child", input="work", request_id="send")
                else:
                    entered.set()
                    if not release.wait(60 if os.name == "nt" else 30):
                        raise TimeoutError("child gate")
                    try:
                        outcomes.append(call(context, "agent_group_open", request_id="late"))
                    except Exception as exc:
                        outcomes.append(type(exc).__name__)
                    finally:
                        attempted.set()
                return RuntimeResult(request.agent, "synthetic:" + request.invocation_id)

        config = ApplicationSpec({
            "root": {"trigger": {"mode": "call"}},
            "child": {"trigger": {"mode": "call"}, "access": {"send": ["root"]}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 2},
                     "budget": {"seconds": 150 if os.name == "nt" else 90, "agent_calls": 8, "model_turns": 8}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(config, state_dir=directory, adapter=Adapter()) as app:
                root = app.root("task")
                try:
                    self.assertTrue(entered.wait(60 if os.name == "nt" else 20))
                    self.assertEqual(root.wait(60 if os.name == "nt" else 20), "root")
                    root.cancel()
                finally:
                    release.set()
                self.assertTrue(attempted.wait(60 if os.name == "nt" else 20))
                self.assertEqual(len(outcomes), 1)
                self.assertIsInstance(outcomes[0], str, outcomes)
                self.assertEqual(app.store.groups_for_run(root.run.run_id), [])

    def test_sent_child_can_create_group_after_root_finishes(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        child_entered, continue_child = threading.Event(), threading.Event()
        observed = {}

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                if request.agent == "root":
                    observed["child"] = call(context, "agent_send", agent="child", input="work", request_id="send")
                elif request.agent == "child":
                    child_entered.set()
                    if not continue_child.wait(60 if os.name == "nt" else 30):
                        raise TimeoutError("child gate")
                    observed["phase"] = "open"
                    group = call(context, "agent_group_open", request_id="open")["group_id"]
                    observed["phase"] = "send"
                    member = call(context, "agent_group_send", group_id=group, agent="worker", input="member", request_id="member")
                    observed["phase"] = "close"
                    closed = call(context, "agent_group_close", group_id=group, request_id="close")
                    observed["phase"] = "wait"
                    result = call(context, "agent_group_wait", group_id=group)
                    observed.update(group=group, member=member, closed=closed, result=result)
                else:
                    call(context, "artifact_publish", name="answer", value="member-output")
                return RuntimeResult(request.agent, "synthetic:" + request.invocation_id)

        config = ApplicationSpec({
            "root": {"trigger": {"mode": "call"}},
            "child": {"trigger": {"mode": "call"}, "access": {"send": ["root"]}},
            "worker": {"trigger": {"mode": "call"}, "access": {"send": ["child"]},
                       "output": {"declared": {"answer": "text"}, "required": ["answer"]}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 2},
                     "budget": {"seconds": 150 if os.name == "nt" else 90, "agent_calls": 8, "model_turns": 8}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(config, state_dir=directory, adapter=Adapter()) as app:
                root = app.root("task")
                try:
                    self.assertTrue(child_entered.wait(60 if os.name == "nt" else 20), "sent child did not enter")
                    self.assertEqual(root.wait(60 if os.name == "nt" else 20), "root")
                    self.assertEqual(root.snapshot["state"], "succeeded")
                    self.assertNotEqual(root.run.snapshot["state"], "succeeded")
                finally:
                    continue_child.set()
                try:
                    result = root.run.wait(120 if os.name == "nt" else 50)
                except Exception as exc:
                    rows = app.store.run_rows(root.run.run_id)
                    self.fail(f"run failed at {observed}: {exc}; rows={[(r['agent'], r['state'], app.store.diagnostics(r['invocation_id'])) for r in rows]}")
                self.assertEqual(result, "root")
                rows = app.store.run_rows(root.run.run_id)
                self.assertEqual({item["agent"] for item in rows}, {"root", "child", "worker"})
                self.assertTrue(all(item["run_id"] == root.run.run_id and item["state"] == "succeeded" for item in rows))
                child = next(item for item in rows if item["agent"] == "child")
                worker = next(item for item in rows if item["agent"] == "worker")
                self.assertEqual(child["invocation_id"], observed["child"]["invocation_id"])
                self.assertEqual(worker["parent_invocation_id"], child["invocation_id"])
                self.assertEqual(observed["closed"]["members"], [worker["invocation_id"]])
                self.assertEqual(observed["result"]["members"][0]["artifacts"], {"answer": "member-output"})
                self.assertEqual(observed["result"]["members"][0]["artifact_versions"], {"answer": 1})
                group = app.store.group_get(observed["group"])
                self.assertEqual(group["owner_invocation_id"], child["invocation_id"])
                self.assertEqual(group["run_id"], root.run.run_id)
                self.assertEqual(app.coordination.admission(worker), "admitted")
                self.assertEqual(worker["round"], root.snapshot["round"])


if __name__ == "__main__":
    unittest.main()
