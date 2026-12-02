"""AgentApp resource integration with synthetic adapters and real SDK tools."""
import json
import os
import socket
import tempfile
import threading
import time
import unittest
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


MIB = 1024 * 1024


def tool(context, name, arguments):
    request = Request(
        context.tool_endpoint + "/call",
        data=json.dumps({"name": name, "arguments": arguments}).encode(),
        headers={
            "Authorization": "Bearer " + context.tool_token,
            "Content-Type": "application/json",
            "Connection": "close",
        },
    )
    with urlopen(request, timeout=60 if os.name == "nt" else 15) as response:
        return json.load(response)


def wait_until(predicate, timeout=None):
    if timeout is None:
        timeout = 45 if os.name == "nt" else 15
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(.02)
    raise TimeoutError("expected SDK state not reached")


class ResourceAdmissionTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")

    def memory_case(self, enabled):
        gate, parent_sent, child_started = threading.Event(), threading.Event(), threading.Event()
        errors = []
        class Adapter:
            def execute(self, request, context):
                context.bind_session("memory:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "parent":
                    result = tool(context, "agent_send", {"agent": "child", "input": "work", "request_id": "child-one"})
                    if result.get("isError"):
                        errors.append(result)
                        raise RuntimeError("send failed")
                    parent_sent.set()
                    if not gate.wait(60 if os.name == "nt" else 30):
                        raise TimeoutError("parent gate")
                else:
                    child_started.set()
                return RuntimeResult(request.agent, "memory:" + request.invocation_id)
        defaults = {"runtime": {"model": "synthetic/model"},
                    "budget": {"seconds": 150 if os.name == "nt" else 90, "agent_calls": 8, "model_turns": 8}}
        if enabled:
            defaults["resources"] = {"memory": {"capacity_bytes": 128 * MIB, "reservation_bytes": 64 * MIB}}
        spec = ApplicationSpec({
            "parent": {"trigger": {"mode": "call"}, "resources": {"memory": {"reservation_bytes": 96 * MIB}}},
            "child": {"trigger": {"mode": "call"}, "access": {"send": ["parent"]},
                      "resources": {"memory": {"reservation_bytes": 64 * MIB}}},
        }, defaults=defaults)
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                parent = app.parent("start", request_id="root")
                try:
                    self.assertTrue(parent_sent.wait(45 if os.name == "nt" else 20), "parent did not send child")
                    def submitted_child():
                        rows = app.store.run_rows(parent.run.run_id)
                        return next((row for row in rows if row["agent"] == "child" and row["command"] is not None), None)
                    child = wait_until(submitted_child)
                    def kernel_execution():
                        try:
                            return app.runtime.kernel.get(child["command"]["execution_id"])
                        except KeyError:
                            return None
                    execution = wait_until(kernel_execution)
                    self.assertEqual(execution.execution_id, child["command"]["execution_id"])
                    self.assertEqual(child["run_id"], parent.run.run_id)
                    self.assertEqual(child["parent_invocation_id"], parent.invocation_id)
                    if enabled:
                        self.assertFalse(child_started.wait(.5), "child entered before parent released memory")
                    else:
                        self.assertTrue(child_started.wait(45 if os.name == "nt" else 15), "disabled admission should permit both")
                finally:
                    gate.set()
                self.assertEqual(parent.run.wait(60 if os.name == "nt" else 30), "parent")
                self.assertTrue(child_started.wait(20 if os.name == "nt" else 5))
                rows = app.store.run_rows(parent.run.run_id)
                self.assertEqual({row["agent"] for row in rows}, {"parent", "child"})
                self.assertTrue(all(row["state"] == "succeeded" for row in rows))
                self.assertFalse(errors)

    def test_memory_reservation_waits_for_parent_cleanup(self):
        self.memory_case(True)

    def test_default_disabled_memory_allows_overlap(self):
        self.memory_case(False)

    def test_role_limit_blocks_second_independent_invocation(self):
        gate, first_entered, second_entered = threading.Event(), threading.Event(), threading.Event()
        class Adapter:
            def execute(self, request, context):
                context.bind_session("role:" + request.invocation_id)
                context.charge_turn()
                if request.input == "first":
                    first_entered.set()
                    if not gate.wait(60 if os.name == "nt" else 30):
                        raise TimeoutError("first gate")
                else:
                    second_entered.set()
                return RuntimeResult(request.input, "role:" + request.invocation_id)
        spec = ApplicationSpec({"worker": {"concurrency": {"agent": 1}}},
                               defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 150 if os.name == "nt" else 90}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                first = app.worker("first", request_id="first")
                try:
                    self.assertTrue(first_entered.wait(45 if os.name == "nt" else 20))
                    second = app.worker("second", request_id="second")
                    wait_until(lambda: app.store.get(second.invocation_id)["command"])
                    self.assertFalse(second_entered.wait(.5))
                finally:
                    gate.set()
                self.assertEqual(first.wait(60 if os.name == "nt" else 30), "first")
                self.assertEqual(second.wait(60 if os.name == "nt" else 30), "second")
                self.assertTrue(second_entered.is_set())
                self.assertNotEqual(first.run.run_id, second.run.run_id)

    def test_reconfiguration_rejects_shrinking_host_capacity_or_role_limit(self):
        def spec(capacity, limit):
            return ApplicationSpec({"worker": {"concurrency": {"agent": limit}}}, defaults={
                "runtime": {"model": "synthetic/model"},
                "resources": {"memory": {"capacity_bytes": capacity, "reservation_bytes": 1}}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(256, 2), state_dir=directory) as app:
                for shrunk in (spec(128, 2), spec(256, 1)):
                    with self.assertRaisesRegex(ValueError, "shrinking host"):
                        app.update_config(shrunk)
                self.assertEqual(app.spec.to_dict()["defaults"]["resources"]["memory"]["capacity_bytes"], 256)
                self.assertEqual(app.spec.to_dict()["agents"]["worker"]["concurrency"]["agent"], 2)
                app.update_config(spec(512, 4))
                self.assertEqual(app.spec.to_dict()["defaults"]["resources"]["memory"]["capacity_bytes"], 512)
                self.assertEqual(app.spec.to_dict()["agents"]["worker"]["concurrency"]["agent"], 4)


if __name__ == "__main__":
    unittest.main()
