"""Resource regressions using the actual SDK and synthetic model adapter."""
import json
import subprocess
import sys
import time
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


def spec(capacity=10, role_limit=2, app_limit=2):
    return ApplicationSpec({
        "parent": {"trigger": {"mode": "call"}, "concurrency": {"agent": role_limit}},
        "child": {"trigger": {"mode": "call"}, "access": {"invoke": ["parent"]}},
    }, defaults={"runtime": {"model": "synthetic/model"},
                 "concurrency": {"application": app_limit},
                 "resources": {"memory": {"capacity_bytes": capacity, "reservation_bytes": 6}},
                 "budget": {"seconds": 60, "agent_calls": 8, "model_turns": 8}})


class ResourceRecoveryTests(unittest.TestCase):
    def test_success_waits_for_registered_worker_tail(self):
        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                worker = threading.Thread(target=lambda: threading.Event().wait(.1))
                context.register_worker(worker)
                worker.start()
                return RuntimeResult("complete", "synthetic:" + request.invocation_id)

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=Adapter()) as app:
                invocation = app.parent("work", request_id="worker-tail")
                self.assertEqual(invocation.run.wait(30), "complete")
                self.assertEqual(invocation.state, "succeeded")

    def test_unfinished_frozen_plan_rejects_incompatible_reopen(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                return RuntimeResult("complete", "synthetic:" + request.invocation_id)

        with tempfile.TemporaryDirectory() as directory:
            app = AgentApp(spec(), state_dir=directory, adapter=Adapter())
            try:
                # Accept through the public API without starting host workers.
                with patch.object(app, "start", return_value=app):
                    invocation = app.parent("work", request_id="stable")
                identity = invocation.invocation_id
                original_deadline = invocation.snapshot["deadline"]
                self.assertIsNotNone(app.store.plan(invocation.run.run_id))
                self.assertFalse(app.store.plan(invocation.run.run_id)["closed"])
            finally:
                app.close()
            for updated in (spec(role_limit=1), spec(capacity=6), spec(app_limit=1)):
                with self.subTest(updated=updated.to_dict()):
                    with self.assertRaisesRegex(ValueError, "original host admission limits"):
                        AgentApp(updated, state_dir=directory)
            # Widening limits on an unfinished plan is permitted additively.
            with AgentApp(spec(capacity=None, role_limit=None), state_dir=directory, adapter=Adapter()) as widened:
                pass
            # Reopen the original queued request under the identical contract.
            # It must continue in the same Run with its original deadline and budget.
            with AgentApp(spec(), state_dir=directory, adapter=Adapter()) as reopened:
                replay = reopened.parent("work", request_id="stable")
                self.assertEqual(replay.invocation_id, identity)
                self.assertEqual(replay.run.run_id, invocation.run.run_id)
                self.assertEqual(replay.snapshot["deadline"], original_deadline)
                try:
                    result = replay.run.wait(30)
                except Exception as exc:
                    self.fail(f"reopened run failed: {getattr(exc, 'snapshot', None)!r}; row={replay.snapshot!r}")
                self.assertEqual(result, "complete")
                self.assertEqual(replay.run.usage["agent_calls"]["spent"], 1)

    def test_completed_constrained_plan_can_reopen(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                return RuntimeResult("complete", "synthetic:" + request.invocation_id)

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=Adapter()) as app:
                invocation = app.parent("work", request_id="completed")
                run_id, identity = invocation.run.run_id, invocation.invocation_id
                self.assertEqual(invocation.run.wait(30), "complete")
                self.assertTrue(app.store.plan(run_id)["closed"])
            with AgentApp(spec(), state_dir=directory, adapter=Adapter()) as reopened:
                self.assertEqual(reopened.store.by_request("completed")["invocation_id"], identity)
                self.assertTrue(reopened.store.plan(run_id)["closed"])

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux native guard required")
    def test_exception_after_guard_and_tool_cleanup_frees_unrelated_capacity(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        from dispatcher_sdk.agents.native_guard import _read_message, _send
        cleaned = threading.Event()
        entered = threading.Event()

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                if request.input != "fault":
                    entered.set()
                    return RuntimeResult("other", "synthetic:" + request.invocation_id)
                operation = context.prepare_native()
                host, child = socket.socketpair()
                guard = subprocess.Popen([sys.executable, "-m", "dispatcher_sdk.agents.native_guard",
                    str(child.fileno()), sys.executable, "-c", "import time; time.sleep(60)"],
                    pass_fds=(child.fileno(),), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                child.close()
                try:
                    host.settimeout(5)
                    _send(host, operation)
                    if _read_message(host) != {"ready": True}:
                        raise RuntimeError("guard failed to become ready")
                    context.authorize_native(operation["operation_id"])
                    _send(host, {"start": True})
                finally:
                    host.close()
                    guard.wait(timeout=10)
                context.complete_native(operation["operation_id"])
                cleaned.set()
                raise RuntimeError("synthetic adapter failure after native cleanup")

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=Adapter()) as app:
                first = app.parent("fault", request_id="fault")
                self.assertTrue(cleaned.wait(25), first.snapshot)
                other = app.parent("other", request_id="other")
                self.assertTrue(entered.wait(30), (first.snapshot, other.snapshot))
                self.assertEqual(other.run.wait(20), "other")
                # The failed/unknown original result is never promoted to success.
                self.assertNotEqual(first.snapshot["state"], "succeeded")
                self.assertNotEqual(first.run.run_id, other.run.run_id)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux native guard required")
    def test_late_worker_cleanup_unblocks_retained_reservation(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        from dispatcher_sdk.agents.native_guard import _read_message, _send
        gate, worker_entered, cleaned, other_entered = (threading.Event() for _ in range(4))
        contexts, workers = [], []

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                if request.input != "fault":
                    other_entered.set()
                    return RuntimeResult("other", "synthetic:" + request.invocation_id)
                contexts.append(context)
                def helper():
                    worker_entered.set()
                    gate.wait(50)
                worker = threading.Thread(target=helper, daemon=True)
                context.register_worker(worker)
                workers.append(worker)
                worker.start()
                if not worker_entered.wait(5):
                    raise RuntimeError("helper failed to start")
                operation = context.prepare_native()
                host, child = socket.socketpair()
                guard = subprocess.Popen([sys.executable, "-m", "dispatcher_sdk.agents.native_guard",
                    str(child.fileno()), sys.executable, "-c", "import time; time.sleep(60)"],
                    pass_fds=(child.fileno(),), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                child.close()
                try:
                    host.settimeout(5)
                    _send(host, operation)
                    if _read_message(host) != {"ready": True}:
                        raise RuntimeError("guard failed to become ready")
                    context.authorize_native(operation["operation_id"])
                    _send(host, {"start": True})
                finally:
                    host.close()
                    guard.wait(timeout=10)
                context.complete_native(operation["operation_id"])
                cleaned.set()
                raise RuntimeError("adapter failed while registered helper remains alive")

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=Adapter()) as app:
                try:
                    first = app.parent("fault", request_id="fault")
                    self.assertTrue(cleaned.wait(25), first.snapshot)
                    end = time.monotonic() + 15
                    while not contexts[0]._runtime_unwound and time.monotonic() < end:
                        time.sleep(.02)
                    self.assertTrue(contexts[0]._runtime_unwound)
                    self.assertTrue(workers[0].is_alive())
                    self.assertFalse(contexts[0].cleanup_complete())
                    operations = app.native_ownership.for_invocation(first.invocation_id)
                    self.assertEqual(len(operations), 1)
                    self.assertEqual(operations[0]["state"], "cleaned")
                    lease = contexts[0].kernel_context.lease
                    self.assertEqual((operations[0]["execution_id"], operations[0]["attempt"], operations[0]["fence"]),
                                     (lease.execution_id, lease.attempt, lease.fence))
                    self.assertEqual(operations[0]["receipt"]["tree_cleanup"], "confirmed")
                    other = app.parent("other", request_id="other")
                    deadline = other.snapshot["deadline"]
                    self.assertFalse(other_entered.wait(2), "admitted while original helper was alive")
                    self.assertNotEqual(first.snapshot["state"], "succeeded")
                    gate.set()
                    workers[0].join(5)
                    self.assertFalse(workers[0].is_alive())
                    self.assertTrue(other_entered.wait(25), (first.snapshot, other.snapshot))
                    self.assertEqual(other.snapshot["deadline"], deadline)
                    self.assertEqual(other.run.wait(20), "other")
                    self.assertEqual(other.run.usage["agent_calls"]["spent"], 1)
                    self.assertNotEqual(first.snapshot["state"], "succeeded")
                finally:
                    gate.set()
                    for worker in workers:
                        worker.join(5)

    def test_retained_parent_memory_breaks_wait_then_child_runs_after_cleanup(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")
        parent_release = threading.Event()
        deadlock_seen = threading.Event()
        child_entered = threading.Event()
        replies = []

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                if request.agent == "parent":
                    payload = {"name": "agent_call", "arguments": {
                        "agent": "child", "input": "work", "request_id": "child"}}
                    http = Request(context.tool_endpoint + "/call", data=json.dumps(payload).encode(),
                        headers={"Authorization": "Bearer " + context.tool_token,
                                 "Content-Type": "application/json"})
                    with urlopen(http, timeout=20) as response:
                        replies.append(json.load(response))
                    deadlock_seen.set()
                    if not parent_release.wait(25):
                        raise TimeoutError("parent cleanup gate")
                else:
                    child_entered.set()
                return RuntimeResult(request.agent, "synthetic:" + request.invocation_id)

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=Adapter()) as app:
                parent = app.parent("work", request_id="root")
                try:
                    self.assertTrue(deadlock_seen.wait(20), "resource deadlock was not reported")
                    self.assertTrue(replies[0].get("isError"), replies)
                    self.assertIn("agent_memory_deadlock", json.dumps(replies[0]))
                    self.assertFalse(child_entered.wait(.5), "child entered while parent retained memory")
                    rows = app.store.run_rows(parent.run.run_id)
                    child = next(row for row in rows if row["agent"] == "child")
                    self.assertEqual(child["parent_invocation_id"], parent.invocation_id)
                    self.assertNotIn(child["state"], {"failed", "cancelled", "recovery_required"})
                finally:
                    parent_release.set()
                self.assertEqual(parent.run.wait(30), "parent")
                self.assertTrue(child_entered.is_set())
                self.assertEqual(app.store.get(child["invocation_id"])["state"], "succeeded")


if __name__ == "__main__":
    unittest.main()
