"""Real SDK service scheduling with an explicitly synthetic runtime."""
import json
import os
import socket
import tempfile
import threading
import time
import sys
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult, ServiceError
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.store import AgentConflictError
from dispatcher_sdk.agents.opencode import OpenCodeUnknownResultError


def spec(policy="queue", capacity=100):
    return ApplicationSpec({"worker": {"lifetime": "service", "trigger": {"mode": "message"},
        "mailbox": {"policy": policy, "capacity": capacity}}}, defaults={
        "runtime": {"model": "synthetic/model"}, "budget": {"seconds": 180 if os.name == "nt" else 120}})


class HistoryAdapter:
    def __init__(self):
        self.entered, self.release = threading.Event(), threading.Event()
        self.requests = []
        self.lock = threading.Lock()

    def capabilities(self):
        return {"resume": True}

    def execute(self, request, context):
        with self.lock:
            self.requests.append(request)
        session = request.session_id or "native:" + request.invocation_id
        context.bind_session(session)
        context.charge_turn()
        if request.input == "hold":
            self.entered.set()
            if not self.release.wait(90 if os.name == "nt" else 45):
                raise TimeoutError("fixture release missing")
        path = request.workspace / "synthetic-history.json"
        history = json.loads(path.read_text()) if path.exists() else []
        history.append(request.input)
        path.write_text(json.dumps(history))
        return RuntimeResult(history, session)


class ServiceIntegrationTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(f"loopback denied: {exc}")

    def test_fifo_independent_keys_runs_and_stable_replay(self):
        adapter = HistoryAdapter()
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec(), state_dir=directory, adapter=adapter) as app:
            first = app.worker("hold", request_id="first", session_key="A")
            try:
                self.assertTrue(adapter.entered.wait(60 if os.name == "nt" else 30))
                second = app.worker("second", request_id="second", session_key="A")
                other = app.worker("other", request_id="other", session_key="B")
                self.assertEqual(other.run.wait(60 if os.name == "nt" else 30), ["other"])
                self.assertEqual(second.snapshot["service"]["state"], "queued")
                self.assertNotIn(second.invocation_id, [r.invocation_id for r in adapter.requests])
                self.assertEqual(app.worker("second", request_id="second", session_key="A").invocation_id,
                                 second.invocation_id)
                with self.assertRaises(AgentConflictError):
                    app.worker("second", request_id="second", session_key="B")
                self.assertEqual(len({item.run.run_id for item in (first, second, other)}), 3)
                self.assertLess(first.snapshot["deadline"], second.snapshot["deadline"])
            finally:
                adapter.release.set()
            self.assertEqual(first.run.wait(60 if os.name == "nt" else 30), ["hold"])
            self.assertEqual(second.run.wait(60 if os.name == "nt" else 30), ["hold", "second"])
            requests = {r.invocation_id: r for r in adapter.requests}
            self.assertEqual(requests[first.invocation_id].workspace, requests[second.invocation_id].workspace)
            self.assertEqual(requests[first.invocation_id].state_dir, requests[second.invocation_id].state_dir)
            self.assertNotEqual(requests[first.invocation_id].workspace, requests[other.invocation_id].workspace)
            self.assertEqual(requests[second.invocation_id].session_id, first.snapshot["session_id"])
            for item in (first, second, other):
                self.assertEqual(item.run.usage["agent_calls"]["spent"], 1)
                self.assertEqual(item.run.usage["model_turns"]["spent"], 1)

    def test_cancel_replace_allows_exact_live_owner_to_return_before_fencing(self):
        self._assert_cooperative_cancel_replace(coordinated=False)

    def test_coordinated_cancel_replace_allows_exact_live_owner_to_settle(self):
        self._assert_cooperative_cancel_replace(coordinated=True)

    def test_zero_cancel_grace_keeps_uncertain_effect_quarantined(self):
        self._assert_cooperative_cancel_replace(coordinated=False, grace=0)

    def test_opencode_prelaunch_cancel_has_exact_receipt(self):
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
        from unittest.mock import patch
        adapter = OpenCodeAdapter(executable=sys.executable, provider_config={
            "synthetic": {"npm": "@ai-sdk/openai-compatible", "options": {
                "baseURL": "http://127.0.0.1:1", "apiKey": "unused-test-key"}}})
        entered, release = threading.Event(), threading.Event()
        original_select = adapter._select_model
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec(), state_dir=directory, adapter=adapter) as app:
            def gated_select(config):
                if app._local_resource_owners:
                    entered.set()
                    if not release.wait(30 if os.name == "nt" else 15):
                        raise TimeoutError("cancel gate was not released")
                return original_select(config)
            with patch.object(adapter, '_select_model', gated_select):
                item = app.worker("cancel before native", request_id="native-cancel", session_key="A")
                try:
                    self.assertTrue(entered.wait(60 if os.name == "nt" else 30))
                    deadline = item.snapshot["deadline"]
                    item.cancel()
                finally:
                    release.set()
                with self.assertRaises(AgentExecutionError):
                    item.run.wait(60 if os.name == "nt" else 20)
            self.assertEqual("cancelled", item.state)
            operations = app.native_ownership.for_invocation(item.invocation_id)
            self.assertEqual(1, len(operations))
            self.assertEqual("not_launched", operations[0]["state"])
            self.assertEqual("not_launched", operations[0]["receipt"]["launch"])
            self.assertEqual(deadline, operations[0]["receipt"]["deadline"])
            effect = app.runtime.kernel.get_effect("runtime:" + item.invocation_id)
            self.assertEqual("committed", effect.state)
            self.assertEqual("cancelled", effect.response["outcome"])
            self.assertNotIn(item.invocation_id, app._local_resource_owners)

    def test_custom_adapter_cannot_attest_sdk_prelaunch_cancellation(self):
        self._assert_cooperative_cancel_replace(coordinated=False, native_cancel="untrusted")

    def test_replaced_sdk_execute_cannot_attest_prelaunch_cancellation(self):
        self._assert_cooperative_cancel_replace(coordinated=False, native_cancel="overridden")

    def _assert_cooperative_cancel_replace(self, *, coordinated, grace=None, native_cancel=False):
        if grace is None:
            grace = 15 if os.name == "nt" else 2

        class CooperativeAdapter(HistoryAdapter):
            def execute(self, request, context):
                self.requests.append(request)
                context.bind_session(request.session_id or "native:" + request.invocation_id)
                context.charge_turn()
                if request.input == "hold":
                    self.entered.set()
                    if not self.release.wait(45 if os.name == "nt" else 15):
                        raise TimeoutError("replacement submission did not finish")
                    until = time.monotonic() + (45 if os.name == "nt" else 15)
                    while not context.cancelled():
                        if time.monotonic() >= until:
                            raise TimeoutError("cooperative cancellation not observed")
                        time.sleep(.01)
                    if native_cancel:
                        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
                        actual = OpenCodeAdapter(executable=sys.executable, provider_config={
                            "synthetic": {"npm": "@ai-sdk/openai-compatible", "options": {
                                "baseURL": "http://127.0.0.1:1", "apiKey": "unused-test-key"}}})
                        return actual.execute(request, context)
                    return RuntimeResult("original settled", request.session_id)
                previous = self.app.store.by_request("original")
                execution = self.app.runtime.kernel.get(previous["command"]["execution_id"])
                effect = self.app.runtime.kernel.get_effect("runtime:" + previous["invocation_id"])
                self.before_replacement = {
                    "agent_state": previous["state"], "kernel_state": execution.state,
                    "effect_state": effect.state,
                    "effect_output": effect.response.get("output"),
                    "kernel_result_present": execution.result is not None,
                    "resource_retained": previous["invocation_id"] in self.app._local_resource_owners}
                return RuntimeResult("replacement settled", request.session_id)

        adapter = CooperativeAdapter()
        configured = spec(policy="cancel_and_replace").to_dict()
        configured["agents"]["worker"]["recovery"]["cancel_grace_seconds"] = grace
        if coordinated:
            configured["agents"]["worker"]["access"]["send"] = ["worker"]
        runtime_adapter = adapter
        if native_cancel == "overridden":
            from dispatcher_sdk.agents.opencode import OpenCodeAdapter
            runtime_adapter = OpenCodeAdapter(executable=sys.executable)
            runtime_adapter.execute = adapter.execute
        with tempfile.TemporaryDirectory() as directory, AgentApp(
                ApplicationSpec.from_mapping(configured), state_dir=directory, adapter=runtime_adapter) as app:
            adapter.app = app
            original = app.worker("hold", request_id="original", session_key="A")
            self.assertTrue(adapter.entered.wait(60 if os.name == "nt" else 30))
            original_deadline = original.snapshot["deadline"]
            replacement = app.worker("replace", request_id="replacement", session_key="A")
            adapter.release.set()
            with self.assertRaises(AgentExecutionError):
                original.run.wait(60 if os.name == "nt" else 20)
            if grace == 0 or native_cancel in {"untrusted", "overridden"}:
                self.assertEqual("recovery_required", original.state)
                self.assertTrue(replacement.snapshot["service"]["quarantined"])
                self.assertNotIn(replacement.invocation_id, [request.invocation_id for request in adapter.requests])
                return
            self.assertEqual("cancelled", original.state)
            self.assertEqual("replacement settled", replacement.run.wait(60 if os.name == "nt" else 20))
            self.assertEqual(original_deadline, original.snapshot["deadline"])
            self.assertEqual([original.invocation_id, replacement.invocation_id],
                             [request.invocation_id for request in adapter.requests])
            self.assertIn(adapter.before_replacement.pop("kernel_state"), {"succeeded", "cancelled"})
            self.assertEqual({"agent_state": "cancelled", "effect_state": "committed",
                              "effect_output": None if native_cancel else "original settled", "kernel_result_present": True,
                              "resource_retained": False}, adapter.before_replacement)
            if native_cancel:
                operations = app.native_ownership.for_invocation(original.invocation_id)
                self.assertEqual(1, len(operations))
                self.assertEqual("not_launched", operations[0]["state"])
                self.assertEqual("not_launched", operations[0]["receipt"]["launch"])
                self.assertEqual(original_deadline, operations[0]["receipt"]["deadline"])

    def test_cooperative_cancel_grace_does_not_reset_or_accept_wrong_authority(self):
        from dataclasses import replace
        adapter = HistoryAdapter()
        configured = spec().to_dict()
        configured["agents"]["worker"]["recovery"]["cancel_grace_seconds"] = 7
        with tempfile.TemporaryDirectory() as directory, AgentApp(
                ApplicationSpec.from_mapping(configured), state_dir=directory, adapter=adapter) as app:
            item = app.worker("hold", request_id="grace", session_key="A")
            try:
                self.assertTrue(adapter.entered.wait(60 if os.name == "nt" else 30))
                with app._lock:
                    app.store.cancel(item.invocation_id)
                    row = app.store.get(item.invocation_id)
                    snapshot = app.runtime.kernel.get(row["command"]["execution_id"])
                    _, context = app._local_resource_owners[item.invocation_id]
                    self.assertTrue(app._cooperative_cancel_pending(row, snapshot))
                    deadline = context._cancel_grace_until
                    self.assertTrue(app._cooperative_cancel_pending(row, snapshot))
                    self.assertEqual(deadline, context._cancel_grace_until)
                    self.assertLessEqual(deadline - time.monotonic(), 7)
                    for changed in ({**row, "permissions_denied": 1},
                                    {**row, "deadline": time.time() - 1}):
                        self.assertFalse(app._cooperative_cancel_pending(changed, snapshot))
                    changed_lease = replace(snapshot.lease, fence=snapshot.fence + 1)
                    changed_snapshot = replace(snapshot, fence=snapshot.fence + 1, lease=changed_lease)
                    self.assertFalse(app._cooperative_cancel_pending(row, changed_snapshot))
                    context._cancel_grace_until = time.monotonic() - 1
                    self.assertFalse(app._cooperative_cancel_pending(row, snapshot))
                    self.assertLess(context._cancel_grace_until, time.monotonic())
            finally:
                adapter.release.set()
            with self.assertRaises(AgentExecutionError):
                item.run.wait(60 if os.name == "nt" else 20)

    def test_restart_idle_session_stop_and_configuration_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=HistoryAdapter()) as app:
                first = app.worker("one", request_id="one", session_key="A")
                self.assertEqual(first.run.wait(60 if os.name == "nt" else 30), ["one"])
                original = first.snapshot
                stopped = app.stop_service("worker")
                self.assertFalse(stopped["accepting"])
                service_id = stopped["service_id"]
            with AgentApp(spec(), state_dir=directory, adapter=HistoryAdapter()) as app:
                self.assertFalse(app.service_status("worker")["accepting"])
                with self.assertRaises(ServiceError):
                    app.worker("forbidden", request_id="forbidden", session_key="A")
                self.assertIsNone(app.store.by_request("forbidden"))
                app.resume_service("worker")
                second = app.worker("two", request_id="two", session_key="A")
                self.assertEqual(second.run.wait(60 if os.name == "nt" else 30), ["one", "two"])
                self.assertEqual(second.snapshot["session_id"], original["session_id"])
                self.assertEqual(second.snapshot["service"]["service_id"], service_id)
                changed = spec().to_dict()
                changed["agents"]["worker"]["tags"] = ["updated"]
                app.update_config(ApplicationSpec.from_mapping(changed))
                third = app.worker("three", request_id="three", session_key="A")
                self.assertEqual(third.run.wait(60 if os.name == "nt" else 30), ["three"])
                self.assertNotEqual(third.snapshot["session_id"], original["session_id"])
                self.assertNotEqual(third.snapshot["service"]["session_scope_id"], original["service"]["session_scope_id"])
                self.assertEqual(app.worker("one", request_id="one", session_key="A").invocation_id,
                                 original["invocation_id"])

    def test_pending_cancel_and_queue_capacity_leave_other_session_running(self):
        adapter = HistoryAdapter()
        configured = spec(capacity=1).to_dict()
        # Enable real controller integration even though the queued request is
        # cancelled before it can have a controller or native execution.
        configured["agents"]["worker"]["access"]["send"] = ["worker"]
        configured = ApplicationSpec.from_mapping(configured)
        with tempfile.TemporaryDirectory() as directory, AgentApp(configured, state_dir=directory, adapter=adapter) as app:
            first = app.worker("hold", request_id="first", session_key="A")
            try:
                self.assertTrue(adapter.entered.wait(60 if os.name == "nt" else 30))
                queued = app.worker("cancel-me", request_id="queued", session_key="A")
                with self.assertRaises(ServiceError):
                    app.worker("overflow", request_id="overflow", session_key="A")
                self.assertIsNone(app.store.by_request("overflow"))
                queued.cancel()
                with self.assertRaises(AgentExecutionError):
                    queued.run.wait(45 if os.name == "nt" else 15)
                self.assertEqual(queued.state, "cancelled")
                self.assertIsNone(app.store.controller(queued.run.run_id))
                self.assertTrue(app.store.plan(queued.run.run_id)["closed"])
                other = app.worker("unrelated", request_id="other", session_key="B")
                self.assertEqual(other.run.wait(60 if os.name == "nt" else 30), ["unrelated"])
                self.assertNotIn(queued.invocation_id, [r.invocation_id for r in adapter.requests])
            finally:
                adapter.release.set()
            self.assertEqual(first.run.wait(60 if os.name == "nt" else 30), ["hold"])

    def test_unknown_native_submission_without_charged_turn_quarantines_restart(self):
        class UnknownAdapter(HistoryAdapter):
            def execute(self, request, context):
                if request.input == "unknown":
                    context.bind_session("native-unknown")
                    # A native message can be accepted before any model POST
                    # reaches the metered provider. Zero spend is not rollback.
                    raise OpenCodeUnknownResultError("synthetic post-submit transport loss")
                return super().execute(request, context)

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec(), state_dir=directory, adapter=UnknownAdapter()) as app:
                first = app.worker("unknown", request_id="unknown", session_key="A")
                with self.assertRaises(AgentExecutionError):
                    first.run.wait(60 if os.name == "nt" else 30)
                self.assertEqual(first.state, "recovery_required")
                self.assertEqual(first.run.usage["model_turns"]["spent"], 0)
                second = app.worker("blocked", request_id="blocked", session_key="A")
                self.assertEqual(second.snapshot["service"]["state"], "queued")
                self.assertTrue(second.snapshot["service"]["quarantined"])
                identity = first.invocation_id
            adapter = HistoryAdapter()
            with AgentApp(spec(), state_dir=directory, adapter=adapter) as app:
                app.resume_service("worker")
                second = app.worker("blocked", request_id="blocked", session_key="A")
                self.assertEqual(second.snapshot["service"]["owner"], identity)
                self.assertTrue(second.snapshot["service"]["quarantined"])
                self.assertEqual(adapter.requests, [])
                other = app.worker("allowed", request_id="allowed", session_key="B")
                self.assertEqual(other.run.wait(60 if os.name == "nt" else 30), ["allowed"])
                self.assertEqual([r.invocation_id for r in adapter.requests], [other.invocation_id])
                second.cancel()
                with self.assertRaises(AgentExecutionError):
                    second.run.wait(45 if os.name == "nt" else 15)

    def test_reject_and_replace_pending_through_sdk_runs(self):
        for policy in ("reject", "replace_pending"):
            with self.subTest(policy=policy):
                adapter = HistoryAdapter()
                with tempfile.TemporaryDirectory() as directory, AgentApp(spec(policy=policy), state_dir=directory, adapter=adapter) as app:
                    first = app.worker("hold", request_id="first", session_key="A")
                    try:
                        self.assertTrue(adapter.entered.wait(60 if os.name == "nt" else 30))
                        if policy == "reject":
                            with self.assertRaises(ServiceError):
                                app.worker("rejected", request_id="rejected", session_key="A")
                            self.assertIsNone(app.store.by_request("rejected"))
                        else:
                            old = app.worker("old", request_id="old", session_key="A")
                            replacement = app.worker("fresh", request_id="fresh", session_key="A")
                            with self.assertRaises(AgentExecutionError):
                                old.run.wait(45 if os.name == "nt" else 15)
                            self.assertEqual(old.state, "cancelled")
                            self.assertEqual(old.run.usage["agent_calls"]["spent"], 0)
                            self.assertEqual(replacement.snapshot["service"]["state"], "queued")
                    finally:
                        adapter.release.set()
                    self.assertEqual(first.run.wait(60 if os.name == "nt" else 30), ["hold"])
                    if policy == "replace_pending":
                        self.assertEqual(replacement.run.wait(60 if os.name == "nt" else 30), ["hold", "fresh"])
                        self.assertNotIn(old.invocation_id, [r.invocation_id for r in adapter.requests])

    def test_cancel_and_replace_does_not_release_unknown_active_owner(self):
        adapter = HistoryAdapter()
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec(policy="cancel_and_replace"), state_dir=directory, adapter=adapter) as app:
            first = app.worker("hold", request_id="first", session_key="A")
            try:
                self.assertTrue(adapter.entered.wait(60 if os.name == "nt" else 30))
                replacement = app.worker("fresh", request_id="fresh", session_key="A")
                self.assertTrue(first.snapshot["cancel_requested"])
                with self.assertRaises(AgentExecutionError):
                    first.run.wait(45 if os.name == "nt" else 15)
                self.assertEqual(first.state, "recovery_required")
                self.assertEqual(replacement.snapshot["service"]["state"], "queued")
                self.assertTrue(replacement.snapshot["service"]["quarantined"])
            finally:
                adapter.release.set()
            app.resume_service("worker")
            self.assertNotIn(replacement.invocation_id, [r.invocation_id for r in adapter.requests])
            self.assertEqual(replacement.snapshot["service"]["owner"], first.invocation_id)
            replacement.cancel()
            with self.assertRaises(AgentExecutionError):
                replacement.run.wait(45 if os.name == "nt" else 15)


if __name__ == "__main__":
    unittest.main()
