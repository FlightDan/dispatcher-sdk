import tempfile
import threading
import time
import unittest
import json
from pathlib import Path
from urllib.request import Request, urlopen

from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.agents.supervision import SupervisionLedger, artifact_versions, validate_policy


POLICY = {"enabled": True, "interval_seconds": 10, "metrics": ["artifact_versions"],
          "diagnostic_agent": "reviewer", "actions": ["diagnose"]}
IDENTITY = {"run_id": "run", "invocation_id": "author", "execution_id": "exec",
            "attempt": 1, "fence": 2}


class SupervisionTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.store = AgentStore(Path(self.directory.name) / "agent.sqlite")
        self.ledger = SupervisionLedger(self.store)

    def sample(self, now, versions=None, active=True, identity=IDENTITY, policy=POLICY):
        return self.ledger.observe(identity, policy, versions, authority_active=active, now=now)

    def test_retry_handoff_preserves_baseline_and_pending_until_retirement(self):
        from types import SimpleNamespace
        from dispatcher_sdk.agents.application import AgentApp
        self.assertIsNone(self.sample(0, {}))
        pending = self.sample(10, {})
        app = AgentApp.__new__(AgentApp)
        app.supervision = self.ledger
        row = {'run_id': IDENTITY['run_id'], 'invocation_id': IDENTITY['invocation_id'],
               'config': {'supervision': POLICY}}
        lease = SimpleNamespace(execution_id=IDENTITY['execution_id'],
                                attempt=IDENTITY['attempt'], fence=IDENTITY['fence'])
        context = SimpleNamespace(row=row, kernel_context=SimpleNamespace(lease=lease))
        stop, preserve = threading.Event(), threading.Event()
        stop.set()
        preserve.set()
        app._supervise(context, stop, preserve)
        self.assertEqual(self.ledger.pending(IDENTITY), pending)
        self.assertEqual(self.sample(11, {}), pending)
        app._retire_supervision(context)
        self.assertIsNone(self.ledger.pending(IDENTITY))
        self.assertIsNone(self.sample(12, {}))
        self.assertIsNone(self.sample(21, {}))
        self.assertIsNotNone(self.sample(22, {}))

    def test_pending_is_durable_and_only_one_per_unchanged_generation(self):
        self.assertIsNone(self.sample(0, {}))
        self.assertIsNone(self.sample(9, {}))
        intent = self.sample(10, {})
        self.assertEqual(intent["reason"], "no_new_artifacts")
        self.assertEqual(intent["identity"], IDENTITY)
        self.assertEqual(self.sample(100, {}), intent)
        reopened = SupervisionLedger(AgentStore(Path(self.directory.name) / "agent.sqlite"))
        self.assertEqual(reopened.pending(IDENTITY), intent)
        self.assertIsNone(self.sample(101, {"answer": 1}))
        self.assertIsNone(reopened.pending(IDENTITY))
        next_intent = self.sample(111, {"answer": 1})
        self.assertNotEqual(intent["incident_id"], next_intent["incident_id"])
        self.assertGreater(next_intent["generation"], intent["generation"])

    def test_dispatch_acknowledges_only_exact_pending_intent(self):
        self.sample(0, {})
        intent = self.sample(10, {})
        with self.assertRaises(ValueError):
            self.ledger.mark_dispatched({**intent, "generation": 999}, "child", {"effect_id": "effect"})
        self.assertEqual(self.ledger.pending(IDENTITY), intent)
        receipt = {"effect_id": "effect", "execution_id": "exec", "attempt": 1, "fence": 2}
        saved = self.ledger.mark_dispatched(intent, "child", receipt)
        self.assertEqual(saved["receipt_identity"], receipt)
        self.assertEqual(saved["target_invocation_id"], "child")
        self.assertIsNone(self.sample(11, {}))
        with self.assertRaises(ValueError):
            self.ledger.mark_dispatched(intent, "other", receipt)

    def test_unknown_revoked_and_changed_attempt_cannot_leave_live_intent(self):
        self.sample(0, {})
        self.assertIsNotNone(self.sample(10, {}))
        self.assertIsNone(self.sample(11, None))
        self.assertIsNone(self.ledger.pending(IDENTITY))
        self.assertIsNone(self.sample(100, {}))
        self.assertIsNotNone(self.sample(110, {}))
        self.assertIsNone(self.sample(111, {}, active=False))
        self.assertIsNone(self.ledger.pending(IDENTITY))
        self.sample(120, {})
        self.assertIsNotNone(self.sample(130, {}))
        successor = {**IDENTITY, "fence": 3, "attempt": 2}
        self.assertIsNone(self.sample(131, {}, identity=successor))
        self.assertIsNone(self.ledger.pending(IDENTITY))
        self.assertIsNone(self.sample(140, {}, identity=successor))
        self.assertEqual(self.sample(141, {}, identity=successor)["identity"], successor)

    def test_progress_regression_clock_and_policy_changes_reset_baseline(self):
        self.sample(100, {"a": 1})
        self.assertIsNone(self.sample(105, {"a": 2}))
        self.assertIsNone(self.sample(114, {"a": 2}))
        self.assertIsNotNone(self.sample(115, {"a": 2}))
        self.assertIsNone(self.sample(116, {"a": 1}))
        self.assertIsNone(self.ledger.pending(IDENTITY))
        self.assertIsNone(self.sample(110, {"a": 1}))
        changed = {**POLICY, "diagnostic_agent": "other"}
        self.assertIsNone(self.sample(120, {"a": 1}, policy=changed))
        self.assertEqual(self.sample(130, {"a": 1}, policy=changed)["diagnostic_agent"], "other")

    def test_unavailable_observation_is_unknown_and_policy_fails_closed(self):
        self.assertIsNone(artifact_versions(self.store, "missing"))
        validate_policy(POLICY, agent="author")
        for value in ({**POLICY, "metrics": ["heartbeat"]}, {**POLICY, "actions": ["cancel"]},
                      {**POLICY, "interval_seconds": None}, {**POLICY, "diagnostic_agent": "author"},
                      {**POLICY, "enabled": False}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_policy(value, agent="author")

    def test_observes_actual_committed_artifact_versions(self):
        config = {"budget": {"seconds": 60}, "completion": {"mode": "goal"}}
        row = self.store.accept("root", "author", "v", config, "task", "prompt")
        identity = {**IDENTITY, "run_id": row["run_id"], "invocation_id": row["invocation_id"]}
        self.store.stage(row["invocation_id"], {"execution_id": "exec"}, 0)
        self.assertEqual(artifact_versions(self.store, row["invocation_id"]), {})
        self.sample(0, {}, identity=identity)
        self.store.artifact(row["invocation_id"], "answer", "first", step=0)
        self.assertIsNone(self.sample(10, artifact_versions(self.store, row["invocation_id"]), identity=identity))
        self.assertEqual(self.sample(20, {"answer": 1}, identity=identity)["reason"], "no_new_artifacts")
        self.store.artifact(row["invocation_id"], "answer", "second", step=1)
        self.assertEqual(artifact_versions(self.store, row["invocation_id"]), {"answer": 2})
        self.assertIsNone(self.sample(21, {"answer": 2}, identity=identity))
        self.assertIsNone(self.ledger.pending(identity))


class SupervisionIntegrationTests(unittest.TestCase):
    def test_stop_after_observation_prevents_diagnostic_admission(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
        from dispatcher_sdk.agents.tools import ToolCallError
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest(str(exc))
        observed, proceed, finish = threading.Event(), threading.Event(), threading.Event()
        contexts, refusals, calls = [], [], []

        class Adapter:
            def execute(self, request, context):
                calls.append(request.agent)
                context.bind_session("synthetic:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "author":
                    contexts.append(context)
                    if not finish.wait(35):
                        raise RuntimeError("test release timed out")
                return RuntimeResult("done", "synthetic:" + request.invocation_id)

        spec = ApplicationSpec({
            "author": {"trigger": {"mode": "call"}, "supervision": {**POLICY, "interval_seconds": 1}},
            "reviewer": {"trigger": {"mode": "call"}, "access": {"send": ["author"]}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 3},
                     "budget": {"seconds": 60, "agent_calls": 5, "model_turns": 5}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
            original = app.coordination.diagnose
            def gated(caller, intent):
                observed.set()
                if not proceed.wait(20):
                    raise RuntimeError("test gate timed out")
                try:
                    return original(caller, intent)
                except ToolCallError as exc:
                    refusals.append(exc.code)
                    raise
            app.coordination.diagnose = gated
            invocation = app.author("work", request_id="stop-race")
            try:
                self.assertTrue(observed.wait(30))
                finish.set()
                self.assertTrue(contexts[0].supervision_stop.wait(10))
            finally:
                finish.set()
                proceed.set()
            self.assertEqual(invocation.run.wait(30), "done")
            self.assertEqual(refusals, ["agent_supervision_stopped"])
            self.assertEqual(calls, ["author"])
            self.assertEqual(len(app.store.run_rows(invocation.run.run_id)), 1)

    def test_artifact_commit_supersedes_incident_and_monitor_retries(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
        from dispatcher_sdk.agents.tools import ToolCallError
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest(str(exc))
        observed, published, proceed, release, diagnosed = (threading.Event() for _ in range(5))
        refusals, facts = [], []

        class Adapter:
            def execute(self, request, context):
                context.bind_session("synthetic:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "author":
                    if not observed.wait(30):
                        raise RuntimeError("observation missing")
                    payload = {"name": "artifact_publish", "arguments": {"name": "answer", "value": "committed"}}
                    http = Request(context.tool_endpoint + "/call", data=json.dumps(payload).encode(),
                        headers={"Authorization": "Bearer " + context.tool_token, "Content-Type": "application/json"})
                    with urlopen(http, timeout=5) as response:
                        body = json.load(response)
                    if body.get("isError"):
                        raise RuntimeError("artifact publication failed")
                    published.set()
                    if not release.wait(35):
                        raise RuntimeError("test release timed out")
                else:
                    facts.append(request.input["supervision_observation"])
                    diagnosed.set()
                return RuntimeResult("done", "synthetic:" + request.invocation_id)

        spec = ApplicationSpec({
            "author": {"trigger": {"mode": "call"}, "supervision": {**POLICY, "interval_seconds": 1},
                       "output": {"declared": {"answer": "text"}}},
            "reviewer": {"trigger": {"mode": "call"}, "access": {"send": ["author"]}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 3},
                     "budget": {"seconds": 60, "agent_calls": 5, "model_turns": 5}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
            original = app.coordination.diagnose
            def gated(caller, intent):
                if not observed.is_set():
                    observed.set()
                    if not proceed.wait(20):
                        raise RuntimeError("test gate timed out")
                try:
                    return original(caller, intent)
                except ToolCallError as exc:
                    refusals.append(exc.code)
                    raise
            app.coordination.diagnose = gated
            invocation = app.author("work", request_id="progress-race")
            try:
                self.assertTrue(published.wait(30))
                proceed.set()
                self.assertTrue(diagnosed.wait(30))
                self.assertIn("agent_supervision_stale", refusals)
                self.assertEqual(facts[0]["artifact_versions"], {"answer": 1})
                self.assertEqual(facts[0]["reason"], "no_new_artifacts")
            finally:
                proceed.set()
                release.set()
            self.assertEqual(invocation.run.wait(30), "done")
            self.assertEqual(len(app.store.run_rows(invocation.run.run_id)), 2)

    def test_live_diagnostic_uses_original_controller_and_budget(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(str(exc))
        ready, release, diagnosed = threading.Event(), threading.Event(), threading.Event()
        contexts, observations = [], []

        class Adapter:
            def execute(self, request, context):
                context.bind_session("synthetic:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "author":
                    contexts.append(context)
                    ready.set()
                    if not release.wait(35):
                        raise RuntimeError("test gate timed out")
                else:
                    observations.append(request.input["supervision_observation"])
                    diagnosed.set()
                return RuntimeResult("done", "synthetic:" + request.invocation_id)

        policy = {**POLICY, "interval_seconds": 1}
        spec = ApplicationSpec({
            "author": {"trigger": {"mode": "call"}, "supervision": policy},
            "reviewer": {"trigger": {"mode": "call"}, "access": {"send": ["author"]}},
        }, defaults={"runtime": {"model": "synthetic/model"},
            "concurrency": {"application": 3},
            "budget": {"seconds": 60, "agent_calls": 5, "model_turns": 5}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                invocation = app.author("work", request_id="root")
                try:
                    self.assertTrue(ready.wait(25), (invocation.snapshot, invocation.run.snapshot))
                    self.assertTrue(diagnosed.wait(20), app.store.get(invocation.invocation_id))
                    fact = observations[0]
                    self.assertEqual(fact["reason"], "no_new_artifacts")
                    self.assertEqual(fact["artifact_versions"], {})
                    self.assertNotIn("no_progress", str(fact))
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        saved = app.supervision.incident(fact["incident_id"])
                        if saved["state"] == "dispatched":
                            break
                        time.sleep(.05)
                    self.assertEqual(saved["state"], "dispatched")
                    replay = app.coordination.diagnose(contexts[0], {**fact, "state": "pending"})
                    self.assertEqual(replay["invocation_id"], saved["target_invocation_id"])
                    from dispatcher_sdk.agents.tools import ToolCallError
                    with self.assertRaises(ToolCallError):
                        app.coordination.diagnose(contexts[0], {**fact, "state": "pending", "reason": "no_progress"})
                    child = app.store.get(replay["invocation_id"])
                    self.assertEqual(child["run_id"], invocation.run.run_id)
                    self.assertEqual(child["parent_invocation_id"], invocation.invocation_id)
                    self.assertLessEqual(child["deadline"], invocation.snapshot["deadline"])
                    self.assertEqual(app.coordination.admission(child), "admitted")
                    self.assertEqual(child["content"]["origin"]["identity"], saved["receipt_identity"])
                finally:
                    release.set()
                self.assertEqual(invocation.run.wait(25), "done")
                self.assertEqual(len(app.store.run_rows(invocation.run.run_id)), 2)
                self.assertEqual(invocation.run.usage["agent_calls"]["spent"], 2)
                self.assertEqual(invocation.run.usage["model_turns"]["spent"], 2)


    def test_disabled_and_cancelled_roots_do_not_admit_diagnostics(self):
        from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
        import socket
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except PermissionError as exc:
            self.skipTest(str(exc))
        started = {name: threading.Event() for name in ("disabled", "watched")}
        release = threading.Event()
        calls = []

        class Adapter:
            def execute(self, request, context):
                calls.append(request.agent)
                context.bind_session("synthetic:" + request.invocation_id)
                context.charge_turn()
                if request.agent in started:
                    started[request.agent].set()
                    release.wait(35)
                return RuntimeResult("done", "synthetic:" + request.invocation_id)

        spec = ApplicationSpec({
            "disabled": {"trigger": {"mode": "call"}},
            "watched": {"trigger": {"mode": "call"}, "supervision": {**POLICY, "interval_seconds": 10}},
            "reviewer": {"trigger": {"mode": "call"}, "access": {"send": ["disabled", "watched"]}},
        }, defaults={"runtime": {"model": "synthetic/model"}, "concurrency": {"application": 4},
            "budget": {"seconds": 60, "agent_calls": 5, "model_turns": 5}})
        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=Adapter()) as app:
                disabled = app.disabled("work", request_id="off")
                watched = app.watched("work", request_id="cancel")
                try:
                    self.assertTrue(started["disabled"].wait(25), disabled.snapshot)
                    self.assertTrue(started["watched"].wait(25), watched.snapshot)
                    watched.cancel()
                    time.sleep(2)
                    self.assertNotIn("reviewer", calls)
                    self.assertEqual(len(app.store.run_rows(watched.run.run_id)), 1)
                    self.assertEqual(len(app.store.run_rows(disabled.run.run_id)), 1)
                finally:
                    release.set()


if __name__ == "__main__":
    unittest.main()
