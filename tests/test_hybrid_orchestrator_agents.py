from __future__ import annotations

import os
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest

from dispatcher_sdk import Dispatcher, ObservationOptions
from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.supervision import SUPPORTED_ACTIONS, SUPPORTED_METRICS
from dispatcher_sdk.execution_kernel._registry import sdk_handler
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.orchestrator.host import OrchestratorHost


@sdk_handler(isolation="process", revision="test-compile-1")
def compile_artifact(payload, context):
    return {"compiled": payload["target"], "pid": os.getpid()}


class HybridOrchestratorAgentsTests(unittest.TestCase):
    def setUp(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest(str(exc))

    def test_dispatcher_hybrid_dag_runs_process_and_mounted_agent_single_engine(self):
        events_recorded = []
        observed_pids = []

        class HybridAdapter:
            def capabilities(self):
                return {"resume": True}

            def execute(self, request, context):
                observed_pids.append(os.getpid())
                context.charge_turn()
                context.bind_session("hybrid:" + request.invocation_id)
                if context.native_activity is not None:
                    context.native_activity.source("session", "observed")
                    context.native_activity.phase("session", "tool_phase", tool="file_read")
                kc = getattr(context, "kernel_context", None)
                if kc is not None and kc.activity is not None:
                    kc.activity.model("stream")
                    kc.activity.tool("call")
                    kc.activity.progress("native_work", details={"count": 1})
                context.report_progress(1, label="hybrid_step")
                events_recorded.append(request.input)
                return RuntimeResult({"agent_done": request.input}, "hybrid:" + request.invocation_id)

        spec = ApplicationSpec(
            {
                "coder": {
                    "trigger": {"mode": "call"},
                    "supervision": {
                        "enabled": True,
                        "interval_seconds": 1,
                        "metrics": ["native_activity", "custom_progress"],
                        "diagnostic_agent": None,
                        "actions": ["inject_guidance"],
                    },
                }
            },
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 30}},
        )

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            agent_state = root / "agent-state"
            with Dispatcher(
                root / "dispatcher.sqlite3",
                {"compile": compile_artifact},
                isolation_mode="process",
                worker_count=4,
                durability="tiered",
                shutdown_timeout=30.0,
                observation_options=ObservationOptions(flush_interval=0.1, process_freshness=2.0),
            ) as dispatcher:
                mounted = dispatcher.mount_agents(spec, state_dir=agent_state, adapter=HybridAdapter())
                self.assertFalse((agent_state / "execution.sqlite3").exists())
                run_id = "hybrid-dag-run"
                dispatcher.orchestrator.create_run(run_id, command_id="create")
                snap = dispatcher.orchestrator.submit_task(
                    run_id,
                    "compile_step",
                    request_id="req-compile",
                    expected_revision=0,
                    handler_id="compile",
                    payload={"target": "mod_a"},
                    timeout_seconds=30.0,
                )
                snap = mounted.submit_agent_task(
                    run_id,
                    "agent_step",
                    agent="coder",
                    input={"from": "compile_step"},
                    request_id="req-agent",
                    expected_revision=snap["revision"],
                    dependencies=["compile_step"],
                    dispatch=False,
                )
                dispatcher.host.wake(run_id)
                deadline = time.monotonic() + 30.0
                dispatched_agent = False
                final_run = None
                while time.monotonic() < deadline:
                    state = dispatcher.orchestrator.get_run(run_id)
                    compile_state = state["tasks"]["compile_step"]["attempts"][-1]["state"]
                    agent_state_task = state["tasks"]["agent_step"]["attempts"][-1]["state"]
                    if compile_state == "succeeded" and not dispatched_agent:
                        dispatcher.orchestrator.apply_operations(
                            run_id,
                            command_id="dispatch-agent-step",
                            expected_revision=state["revision"],
                            operations=[{"kind": "dispatch", "task_id": "agent_step"}],
                        )
                        dispatcher.host.wake(run_id)
                        dispatched_agent = True
                    if compile_state in ("failed", "cancelled", "timed_out", "dead"):
                        self.fail(f"compile_step ended unexpectedly: {state['tasks']['compile_step']}")
                    if agent_state_task in ("failed", "cancelled", "timed_out", "dead"):
                        self.fail(f"agent_step ended unexpectedly: {state['tasks']['agent_step']}")
                    if compile_state == "succeeded" and agent_state_task == "succeeded":
                        final_run = state
                        break
                    time.sleep(0.05)
                self.assertIsNotNone(final_run)
                compile_res = final_run["tasks"]["compile_step"]["attempts"][-1]["result"]["value"]
                agent_res = final_run["tasks"]["agent_step"]["attempts"][-1]["result"]["value"]
                self.assertEqual(compile_res["compiled"], "mod_a")
                self.assertNotEqual(compile_res["pid"], os.getpid())
                self.assertEqual(observed_pids, [os.getpid()])
                self.assertEqual(agent_res["state"], "succeeded")
                self.assertEqual(agent_res["output"], {"agent_done": {"from": "compile_step"}})
                inv_id = agent_res["invocation_id"]
                obs_deadline = time.monotonic() + 2.0
                page = None
                event_kinds = set()
                while time.monotonic() < obs_deadline:
                    page = dispatcher.runtime.observation_events("agent:" + inv_id, limit=50)
                    event_kinds = {ev["kind"] for ev in page["events"]}
                    if "native_activity" in event_kinds:
                        break
                    time.sleep(0.05)
                self.assertTrue("native_activity" in event_kinds, page)
                self.assertEqual(dispatcher.stall_notifications(), ())
                self.assertFalse((agent_state / "execution.sqlite3").exists())

    def test_orchestrator_mount_agents_direct_handle_and_no_second_engine(self):
        class DirectAdapter:
            def execute(self, request, context):
                context.charge_turn()
                context.bind_session("direct:" + request.invocation_id)
                return RuntimeResult({"echo": request.input}, "direct:" + request.invocation_id)

        spec = ApplicationSpec(
            {"worker": {"trigger": {"mode": "call"}}},
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 30}},
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            orch = Orchestrator.open_sqlite(
                root / "orch.sqlite3",
                {"compile": compile_artifact},
                isolation_mode="process",
                durability="tiered",
                child_capacity=16,
                max_child_depth=1,
            )
            host = OrchestratorHost(orch, worker_count=4)
            mounted = orch.mount_agents(spec, state_dir=root / "mounted-agents", adapter=DirectAdapter(), host=host)
            try:
                host.start()
                mounted.start()
                inv = mounted.agent("worker")({"task": "direct"}, request_id="direct-inv")
                self.assertEqual(inv.run.wait(20), {"echo": {"task": "direct"}})
                self.assertFalse((root / "mounted-agents" / "execution.sqlite3").exists())
            finally:
                mounted.close(timeout=5.0)
                host.stop(timeout=5.0)
                orch.close()

    def test_configurable_supervision_metrics_and_actions(self):
        self.assertEqual(
            SUPPORTED_METRICS,
            ("artifact_versions", "native_activity", "model_turns", "validation_steps", "custom_progress"),
        )
        self.assertEqual(
            SUPPORTED_ACTIONS,
            ("diagnose", "inject_guidance", "rework", "cancel_and_retry", "escalate"),
        )

        # 1) inject_guidance + custom_progress + rework + escalate
        observed_guidance = []
        rework_inputs = []
        escalate_started = threading.Event()
        escalate_release = threading.Event()

        class MultiActionAdapter:
            def execute(self, request, context):
                context.charge_turn()
                context.bind_session("sup:" + request.invocation_id)
                if request.agent == "guided":
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline:
                        pending = context.pending_guidance(consume=False)
                        if pending:
                            observed_guidance.extend(context.pending_guidance(consume=True))
                            context.report_progress(1, label="got_guidance")
                            break
                        time.sleep(0.05)
                    self.assert_nonempty_guidance = bool(observed_guidance)
                    return RuntimeResult("guided-done", "sup:" + request.invocation_id)
                if request.agent == "reworker":
                    rework_inputs.append(request.input)
                    if len(rework_inputs) == 1:
                        time.sleep(1.3)
                        return RuntimeResult("draft-1", "sup:" + request.invocation_id)
                    return RuntimeResult("revised-2", "sup:" + request.invocation_id)
                if request.agent == "escalator":
                    escalate_started.set()
                    escalate_release.wait(10.0)
                    return RuntimeResult("stopped", "sup:" + request.invocation_id)
                return RuntimeResult("ok", "sup:" + request.invocation_id)

        spec = ApplicationSpec(
            {
                "guided": {
                    "trigger": {"mode": "call"},
                    "supervision": {
                        "enabled": True,
                        "interval_seconds": 1,
                        "metrics": ["custom_progress", "model_turns", "native_activity", "validation_steps"],
                        "diagnostic_agent": None,
                        "actions": ["inject_guidance"],
                    },
                },
                "reworker": {
                    "trigger": {"mode": "call"},
                    "supervision": {
                        "enabled": True,
                        "interval_seconds": 1,
                        "metrics": ["artifact_versions"],
                        "diagnostic_agent": None,
                        "actions": ["rework"],
                    },
                },
                "escalator": {
                    "trigger": {"mode": "call"},
                    "supervision": {
                        "enabled": True,
                        "interval_seconds": 1,
                        "metrics": ["custom_progress"],
                        "diagnostic_agent": None,
                        "actions": ["escalate", "cancel_and_retry"],
                    },
                },
            },
            defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 30}},
        )

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(spec, state_dir=directory, adapter=MultiActionAdapter()) as app:
                guided_inv = app.guided("go", request_id="g1")
                self.assertEqual(guided_inv.run.wait(20), "guided-done")
                self.assertGreaterEqual(len(observed_guidance), 1)
                self.assertEqual(app.supervision.pending_guidance(guided_inv.invocation_id, consume=False)[0]["delivered_at"] is not None, True)
                self.assertTrue(
                    any(a["action"] == "inject_guidance" for a in app.supervision.actions_for(guided_inv.invocation_id))
                )

                rework_inv = app.reworker("go-rework", request_id="r1")
                self.assertEqual(rework_inv.run.wait(20), "revised-2")
                self.assertEqual(len(rework_inputs), 2)
                self.assertIn("supervision_rework", rework_inputs[1]["validator_feedback"])

                esc_inv = app.escalator("go-esc", request_id="e1")
                self.assertTrue(escalate_started.wait(10.0))
                deadline = time.monotonic() + 10.0
                esc_actions = []
                while time.monotonic() < deadline:
                    esc_actions = app.supervision.actions_for(esc_inv.invocation_id)
                    if {a["action"] for a in esc_actions} >= {"escalate", "cancel_and_retry"}:
                        break
                    time.sleep(0.05)
                escalate_release.set()
                self.assertGreaterEqual({a["action"] for a in esc_actions}, {"escalate", "cancel_and_retry"})
                diags = app.store.diagnostics(esc_inv.invocation_id)
                self.assertTrue(any(d.get("phase") == "supervision_escalation" for d in diags))
                obs_deadline = time.monotonic() + 3.0
                obs = None
                while time.monotonic() < obs_deadline:
                    obs = app.runtime.observation_events("agent:" + esc_inv.invocation_id, limit=50)
                    if any(
                        ev.get("kind") == "phase"
                        and (ev.get("payload") or {}).get("phase") == "supervision_escalated"
                        for ev in obs["events"]
                    ):
                        break
                    time.sleep(0.05)
                self.assertTrue(
                    any(
                        ev.get("kind") == "phase"
                        and (ev.get("payload") or {}).get("phase") == "supervision_escalated"
                        for ev in obs["events"]
                    ),
                    obs,
                )

                # Non-legacy expanded metrics + actions (`custom_progress` + `diagnose` + `inject_guidance`)
                # must pass coordinator diagnose staleness validation and launch diagnostic_agent:
                diag_called = threading.Event()
                worker_progress_set = threading.Event()

                class _DiagAdapter:
                    def capabilities(self):
                        return {"resume": True}

                    def execute(self, request, context):
                        if request.agent == "reviewer":
                            diag_called.set()
                            return RuntimeResult(
                                {"diagnosis": "stalled", "recommendation": "continue"},
                                "rev:" + request.invocation_id,
                            )
                        context.report_progress(1, label="initial")
                        worker_progress_set.set()
                        assert diag_called.wait(timeout=30.0 if os.name == "nt" else 10.0), "diagnose action never invoked reviewer"
                        return RuntimeResult({"ok": True}, "wrk:" + request.invocation_id)

                diag_spec = ApplicationSpec(
                    {
                        "worker": {
                            "trigger": {"mode": "call"},
                            "supervision": {
                                "enabled": True,
                                "interval_seconds": 1,
                                "metrics": ["custom_progress"],
                                "actions": ["diagnose", "inject_guidance"],
                                "diagnostic_agent": "reviewer",
                            },
                        },
                        "reviewer": {
                            "trigger": {"mode": "call"},
                            "access": {"send": ["worker"]},
                        },
                    },
                    defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 60 if os.name == "nt" else 30}},
                )
                with tempfile.TemporaryDirectory() as diag_tmp:
                    diag_app = AgentApp(diag_spec, state_dir=Path(diag_tmp) / "diag_state", adapter=_DiagAdapter()).start()
                    try:
                        diag_inv = diag_app.invoke("worker", {"task": "check_diag"}, request_id="diag-expanded-1")
                        diag_res = diag_inv.wait(timeout=45.0 if os.name == "nt" else 15.0)
                        self.assertEqual(diag_res, {"ok": True})
                        self.assertTrue(diag_called.is_set())
                        with diag_app.store.transaction(_read_only=True) as db:
                            diag_intents = db.execute(
                                "SELECT state,diagnostic_agent,target_invocation_id,reason FROM agent_supervision_intents WHERE invocation_id=?",
                                (diag_inv.invocation_id,),
                            ).fetchall()
                        self.assertGreaterEqual(len(diag_intents), 1)
                        self.assertEqual(diag_intents[0]["diagnostic_agent"], "reviewer")
                        self.assertIsNotNone(diag_intents[0]["target_invocation_id"])
                        self.assertEqual(diag_intents[0]["state"], "dispatched")
                    finally:
                        diag_app.close()


if __name__ == "__main__":
    unittest.main()
