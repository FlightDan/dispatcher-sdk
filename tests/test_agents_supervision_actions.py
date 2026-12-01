"""Supervision multi-action ordering and controlled cancel_and_retry."""
import tempfile
import threading
import time
import unittest

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult


def _spec(actions, *, diagnostic=None, metrics=("custom_progress",)):
    return ApplicationSpec(
        {
            "worker": {
                "trigger": {"mode": "call"},
                "supervision": {
                    "enabled": True,
                    "interval_seconds": 1,
                    "metrics": list(metrics),
                    "diagnostic_agent": diagnostic,
                    "actions": list(actions),
                },
            },
            "reviewer": {"trigger": {"mode": "call"}, "access": {"send": ["worker"]}},
        },
        defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 40}},
    )


class SupervisionActionTests(unittest.TestCase):
    def test_guidance_then_diagnose_does_not_crash_and_dispatches_diagnostic(self):
        calls = []
        stalled = threading.Event()
        release = threading.Event()

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                calls.append(request.agent)
                if request.agent == "worker":
                    stalled.set()
                    release.wait(15)
                return RuntimeResult(request.agent + "-done", "s:" + request.invocation_id)

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(_spec(["inject_guidance", "diagnose"], diagnostic="reviewer"),
                          state_dir=directory, adapter=Adapter()) as app:
                inv = app.worker("go", request_id="w1")
                self.assertTrue(stalled.wait(10))
                deadline = time.monotonic() + 15
                dispatched = False
                while time.monotonic() < deadline and not dispatched:
                    for item in app.store.diagnostics(inv.invocation_id):
                        self.assertNotEqual(item.get("code"), "agent_supervision_receipt_unknown", item)
                    with app.store.transaction(_read_only=True) as db:
                        row = db.execute("SELECT state FROM agent_supervision_intents").fetchone()
                    dispatched = row is not None and row["state"] == "dispatched"
                    time.sleep(0.05)
                release.set()
                self.assertTrue(dispatched)
                self.assertEqual(inv.run.wait(20), "worker-done")
                actions = {a["action"] for a in app.supervision.actions_for(inv.invocation_id)}
                self.assertIn("inject_guidance", actions)
                for item in app.store.diagnostics(inv.invocation_id):
                    self.assertNotEqual(item.get("phase"), "supervision", item)
                    self.assertNotEqual(item.get("code"), "agent_supervision_receipt_unknown", item)
                self.assertIn("reviewer", calls)

    def test_cancel_and_retry_aborts_one_step_and_retries_within_invocation(self):
        runs = []

        class Adapter:
            def execute(self, request, context):
                context.charge_turn()
                runs.append(request.input)
                if len(runs) == 1:
                    deadline = time.monotonic() + 15
                    while not context.cancelled() and time.monotonic() < deadline:
                        time.sleep(0.02)
                    return RuntimeResult("aborted", "s:" + request.invocation_id)
                return RuntimeResult("retried", "s:" + request.invocation_id)

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(_spec(["cancel_and_retry"]), state_dir=directory, adapter=Adapter()) as app:
                inv = app.worker("go", request_id="w1")
                self.assertEqual(inv.run.wait(30), "retried")
                self.assertEqual(len(runs), 2)
                self.assertIn("supervision_retry", runs[1]["validator_feedback"])
                recorded = [a for a in app.supervision.actions_for(inv.invocation_id)
                            if a["action"] == "cancel_and_retry"]
                self.assertEqual(len(recorded), 1)
                self.assertTrue(recorded[0]["detail"]["applied"])
                self.assertEqual(app.store.get(inv.invocation_id)["state"], "succeeded")

    def test_cancel_and_retry_never_swallows_cleanup_unknown_error(self):
        from dispatcher_sdk.agents.application import AgentExecutionError
        from dispatcher_sdk.agents.native_ownership import NativeCleanupUnknownError

        runs = []

        class FailingCleanupAdapter:
            def execute(self, request, context):
                context.charge_turn()
                runs.append(request.input)
                deadline = time.monotonic() + 15
                while not context.cancelled() and time.monotonic() < deadline:
                    time.sleep(0.02)
                raise NativeCleanupUnknownError("tree cleanup unconfirmed")

        with tempfile.TemporaryDirectory() as directory:
            with AgentApp(_spec(["cancel_and_retry"]), state_dir=directory, adapter=FailingCleanupAdapter()) as app:
                inv = app.worker("go", request_id="w-unknown")
                with self.assertRaises(AgentExecutionError):
                    inv.wait(30)
                self.assertEqual(len(runs), 1)
                self.assertEqual(app.store.get(inv.invocation_id)["state"], "recovery_required")


if __name__ == "__main__":
    unittest.main()
