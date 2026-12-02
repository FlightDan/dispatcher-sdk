import os
import tempfile
import time
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace, MethodType
from unittest.mock import Mock, patch

from dispatcher_sdk.agents.application import AgentApp, AgentExecutionError, AgentRun, Invocation
from dispatcher_sdk.execution_kernel import Kernel
from dispatcher_sdk.execution_kernel.settlement import SettlementIntentActivation, SettlementJournal


def make_app(row, kernel, journal):
    store = SimpleNamespace(get=Mock(return_value=row), run_rows=Mock(return_value=[row]),
                            _caller_control_deadline=lambda _: nullcontext())
    app = SimpleNamespace(store=store, runtime=SimpleNamespace(kernel=kernel, _settlement_journal=journal),
                          _wait_iteration=lambda _: nullcontext(), _pump=lambda: None,
                          coordination=SimpleNamespace(enabled=lambda _: False))
    app._unknown_completion = MethodType(AgentApp._unknown_completion, app)
    return app


def row_for(deadline):
    return {"invocation_id": "inv", "run_id": "run", "state": "submitted",
            "deadline": deadline, "cancel_requested": 0,
            "command": {"execution_id": "job"}}


def running():
    return SimpleNamespace(state="running", result=None, attempt=1, fence=2,
                           lease=SimpleNamespace(lease_id="lease"))


def fact():
    identity = {"execution_id": "job", "attempt": 1, "fence": 2}
    return {"identity": identity, "lease": {**identity, "lease_id": "lease"},
            "state": "pending", "deferred": {"kind": "late_thread_fact"}}


class UnknownCompletionTests(unittest.TestCase):
    def fixture(self):
        row = row_for(time.time() - 1)
        kernel = SimpleNamespace(get=Mock(return_value=running()),
                                 _caller_control_deadline=lambda _: nullcontext())
        journal = SimpleNamespace(inspect=Mock(return_value=[fact()]))
        return make_app(row, kernel, journal), row, kernel, journal

    def observe(self, app):
        return app._unknown_completion("inv", time.monotonic() + 1)

    def test_exact_fact_and_identity_guards(self):
        app, row, kernel, journal = self.fixture()
        self.assertEqual(self.observe(app)["state"], "submitted")
        for change in (lambda f: f["identity"].update(fence=3),
                       lambda f: f["lease"].update(lease_id="other"),
                       lambda f: f.update(truncated=True), lambda f: f.update(more=True),
                       lambda f: f.update(unknown_reason="unavailable"),
                       lambda f: f.update(state="recorded"),
                       lambda f: f.update(deferred={"kind": "completion_time_unknown"})):
            item = fact()
            change(item)
            journal.inspect.return_value = [item]
            self.assertIsNone(self.observe(app))
        journal.inspect.side_effect = TimeoutError("unavailable")
        self.assertIsNone(self.observe(app))
        self.assertEqual(row["state"], "submitted")

    def test_result_cancel_and_fence_races_do_not_report_unknown(self):
        for after in (SimpleNamespace(**{**vars(running()), "result": object()}),
                      SimpleNamespace(**{**vars(running()), "state": "cancelled"}),
                      SimpleNamespace(**{**vars(running()), "fence": 3}),
                      SimpleNamespace(**{**vars(running()), "lease": SimpleNamespace(lease_id="other")})):
            app, _, kernel, _ = self.fixture()
            kernel.get.side_effect = [running(), after]
            self.assertIsNone(self.observe(app))
        app, row, _, _ = self.fixture()
        cancelled = {**row, "cancel_requested": 1}
        app.store.get.side_effect = [row, cancelled]
        self.assertIsNone(self.observe(app))

    def test_unexpired_or_cancelled_invocation_is_not_unknown(self):
        for changes in ({"deadline": time.time() + 60}, {"cancel_requested": 1},
                        {"state": "cancelled"}, {"command": None}):
            app, row, kernel, journal = self.fixture()
            row.update(changes)
            self.assertIsNone(self.observe(app))
            kernel.get.assert_not_called()
            journal.inspect.assert_not_called()

    def test_actual_sdk_fact_is_advisory_for_both_waits(self):
        def handler(_payload, _context):
            return {"answer": 7}
        handler.__execution_kernel_revision__ = "unknown-wait-evidence-v1"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / "kernel"
            initial = Kernel.open_sqlite(db, {"work": handler}, isolation_mode="thread")
            binding = dict(source_id=initial._observation_source_id, kernel_path=db,
                           kernel_store_id=initial.kernel._completion_clock_store_id,
                           journal_incarnation_id="unknown-wait")
            initial.close()
            SettlementJournal(
                root / "source",
                source_id=binding["source_id"],
                kernel_path=db,
                timeout_seconds=10 if os.name == "nt" else 3,
            )
            SettlementJournal.upgrade_v4_provenance_copy(
                root / "source",
                root / "delivery",
                **binding,
                operation_id="unknown-wait-copy",
                credential=None,
                verify_host=lambda _c, _claim: True,
                timeout_seconds=15 if os.name == "nt" else 5,
            )
            activation = SettlementIntentActivation.open_provenance_delivery(
                root / "delivery", **binding, deadline_at=time.monotonic() + (15 if os.name == "nt" else 2))
            runtime = Kernel.open_sqlite(db, {"work": handler}, isolation_mode="thread",
                                         delivery_activation=activation)
            try:
                deadline = time.time() + (5.0 if os.name == "nt" else 1)
                runtime.submit(runtime.command("work", execution_id="job", idempotency_key="job",
                    correlation_id="job", timeout_seconds=10 if os.name == "nt" else 5,
                    deadline_at=deadline, payload={}))
                with patch.object(runtime.kernel, "_capture_owned_return", side_effect=RuntimeError("capture unavailable")):
                    result = runtime.run_once(execution_id="job")
                self.assertEqual(result.state, "running")
                self.assertIsNone(result.result)
                inspect_deadline = time.monotonic() + (6 if os.name == "nt" else 1.5)
                records = []
                while time.monotonic() < inspect_deadline:
                    records = runtime._settlement_journal.inspect(
                        "job", timeout_seconds=5 if os.name == "nt" else 1)
                    if records:
                        break
                    if not runtime._late_thread_pending():
                        runtime.recover_completions(timeout_seconds=1.0 if os.name == "nt" else .25)
                    time.sleep(.02)
                self.assertTrue(records)
                self.assertEqual(records[0]["deferred"]["kind"], "late_thread_fact")
                remaining = deadline - time.time()
                if remaining > 0:
                    time.sleep(remaining + .01)
                row = row_for(deadline)
                app = make_app(row, runtime.kernel, runtime._settlement_journal)
                before = runtime.kernel.get("job")
                with patch.object(Invocation, "snapshot", new_callable=lambda: property(lambda _: dict(row))), \
                     patch.object(AgentRun, "snapshot", new_callable=lambda: property(lambda _: {"state": "running"})):
                    for waiting in (Invocation(app, "inv"), AgentRun(app, "run", "inv")):
                        with self.assertRaises(AgentExecutionError) as caught:
                            waiting.wait(3 if os.name == "nt" else 1)
                        self.assertEqual(caught.exception.completion_state, "unknown")
                        self.assertEqual(caught.exception.snapshot["state"], "submitted")
                after = runtime.kernel.get("job")
                self.assertEqual(before, after)
                self.assertEqual(row["state"], "submitted")
                self.assertEqual(records, runtime._settlement_journal.inspect(
                    "job", timeout_seconds=5 if os.name == "nt" else 1))
            finally:
                runtime.close()
                activation.close(deadline_at=time.monotonic() + (5 if os.name == "nt" else 2))

    def test_full_agent_app_reports_unknown_without_repeating_adapter(self):
        from dispatcher_sdk.agents import ApplicationSpec, RuntimeResult
        class Adapter:
            calls = 0
            def capabilities(self):
                return {'synthetic': True}
            def execute(self, request, context):
                self.calls += 1
                context.bind_session('local-session')
                context.charge_turn()
                return RuntimeResult({'output': 'observed'}, 'local-session')
        adapter = Adapter()
        spec = ApplicationSpec({'worker': {}}, defaults={
            'runtime': {'model': 'local/model'}, 'budget': {'seconds': 8 if os.name == 'nt' else 5}})
        with tempfile.TemporaryDirectory() as directory, AgentApp(spec, state_dir=directory, adapter=adapter) as app:
            with patch.object(app.runtime.kernel, '_capture_owned_return',
                              side_effect=RuntimeError('capture unavailable')):
                invocation = app.worker('input')
                original = app.store.get(invocation.invocation_id)
                for waiting in (invocation, invocation.run):
                    with self.assertRaises(AgentExecutionError) as caught:
                        waiting.wait(20 if os.name == 'nt' else 12)
                    self.assertEqual('unknown', caught.exception.completion_state,
                                     caught.exception.snapshot)
                    self.assertNotIn(caught.exception.snapshot['state'],
                                     {'succeeded', 'failed', 'cancelled', 'recovery_required'})
            current = app.store.get(invocation.invocation_id)
            self.assertEqual(original['deadline'], current['deadline'])
            self.assertEqual(1, adapter.calls)
            self.assertIsNone(app.runtime.kernel.get(original['command']['execution_id']).result)


if __name__ == "__main__":
    unittest.main()
