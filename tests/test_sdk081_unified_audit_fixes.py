"""Focused behavioral verification for SDK 0.8.1 unified audit fixes."""
from __future__ import annotations

from contextlib import closing
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest

import dispatcher_sdk
from dispatcher_sdk import Dispatcher
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.retention import (
    RetentionPolicy,
    apply_retention,
    plan_retention,
    prune_settled_sidecars,
)
from dispatcher_sdk.agents.application import unwrap_adapter
from dispatcher_sdk.agents.native_events import _OpenCodeEvents
from dispatcher_sdk.agents.token_budget import UsageFact
from dispatcher_sdk.execution_kernel import ExecutionCommandV2, RetryPolicy, SQLiteKernel
from dispatcher_sdk.execution_kernel.children import _Store as _ChildStore
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
from dispatcher_sdk.observability import ActivityRecorder, ObservationIdentity, ObservationJournal, ObservationOptions
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.orchestrator.adoption_inspection import inspect_legacy_execution_page


class _EventSink:
    def __init__(self):
        self.phases = []
        self.sources = []

    def phase(self, source, phase, **fields):
        self.phases.append((source, phase, fields))

    def source(self, source, state, reason=None):
        self.sources.append((source, state, reason))


class SDK081UnifiedAuditFixesTests(unittest.TestCase):
    def test_child_store_attach_reads_50_notes_and_fails_closed_above_50(self):
        from types import SimpleNamespace
        from dispatcher_sdk.execution_kernel.budget import BudgetClockUnknownError, BudgetEnvelope, sample_clock
        from dispatcher_sdk.execution_kernel.children import _RetryWindow

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            kernel_path = root / "kernel.sqlite3"
            with SQLiteKernel(str(kernel_path)):
                pass
            settlement = SettlementJournal(
                Path(str(kernel_path) + ".settlements.sqlite3"),
                source_id="source-1",
                kernel_path=kernel_path,
                timeout_seconds=2.0,
            )
            base_env = BudgetEnvelope((), sample_clock()).derive(
                source="tool", origin_id="orig", timeout_seconds=30.0
            )
            for idx in range(49):
                settlement.note(
                    {"execution_id": "child-exec-1", "attempt": 1, "fence": 1},
                    "diagnostic_probe",
                    {"idx": idx},
                    timeout_seconds=2.0,
                )
            time.sleep(0.01)
            later_env = base_env.recheckpoint(sample=sample_clock())
            settlement.note(
                {"execution_id": "child-exec-1", "attempt": 1, "fence": 1},
                "child_budget_checkpoint",
                {"wait_id": "wait-1", "budget_envelope": later_env.to_dict()},
                timeout_seconds=2.0,
            )
            journal = ObservationJournal(
                root / "observations.sqlite3",
                kernel_path=kernel_path,
                source_id="source-1",
            )
            try:
                child_store = _ChildStore(journal)
                window = _RetryWindow(base_env, SimpleNamespace(_wall_time=time.time))
                row = {
                    "wait_id": "wait-1",
                    "child_execution_id": "child-exec-1",
                    "budget_json": json.dumps(base_env.to_dict()),
                    "parent_lease_json": None,
                }
                child_store.attach(row, window)
                self.assertGreaterEqual(window.envelope.checkpoint.elapsed_at, later_env.checkpoint.elapsed_at)
                settlement.note(
                    {"execution_id": "child-exec-1", "attempt": 1, "fence": 1},
                    "diagnostic_probe",
                    {"idx": 50},
                    timeout_seconds=2.0,
                )
                with self.assertRaises(BudgetClockUnknownError):
                    child_store.attach(row, window)
            finally:
                journal.close_read_pool()

    def test_readonly_cancelled_check_avoids_budget_sample_receipt_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "dispatcher.sqlite3"
            observed = {}

            def handler(payload, context):
                with closing(sqlite3.connect(db_path)) as conn:
                    before = conn.execute("SELECT COUNT(*) FROM kernel_budget_sample_receipts").fetchone()[0]
                flags = [context.is_cancelled_or_expired_readonly() for _ in range(25)]
                with closing(sqlite3.connect(db_path)) as conn:
                    after = conn.execute("SELECT COUNT(*) FROM kernel_budget_sample_receipts").fetchone()[0]
                observed["before"] = before
                observed["after"] = after
                observed["flags"] = flags
                return "ok"

            handler.__execution_kernel_revision__ = "audit-readonly-v1"
            with Dispatcher(str(db_path), {"work": handler}, isolation_mode="thread") as app:
                task = app.submit("work", {}, request_id="req-r1", timeout_seconds=30.0)
                app.start()
                res = task.wait(timeout=10.0)
                self.assertEqual(res["value"], "ok")
            self.assertEqual(observed["flags"], [False] * 25)
            self.assertEqual(observed["after"], observed["before"])

    def test_streaming_usage_fact_handles_multimegabyte_reasoning_stream(self):
        meter = UsageFact("openai-compatible", True, 200_000)
        chunk_payload = "x" * 200
        # 20,000 events (~3.2 MiB total SSE stream), exceeding old 1 MiB & 16,384 caps.
        for _ in range(20_000):
            event = (
                'data: {"id":"cmpl-long","object":"chat.completion.chunk",'
                f'"choices":[{{"index":0,"delta":{{"content":"{chunk_payload}"}},"finish_reason":null}}]}}\n\n'
            ).encode("utf-8")
            meter.feed(event)
        meter.feed(
            b'data: {"id":"cmpl-long","object":"chat.completion.chunk",'
            b'"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
            b'data: {"id":"cmpl-long","object":"chat.completion.chunk","choices":[],'
            b'"usage":{"prompt_tokens":1000,"completion_tokens":4000,"total_tokens":5000}}\n\n'
            b"data: [DONE]\n\n"
        )
        self.assertEqual(meter.finish(), 5000)

    def test_opencode_events_deduplicates_deltas_and_tracks_multiturn_assistants(self):
        sink = _EventSink()
        reader = _OpenCodeEvents(
            9000, "auth", "ses_multi", time.time() + 10, sink,
            {"modport_rework_submit_decision"}, prompt_part_id="prt_prompt"
        )
        def feed(kind, **properties):
            frame = b"data: " + json.dumps({"type": kind, "properties": properties}).encode() + b"\n\n"
            reader._read_events(BytesIO(frame))

        feed("server.connected")
        feed("message.part.updated", sessionID="ses_multi", part={
            "type": "text", "id": "prt_prompt", "messageID": "msg_user_1", "sessionID": "ses_multi"
        })
        feed("message.updated", sessionID="ses_multi", info={
            "id": "msg_asst_1", "parentID": "msg_user_1", "sessionID": "ses_multi", "role": "assistant", "time": {}
        })
        for idx in range(50):
            feed("session.next.tool.input.delta", sessionID="ses_multi",
                 assistantMessageID="msg_asst_1", callID="call_1", delta=f"part-{idx}")
        feed("message.updated", sessionID="ses_multi", info={
            "id": "msg_tool_1", "parentID": "msg_asst_1", "sessionID": "ses_multi", "role": "tool", "time": {}
        })
        feed("message.updated", sessionID="ses_multi", info={
            "id": "msg_asst_2", "parentID": "msg_tool_1", "sessionID": "ses_multi", "role": "assistant",
            "time": {"completed": 123}
        })
        feed("message.part.updated", sessionID="ses_multi", part={
            "type": "tool", "id": "prt_tool_2", "messageID": "msg_asst_2", "sessionID": "ses_multi",
            "callID": "call_2", "tool": "modport_rework_submit_decision", "state": {"status": "completed"}
        })
        reader.drain_response("msg_asst_2")
        reader.close()

        phases = [(phase, fields["message_id"], fields["tool_call_id"]) for _, phase, fields in sink.phases]
        self.assertEqual(phases, [
            ("tool_input_delta", "msg_asst_1", "call_1"),
            ("tool_completed", "msg_asst_2", "call_2"),
        ])

    def test_activity_model_text_and_process_heartbeat_suppress_duplicate_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            journal = ObservationJournal(
                root / "obs.sqlite3",
                kernel_path=root / "kernel.sqlite3",
                source_id="src-1",
                options=ObservationOptions(write_timeout=2.0),
            )
            try:
                identity = ObservationIdentity("exec-1", 1, 1)
                journal.bind_current(identity)
                recorder = ActivityRecorder(journal, identity, source_scope="handler")
                for _ in range(100):
                    recorder.model("text")
                recorder.model("first_byte")
                recorder._native_activity({"cycle": 1, "source": "opencode", "phase": "tool_running"})
                recorder._native_activity({"cycle": 1, "source": "opencode", "phase": "tool_completed"})
                self.assertEqual(recorder.flush()["state"], "persisted")

                journal.register_process(identity, "proc-1", role="agent", pid=99999)
                for ts in (100.0, 101.0, 102.0):
                    journal.observe_process(identity, "proc-1", "alive", observed_at=ts, evidence={"ok": True})
                journal.observe_process(identity, "proc-1", "exited", observed_at=103.0, evidence={"returncode": 0})

                report = journal.inspect("exec-1")
                self.assertEqual(report["metrics"]["model_text"]["count"], 100)
                self.assertEqual(report["metrics"]["tool_requests"]["count"], 1)
                self.assertEqual(report["metrics"]["tool_responses"]["count"], 1)
                events = journal.events("exec-1", limit=50)["events"]
                model_events = [e for e in events if e["kind"] == "model"]
                proc_events = [e for e in events if e["kind"] == "process"]
                self.assertEqual(len(model_events), 1)
                self.assertEqual(len(proc_events), 2)
            finally:
                journal.close_read_pool()

    def test_unwrap_adapter_and_cross_store_adoption_and_sidecar_prune(self):
        class Wrapper:
            def __init__(self, inner):
                self.adapter = inner

        sentinel = object()
        self.assertIs(unwrap_adapter(Wrapper(Wrapper(sentinel))), sentinel)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            kernel_path = root / "kernel.sqlite3"
            app_path = root / "application.sqlite3"
            obs_path = root / "kernel.sqlite3.observations.sqlite3"
            with SQLiteKernel(str(kernel_path)) as kernel:
                orch = Orchestrator(str(app_path), kernel)
                orch.create_run("cross-1", command_id="create-cross-1")
                self.assertTrue(callable(orch.register_cross_store_managed_run))
                orch.close()
            inspection = inspect_legacy_execution_page(app_path, kernel_path, "cross-1")
            self.assertEqual(inspection["run"]["run_id"], "cross-1")
            self.assertEqual(inspection["orchestrator_schema"], 7)
            self.assertEqual(inspection["kernel_schema"], 20)

            def _noop(payload, context):
                return "done"

            _noop.__execution_kernel_revision__ = "audit-noop-v1"
            with Dispatcher(str(kernel_path), {"noop": _noop}, isolation_mode="thread") as disp:
                task = disp.submit("noop", {}, request_id="req-prune", timeout_seconds=30.0)
                disp.start()
                self.assertEqual(task.wait(timeout=10.0)["value"], "done")

            policy = RetentionPolicy(history_revisions=1, decision_events=2, command_receipts=1, observation_events=1)
            plan = plan_retention(app_path, "cross-1", policy)
            self.assertTrue(plan["applicable"], plan)
            with maintenance_lease(app_path, "audit-test", "retention", lease_seconds=30.0) as lease:
                ret = apply_retention(app_path, plan, lease=lease)
            self.assertIn("deleted", ret)
            with maintenance_lease(kernel_path, "audit-test", "sidecar-prune", lease_seconds=30.0) as k_lease:
                pruned = prune_settled_sidecars(
                    kernel_path,
                    lease=k_lease,
                    observation_path=obs_path,
                    keep_recent_executions=0,
                )
            self.assertIn("budget_sample_receipts", pruned)
            self.assertIn("observation_events", pruned)


if __name__ == "__main__":
    unittest.main()
