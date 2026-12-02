from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest

from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.agents.supervision import SupervisionLedger
from dispatcher_sdk.application import Dispatcher
from dispatcher_sdk.content import CONTENT_PREFIX, DEFAULT_THRESHOLD, _object_digest
from dispatcher_sdk.execution_kernel import ExecutionCommandV2, RetryPolicy
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.orchestrator import Orchestrator, OrchestratorHost
from dispatcher_sdk.orchestrator.contracts import CommandReceiptExpired
from dispatcher_sdk.retention import (
    RetentionPolicy,
    apply_retention,
    plan_retention,
    prune_settled_sidecars,
    prune_storage_lifecycle,
)


def _echo_handler(payload, context):
    del context
    return {"echo": payload}


def _canonical_blob(text: str) -> tuple[str, str, int]:
    encoded = json.dumps(["string", text], separators=(",", ":"), ensure_ascii=True)
    return _object_digest(encoded), encoded, len(json.dumps(text, separators=(",", ":"), ensure_ascii=True).encode("utf-8"))


class SlidingWindowLifecycleTests(unittest.TestCase):
    def test_content_threshold_4k_and_single_copy_event_decode(self) -> None:
        self.assertEqual(DEFAULT_THRESHOLD, 4096)
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "store.sqlite3"
            with Orchestrator.open_sqlite(db, {"echo": _echo_handler}, isolation_mode="thread") as orch:
                orch.create_run("run-4k", command_id="create")
                state_payload = {"cursor": 1, "blob": "x" * 10_000}
                snap = orch.apply_operations(
                    "run-4k",
                    command_id="dec-1",
                    expected_revision=0,
                    operations=[],
                    application_state=state_payload,
                )
                self.assertEqual(snap["application_state"], state_payload)

                conn = sqlite3.connect(db)
                try:
                    obj_count = conn.execute("SELECT COUNT(*) FROM sdk_content_objects").fetchone()[0]
                    self.assertGreater(obj_count, 0)
                    raw_ev = conn.execute(
                        "SELECT payload FROM sdk_events WHERE run_id='run-4k' AND kind='application.decided'"
                    ).fetchone()[0]
                finally:
                    conn.close()

                self.assertIn("_sdk_application_state_ref", raw_ev)
                self.assertLess(len(raw_ev), 1024)

                events = orch.read_events("run-4k", after=0)
                decided = [ev for ev in events if ev["kind"] == "application.decided"]
                self.assertEqual(len(decided), 1)
                self.assertEqual(decided[0]["payload"]["application_state"], state_payload)

                observed = orch.observe("run-4k", subscription="reader")
                decided_obs = [ev for ev in observed["events"] if ev["kind"] == "application.decided"]
                self.assertEqual(len(decided_obs), 1)
                self.assertEqual(decided_obs[0]["payload"]["application_state"], state_payload)

    def test_streaming_retention_bypasses_100k_rows_and_64mib_cliffs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "big.sqlite3"
            with Orchestrator.open_sqlite(db, {"echo": _echo_handler}, isolation_mode="thread") as orch:
                orch.create_run("run-big", command_id="create")
                orch.create_run("run-keep", command_id="create")
                orch.apply_operations(
                    "run-keep",
                    command_id="keep-state",
                    expected_revision=0,
                    operations=[],
                    application_state={"keep": True},
                )

                # Bulk-insert >100,000 revisions + history rows and >64 MiB canonical content objects.
                conn = sqlite3.connect(db, timeout=30)
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    now = time.time()
                    rev_rows = [("run-big", rev) for rev in range(1, 100_051)]
                    conn.executemany("INSERT INTO sdk_run_revisions VALUES(?,?)", rev_rows)
                    rev_time_rows = [("revision", json.dumps(["run-big", rev], separators=(",", ":")), now) for rev in range(1, 100_051)]
                    conn.executemany(
                        "INSERT OR IGNORE INTO sdk_retention_times(category,record_key,created_at) VALUES(?,?,?)",
                        rev_time_rows,
                    )
                    # Build >64 MiB of canonical content objects (135 x 520 KiB ~ 70 MiB).
                    obj_rows = []
                    digests = []
                    for i in range(135):
                        d, enc, lbytes = _canonical_blob(f"{i:04d}:" + ("A" * 520_000))
                        obj_rows.append((d, enc, lbytes))
                        digests.append((d, lbytes))
                    conn.executemany(
                        "INSERT OR IGNORE INTO sdk_content_objects(digest,encoded,logical_bytes) VALUES(?,?,?)",
                        obj_rows,
                    )
                    # Point revisions 1..134 to content refs, and latest revision 100050 to digest[-1].
                    hist_rows = []
                    for idx in range(134):
                        d, lbytes = digests[idx]
                        ref_str = CONTENT_PREFIX + json.dumps(["ref", d, lbytes], separators=(",", ":"))
                        hist_rows.append(("run-big", "root", "application_state", idx + 1, ref_str))
                    retained_d, retained_lb = digests[-1]
                    retained_ref = CONTENT_PREFIX + json.dumps(["ref", retained_d, retained_lb], separators=(",", ":"))
                    hist_rows.append(("run-big", "root", "application_state", 100_050, retained_ref))
                    conn.executemany(
                        "INSERT OR REPLACE INTO sdk_run_history(run_id,section,item_key,revision,value) VALUES(?,?,?,?,?)",
                        hist_rows,
                    )
                    conn.execute(
                        "INSERT OR REPLACE INTO sdk_run_items(run_id,section,item_key,value) VALUES('run-big','root','application_state',?)",
                        (retained_ref,),
                    )
                    conn.execute("UPDATE sdk_runs SET revision=100050 WHERE run_id='run-big'")
                    conn.commit()
                finally:
                    conn.close()

            policy = RetentionPolicy.sliding_window(
                history_revisions=2,
                decision_events=2,
                command_receipts=None,
                observation_events=None,
            )
            plan = plan_retention(db, "run-big", policy)
            self.assertTrue(plan["applicable"], plan)
            self.assertTrue(plan["scan"].get("streaming"))
            self.assertEqual(plan["scan"]["limit"], 0)
            self.assertGreater(plan["scan"]["rows_scanned"], 100_000)
            self.assertGreater(plan["scan"]["stored_bytes_scanned"], 64 * 1024 * 1024)
            # history_revisions=2 retains revision 100049 and its baseline object at revision 134, leaving 133 GC candidates.
            self.assertEqual(len(plan["candidates"]["content_objects"]), 133)

            with maintenance_lease(db, "test-gc", "sliding_window_big") as lease:
                res = apply_retention(db, plan, lease=lease)
            self.assertEqual(res["deleted"]["content_objects"], 133)
            self.assertGreater(res["deleted"]["revisions"], 100_000)

            with Orchestrator.open_sqlite(db, {"echo": _echo_handler}, isolation_mode="thread") as orch2:
                self.assertEqual(orch2.get_run("run-keep")["application_state"], {"keep": True})
                snap = orch2.get_run("run-big")
                self.assertEqual(snap["revision"], 100_050)
                self.assertTrue(snap["application_state"].startswith("0134:"))

    def test_tier1_idle_auto_prune_on_dispatcher(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "tier1.sqlite3"
            seen = []
            done_event = threading.Event()

            def on_result(record):
                seen.append(record)
                if len(seen) >= 2:
                    done_event.set()

            with Dispatcher(
                db,
                {"echo": _echo_handler},
                on_result=on_result,
                isolation_mode="thread",
                idle_prune_min_age_seconds=1.0,
                shutdown_timeout=30 if os.name == "nt" else 5,
            ) as dispatcher:
                task_timeout = 60 if os.name == "nt" else 10
                h1 = dispatcher.submit("echo", {"n": 1}, request_id="r1", timeout_seconds=task_timeout)
                h2 = dispatcher.submit("echo", {"n": 2}, request_id="r2", timeout_seconds=task_timeout)
                self.assertEqual(h1.wait(timeout=task_timeout)["value"], {"echo": {"n": 1}})
                self.assertEqual(h2.wait(timeout=task_timeout)["value"], {"echo": {"n": 2}})
                self.assertTrue(done_event.wait(timeout=30.0 if os.name == "nt" else 5.0))
                # Pump and ack results so kernel_result_outbox and sdk_results both enter delivered state.
                dispatcher.orchestrator.pump_results(limit=10)
                while True:
                    claimed = dispatcher.orchestrator.claim_results(
                        owner="test-owner", lease_seconds=10.0, limit=10
                    )
                    if not claimed:
                        break
                    for item in claimed:
                        dispatcher.orchestrator.acknowledge_result(
                            item["result"]["result_id"], lease_id=item["lease_id"], fence=item["fence"]
                        )
                c_pre = sqlite3.connect(db)
                try:
                    self.assertGreater(c_pre.execute("SELECT COUNT(*) FROM kernel_result_outbox WHERE state='delivered'").fetchone()[0], 0)
                    self.assertGreater(c_pre.execute("SELECT COUNT(*) FROM kernel_budget_sample_receipts").fetchone()[0], 0)
                    self.assertGreater(c_pre.execute("SELECT COUNT(*) FROM sdk_results WHERE state='delivered'").fetchone()[0], 0)
                finally:
                    c_pre.close()
                # Wait briefly for inbox.consume after callback return and min_age to pass, then sweep until drained.
                deadline = time.monotonic() + (20.0 if os.name == "nt" else 4.0)
                while time.monotonic() < deadline:
                    dispatcher.host.runtime_host._sweep()
                    c = sqlite3.connect(db)
                    try:
                        rem = sum(
                            c.execute(q).fetchone()[0]
                            for q in (
                                "SELECT COUNT(*) FROM kernel_result_outbox WHERE state='delivered'",
                                "SELECT COUNT(*) FROM kernel_budget_sample_receipts",
                                "SELECT COUNT(*) FROM sdk_outbox WHERE delivered=1",
                                "SELECT COUNT(*) FROM sdk_results WHERE state='delivered'",
                                "SELECT COUNT(*) FROM notification_inbox_messages WHERE state='consumed'",
                                "SELECT COUNT(*) FROM notification_inbox_messages WHERE state!='consumed'",
                            )
                        )
                    finally:
                        c.close()
                    if rem == 0:
                        break
                    time.sleep(0.05)

            conn = sqlite3.connect(db)
            try:
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM kernel_result_outbox WHERE state='delivered'").fetchone()[0],
                    0,
                )
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM kernel_budget_sample_receipts").fetchone()[0], 0)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM sdk_outbox WHERE delivered=1").fetchone()[0], 0)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM sdk_results WHERE state='delivered'").fetchone()[0], 0)
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM notification_inbox_messages WHERE state='consumed'").fetchone()[0],
                    0,
                )
            finally:
                conn.close()

    def test_tier2_sliding_window_and_command_receipt_expired(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "tier2.sqlite3"
            policy = RetentionPolicy.sliding_window(
                history_revisions=2,
                decision_events=2,
                command_receipts=2,
                observation_events=1,
            )
            with Orchestrator.open_sqlite(
                db,
                {"echo": _echo_handler},
                isolation_mode="thread",
                retention_policy=policy,
            ) as orch:
                orch.create_run("run-sw", command_id="create")
                for i in range(5):
                    orch.apply_operations(
                        "run-sw",
                        command_id=f"cmd-{i}",
                        expected_revision=i,
                        operations=[],
                        application_state={"step": i, "pad": "y" * 6000},
                    )
                with OrchestratorHost(orch, sweep_interval=0.05, idle_prune_min_age_seconds=0.0) as host:
                    deadline = time.monotonic() + 3.0
                    while time.monotonic() < deadline:
                        host.runtime_host._sweep()
                        try:
                            orch.apply_operations(
                                "run-sw",
                                command_id="cmd-0",
                                expected_revision=0,
                                operations=[],
                                application_state={"step": 0},
                            )
                        except CommandReceiptExpired as exc:
                            self.assertEqual(exc.run_id, "run-sw")
                            self.assertEqual(exc.command_id, "cmd-0")
                            break
                        time.sleep(0.05)
                    else:
                        self.fail("expected cmd-0 replay to raise CommandReceiptExpired after idle retention")

                # Latest receipt within window still replays cleanly.
                replay = orch.apply_operations(
                    "run-sw",
                    command_id="cmd-4",
                    expected_revision=4,
                    operations=[],
                    application_state={"step": 4, "pad": "y" * 6000},
                )
                self.assertEqual(replay["revision"], 5)

                # Managed command receipts also expire cleanly and raise CommandReceiptExpired.
                cmd = orch.runtime.command(
                    "echo",
                    execution_id="sdk-managed:exec-1",
                    idempotency_key="ik-m1",
                    correlation_id="managed-sw",
                    causation_id=None,
                    payload={"x": 1},
                    timeout_seconds=10,
                    retry_policy=RetryPolicy(max_attempts=1),
                )
                orch.register_managed_run(
                    "managed-sw",
                    request_id="req-create",
                    definition={"name": "m"},
                    task_commands=[("t1", cmd, [])],
                    max_claims=4,
                    deadline_at=time.time() + 60,
                )
                r0 = orch._request_managed_control(
                    "managed-sw",
                    request_id="mreq-0",
                    kind="resume",
                    expected_run_revision=0,
                    expected_control_epoch=0,
                )
                orch._request_managed_control(
                    "managed-sw",
                    request_id="mreq-1",
                    kind="pause",
                    mode="drain",
                    expected_run_revision=r0["run_revision"],
                    expected_control_epoch=r0["control_epoch"],
                )
                # Direct prune via RetentionPolicy with command_receipts=1 trims mreq-0 while preserving mreq-1.
                plan_m = plan_retention(
                    db,
                    "managed-sw",
                    RetentionPolicy.sliding_window(history_revisions=1, decision_events=1, command_receipts=1),
                )
                self.assertTrue(plan_m["applicable"], plan_m)
                self.assertGreaterEqual(len(plan_m["candidates"].get("commands", [])), 1)
                with orch._pool.writer() as wconn:
                    wconn.execute("BEGIN IMMEDIATE")
                    from dispatcher_sdk.retention import apply_retention_in_process
                    apply_retention_in_process(wconn, db, "managed-sw", RetentionPolicy.sliding_window(history_revisions=1, decision_events=1, command_receipts=1))
                    wconn.commit()
                with self.assertRaises(CommandReceiptExpired):
                    orch._request_managed_control(
                        "managed-sw",
                        request_id="mreq-0",
                        kind="resume",
                        expected_run_revision=0,
                        expected_control_epoch=0,
                    )

    def test_prune_storage_lifecycle_five_stores_and_alias(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = root / "kernel_orch.sqlite3"
            obs_db = root / "observations.sqlite3"
            settle_db = root / "settlements.sqlite3"
            ctrl_db = root / "control.sqlite3"

            with Dispatcher(
                db,
                {"echo": _echo_handler},
                isolation_mode="thread",
                idle_prune_min_age_seconds=None,
            ) as dispatcher:
                h1 = dispatcher.submit("echo", {"v": 1}, request_id="j1", timeout_seconds=10)
                h2 = dispatcher.submit("echo", {"v": 2}, request_id="j2", timeout_seconds=10)
                self.assertEqual(h1.wait(timeout=10)["value"], {"echo": {"v": 1}})
                self.assertEqual(h2.wait(timeout=10)["value"], {"echo": {"v": 2}})
                actual_obs = Path(dispatcher.runtime.observation_journal.path)

            # Create settlement journal & agent control store with stale records.
            SettlementJournal(settle_db, source_id="src-1", kernel_path=db)
            s_conn = sqlite3.connect(settle_db)
            try:
                s_conn.execute(
                    "INSERT INTO settlement_records VALUES('old-exec', 1, 1, '{}', 'result', '{}', 'recorded', '{}', 1, 1.0, 1.0)"
                )
                s_conn.commit()
            finally:
                s_conn.close()

            astore = AgentStore(ctrl_db)
            ledger = SupervisionLedger(astore)
            with astore.transaction() as adb:
                adb.execute(
                    "INSERT INTO agent_supervision_intents "
                    "(incident_id, identity, run_id, invocation_id, generation, diagnostic_agent, observed_at, versions, state) "
                    "VALUES('inc-1','{}','r1','inv-1',1,'diag',1.0,'{}','superseded')"
                )
            astore._pool.close()
            del ledger

            # Copy/retarget observation rows to obs_db if temp obs or use actual_obs directly.
            self.assertTrue(actual_obs.is_file())
            # Also add one matching settled observation event for old-exec? Instead link real first terminal execution.
            k_conn = sqlite3.connect(db)
            try:
                k_conn.execute("PRAGMA journal_mode=WAL")
                first_exec = k_conn.execute(
                    "SELECT execution_id FROM kernel_executions ORDER BY updated_at ASC LIMIT 1"
                ).fetchone()[0]
                max_seq = k_conn.execute("SELECT MAX(sequence) FROM kernel_events").fetchone()[0]
            finally:
                k_conn.close()

            # Insert recorded settlement row matching first_exec so settlement store prunes cleanly.
            s_conn = sqlite3.connect(settle_db)
            try:
                s_conn.execute(
                    "UPDATE settlement_records SET execution_id=? WHERE execution_id='old-exec'",
                    (first_exec,),
                )
                s_conn.commit()
            finally:
                s_conn.close()

            with (
                maintenance_lease(db, "m-kernel", "prune_lifecycle") as k_lease,
                maintenance_lease(actual_obs, "m-obs", "prune_obs") as o_lease,
            ):
                alias_res = prune_settled_sidecars(
                    db,
                    lease=k_lease,
                    observation_path=actual_obs,
                    observation_lease=o_lease,
                    keep_recent_executions=1,
                )
                self.assertIn("budget_sample_receipts", alias_res)
                self.assertIn("observation_events", alias_res)

                full_res = prune_storage_lifecycle(
                    db,
                    lease=k_lease,
                    observation_path=actual_obs,
                    observation_lease=o_lease,
                    settlement_path=settle_db,
                    orchestrator_path=db,
                    orchestrator_lease=k_lease,
                    agent_control_path=ctrl_db,
                    keep_recent_executions=0,
                    vacuum_pages=256,
                    checkpoint_wal=True,
                )

            self.assertEqual(full_res["agent_supervision"], 1)
            self.assertGreaterEqual(full_res["settlement_records"], 1)
            self.assertIn("kernel", full_res["compaction"])
            k_conn2 = sqlite3.connect(db)
            try:
                after_max = k_conn2.execute("SELECT MAX(sequence) FROM kernel_events").fetchone()[0]
                self.assertEqual(after_max, max_seq)
            finally:
                k_conn2.close()


if __name__ == "__main__":
    unittest.main()
