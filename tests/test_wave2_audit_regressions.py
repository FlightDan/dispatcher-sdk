"""Regression tests for Wave 2 schema, content, idle-pruning, and AgentStore optimizations."""
from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult, upgrade_agent_store
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.store import (
    AGENT_SCHEMA_VERSION,
    AgentStore,
    _AGENT_V2_INDEX_NAMES,
    _CallerStoreDeadlineExpired,
)
from dispatcher_sdk.content import (
    CONTENT_SCHEMA,
    ContentIntegrityError,
    decode_value,
    decode_value_with_size,
    encode_value,
)
from dispatcher_sdk.execution_kernel import RetryPolicy, SQLiteKernel
from dispatcher_sdk.execution_kernel._sqlite_schema import (
    KERNEL_SCHEMA_V19,
    KERNEL_STORAGE_SCHEMA_VERSION,
    KERNEL_V20_INDEXES,
)
from dispatcher_sdk.execution_kernel.host import RuntimeHost
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.orchestrator.projection_stream import iter_application_projection
from dispatcher_sdk.retention import RetentionPolicy
from dispatcher_sdk.storage_migration import upgrade_storage


def _echo(payload, context):
    del context
    return {"echo": payload}


class Wave2AuditRegressionTests(unittest.TestCase):
    def test_content_plain_json_fast_path_respects_depth_surrogates_and_limits(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(CONTENT_SCHEMA)
            # Shallow huge list hits C bracket guard fast path
            big = list(range(5000))
            raw = json.dumps(big, separators=(",", ":"))
            self.assertEqual(decode_value(conn, raw), big)
            val, size = decode_value_with_size(conn, raw)
            self.assertEqual(val, big)
            self.assertEqual(size, len(raw.encode("utf-8")))

            # Deep nesting exceeds max_depth even on tiny strings
            deep = "[" * 66 + "1" + "]" * 66
            with self.assertRaises(ContentIntegrityError):
                decode_value(conn, deep, max_depth=64)

            # Wide-but-shallow JSON triggers _check_json_depth fallback and succeeds
            wide = json.dumps([{"k": i} for i in range(100)], separators=(",", ":"))
            self.assertEqual(len(decode_value(conn, wide, max_depth=8)), 100)

            # Wide-and-deep JSON exceeding max_depth is rejected by _check_json_depth
            too_deep = json.dumps([{"a": {"b": {"c": 1}}} for _ in range(10)], separators=(",", ":"))
            with self.assertRaises(ContentIntegrityError):
                decode_value(conn, too_deep, max_depth=3)

            # Lone surrogate escape falls back to _legacy_measure and is rejected
            with self.assertRaises(ContentIntegrityError):
                decode_value(conn, '"\\ud800"')
        finally:
            conn.close()

    def test_projection_stream_chunked_large_list_default_budget_and_digest_check(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "proj.sqlite3"
            with Orchestrator.open_sqlite(
                db, {"echo": _echo}, isolation_mode="thread", max_application_state_bytes=None
            ) as orch:
                orch.create_run("r1", command_id="c0")
                payload = [0] * 30_000
                orch.apply_operations(
                    "r1",
                    command_id="c1",
                    expected_revision=0,
                    operations=[],
                    application_state=payload,
                )
                chunks = list(iter_application_projection(orch, "r1", expected_revision=1))
                self.assertEqual(json.loads("".join(chunks)), payload)

                # Tampering with an object body must fail digest verification during streaming
                with closing(sqlite3.connect(db)) as raw_conn, raw_conn:
                    digest_val, encoded = raw_conn.execute(
                        "SELECT digest, encoded FROM sdk_content_objects LIMIT 1"
                    ).fetchone()
                    tampered = encoded.replace("0", "1", 1) if "0" in encoded else encoded + " "
                    raw_conn.execute(
                        "UPDATE sdk_content_objects SET encoded=? WHERE digest=?",
                        (tampered, digest_val),
                    )
                with self.assertRaises(Exception):
                    list(iter_application_projection(orch, "r1", expected_revision=1))

    def test_apply_operations_lazy_load_matches_replay_and_preserves_history(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "lazy.sqlite3"
            with Orchestrator.open_sqlite(db, {"echo": _echo}, isolation_mode="thread") as orch:
                orch.create_run("r1", command_id="c0", input={"in": [1, 2, 3]}, definition={"v": 1})
                cmd1 = orch.runtime.command(
                    "echo",
                    execution_id="ex-1",
                    idempotency_key="ik-1",
                    correlation_id="r1",
                    causation_id=None,
                    payload={"data": list(range(500))},
                    timeout_seconds=10,
                    retry_policy=RetryPolicy(max_attempts=1),
                )
                cmd2 = orch.runtime.command(
                    "echo",
                    execution_id="ex-2",
                    idempotency_key="ik-2",
                    correlation_id="r1",
                    causation_id=None,
                    payload={"data": list(range(500))},
                    timeout_seconds=10,
                    retry_policy=RetryPolicy(max_attempts=1),
                )
                s1 = orch.apply_operations(
                    "r1",
                    command_id="c1",
                    expected_revision=0,
                    operations=[
                        {"kind": "add_task", "task_id": "t1", "command": cmd1.to_dict()},
                        {"kind": "add_task", "task_id": "t2", "command": cmd2.to_dict(), "dependencies": ["t1"]},
                    ],
                    application_state={"step": 1, "pad": "a" * 5000},
                )
                # Replace application_state with operations=[] (skips old app state decode & task decode in tx)
                s2 = orch.apply_operations(
                    "r1",
                    command_id="c2",
                    expected_revision=s1["revision"],
                    operations=[],
                    application_state={"step": 2},
                )
                self.assertEqual(s2, orch.get_run("r1"))
                self.assertEqual(
                    s2,
                    orch.apply_operations(
                        "r1",
                        command_id="c2",
                        expected_revision=s1["revision"],
                        operations=[],
                        application_state={"step": 2},
                    ),
                )
                # Cancel t1, add new_attempt (creating historical attempt 0), dispatch attempt 1
                s3 = orch.apply_operations(
                    "r1",
                    command_id="c3",
                    expected_revision=s2["revision"],
                    operations=[{"kind": "cancel", "task_id": "t1", "reason": "redo"}],
                )
                cmd1b = orch.runtime.command(
                    "echo",
                    execution_id="ex-1b",
                    idempotency_key="ik-1b",
                    correlation_id="r1",
                    causation_id=None,
                    payload={"retry": True},
                    timeout_seconds=10,
                    retry_policy=RetryPolicy(max_attempts=1),
                )
                s4 = orch.apply_operations(
                    "r1",
                    command_id="c4",
                    expected_revision=s3["revision"],
                    operations=[{"kind": "new_attempt", "task_id": "t1", "command": cmd1b.to_dict()}],
                )
                self.assertEqual(len(s4["tasks"]["t1"]["attempts"]), 2)
                self.assertEqual(s4, orch.get_run("r1"))

    def test_runtime_host_maybe_idle_prune_returns_early_when_active_or_recent(self) -> None:
        calls = []

        class StubBridge:
            def _idle_prune_status(self, **kwargs):
                calls.append(kwargs)
                return 0, True

        host = RuntimeHost.__new__(RuntimeHost)
        host._lock = threading.Lock()
        host.idle_prune_min_age_seconds = 5.0
        host.idle_prune_batch_limit = 64
        host._idle_prune_dirty = True
        host._last_activity_mono = time.monotonic()
        host._futures = {object(): object()}
        host.bridge = StubBridge()

        # Active future -> returns early
        host._maybe_idle_prune()
        self.assertEqual(calls, [])

        # No active future, but age < min_age -> returns early
        host._futures = {}
        host._last_activity_mono = time.monotonic()
        host._maybe_idle_prune()
        self.assertEqual(calls, [])

        # Age >= min_age -> executes bridge prune and clears dirty flag
        host._last_activity_mono = time.monotonic() - 10.0
        host._maybe_idle_prune()
        self.assertEqual(len(calls), 1)
        self.assertFalse(host._idle_prune_dirty)

    def test_prune_idle_more_than_8_runs_no_starvation_and_single_content_scan(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "starve.sqlite3"
            policy = RetentionPolicy.sliding_window(
                history_revisions=1,
                decision_events=1,
                command_receipts=1,
                observation_events=1,
            )
            with Orchestrator.open_sqlite(
                db, {"echo": _echo}, isolation_mode="thread", retention_policy=policy
            ) as orch:
                # Runs r01..r08 have 0 stale revisions; r09..r12 each have 4 updates with big blobs
                for i in range(1, 13):
                    rid = f"r{i:02d}"
                    orch.create_run(rid, command_id="create")
                    if i >= 9:
                        for step in range(4):
                            orch.apply_operations(
                                rid,
                                command_id=f"s{step}",
                                expected_revision=step,
                                operations=[],
                                application_state={"step": step, "pad": f"{rid}-{step}-" + ("z" * 5000)},
                            )

                scan_calls = []
                import dispatcher_sdk.retention as ret_mod
                orig_scan = ret_mod._scan_content_reachability

                def tracked_scan(*args, **kwargs):
                    scan_calls.append(1)
                    return orig_scan(*args, **kwargs)

                with patch.object(ret_mod, "_scan_content_reachability", side_effect=tracked_scan):
                    # First sweep visits r01..r08 (0 deleted, but has_more -> all_clean MUST be False!)
                    deleted1, clean1 = orch._prune_idle_with_status(min_age_seconds=0.0)
                    self.assertFalse(clean1)
                    self.assertLessEqual(len(scan_calls), 1)

                    # Second sweep visits r09..r12 and prunes them with at most 1 global content scan!
                    scan_calls.clear()
                    deleted2, clean2 = orch._prune_idle_with_status(min_age_seconds=0.0)
                    self.assertGreater(deleted2, 0)
                    self.assertFalse(clean2)
                    self.assertEqual(len(scan_calls), 1)

                # Verify r09..r12 history/revisions were actually pruned
                with closing(sqlite3.connect(db)) as conn:
                    for i in range(9, 13):
                        rid = f"r{i:02d}"
                        revs = conn.execute(
                            "SELECT COUNT(*) FROM sdk_run_revisions WHERE run_id=?", (rid,)
                        ).fetchone()[0]
                        self.assertLessEqual(revs, 2, f"{rid} still had {revs} revisions")

    def test_kernel_v20_indexes_and_explicit_v19_to_v20_upgrade(self) -> None:
        self.assertEqual(KERNEL_STORAGE_SCHEMA_VERSION, 20)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            v19_path = root / "v19.sqlite3"
            v20_path = root / "v20.sqlite3"
            with closing(sqlite3.connect(v19_path)) as db:
                db.executescript(KERNEL_SCHEMA_V19)
                db.execute(
                    "INSERT INTO kernel_executions(execution_id,idempotency_key,registry_revision,"
                    "command_json,state,attempt,redelivery_count,next_attempt_at,fence,"
                    "revision,created_at,updated_at) VALUES"
                    "('ex-1','ik-1','reg','{}','queued',0,0,1,0,1,1,1)"
                )
                db.commit()

            with maintenance_lease(v19_path, "tests", "v19-to-v20") as lease:
                report = upgrade_storage(v19_path, v20_path, lease=lease)
            self.assertEqual((report["source_version"], report["target_version"]), (19, 20))

            with closing(sqlite3.connect(v20_path)) as db:
                indexes = {
                    r[0]
                    for r in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'kernel_%'"
                    )
                }
                self.assertTrue(KERNEL_V20_INDEXES <= indexes)
                plan = " ".join(
                    str(row[3])
                    for row in db.execute(
                        "EXPLAIN QUERY PLAN SELECT token FROM kernel_budget_sample_receipts WHERE execution_id='ex-1'"
                    )
                )
                self.assertIn("kernel_budget_sample_receipts_execution", plan)
                self.assertEqual(
                    db.execute("SELECT execution_id FROM kernel_executions").fetchall(),
                    [("ex-1",)],
                )

            with SQLiteKernel(v20_path):
                pass

    def test_agent_store_v2_indexes_v1_refusal_and_explicit_upgrade(self) -> None:
        self.assertEqual(AGENT_SCHEMA_VERSION, 2)
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "state"
            state_dir.mkdir(mode=0o700)
            db_path = state_dir / "control.sqlite3"

            # Create a fresh v2 store and check indexes + query plans
            store = AgentStore(db_path)
            with store.transaction(_read_only=True) as db:
                self.assertEqual(
                    [tuple(r) for r in db.execute("SELECT version FROM agent_schema").fetchall()],
                    [(2,)],
                )
                indexes = {
                    r[0]
                    for r in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'agent_%'"
                    )
                }
                self.assertTrue(_AGENT_V2_INDEX_NAMES <= indexes)
                diag_plan = " ".join(
                    str(r[3])
                    for r in db.execute(
                        "EXPLAIN QUERY PLAN SELECT detail FROM agent_diagnostics WHERE invocation_id='inv-1' ORDER BY created"
                    )
                )
                self.assertIn("agent_diagnostics_invocation_created", diag_plan)
            store.close()

            # Downgrade DB to schema v1 (version=1, drop v2 indexes)
            with closing(sqlite3.connect(db_path)) as raw, raw:
                for idx in sorted(_AGENT_V2_INDEX_NAMES):
                    raw.execute(f"DROP INDEX IF EXISTS {idx}")
                raw.execute("UPDATE agent_schema SET version=1")
                raw.execute("INSERT INTO agent_configs VALUES('cfg-1','{}',1.0)")

            # Opening un-upgraded v1 store must fail cleanly
            with self.assertRaisesRegex(ValueError, "explicit upgrade required"):
                AgentStore(db_path)

            # Explicit upgrade_agent_store upgrades 1 -> 2 atomically preserving data
            res = upgrade_agent_store(state_dir, from_version=1)
            self.assertEqual(res["from_version"], 1)
            self.assertEqual(res["version"], 2)
            self.assertEqual(res["indexes_created"], len(_AGENT_V2_INDEX_NAMES))

            # Upgraded store opens cleanly and preserves rows
            upgraded = AgentStore(db_path)
            try:
                with upgraded.transaction(_read_only=True) as db:
                    self.assertEqual(
                        [tuple(r) for r in db.execute("SELECT version FROM agent_schema").fetchall()],
                        [(2,)],
                    )
                    self.assertEqual(
                        [tuple(r) for r in db.execute("SELECT version FROM agent_configs").fetchall()],
                        [("cfg-1",)],
                    )
            finally:
                upgraded.close()

            # Dropping a required v2 index while version=2 must be refused on open
            with closing(sqlite3.connect(db_path)) as raw, raw:
                raw.execute("DROP INDEX agent_diagnostics_invocation_created")
            with self.assertRaisesRegex(ValueError, "incomplete agent control schema v2 indexes"):
                AgentStore(db_path)

    def test_batch_read_transaction_honors_caller_deadline_and_shares_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = AgentStore(Path(tmp) / "batch.sqlite3")
            try:
                # Expired caller deadline raises immediately on entry
                with store._caller_control_deadline(time.monotonic() - 1.0):
                    with self.assertRaises(_CallerStoreDeadlineExpired):
                        with store._batch_read_transaction():
                            pass

                # Active caller deadline shares ONE reader BEGIN across multiple read transactions
                begins = [0]
                orig_reader = store._pool.reader
                from contextlib import contextmanager

                @contextmanager
                def counting_reader(*args, **kwargs):
                    with orig_reader(*args, **kwargs) as conn:
                        conn.set_trace_callback(
                            lambda sql: begins.__setitem__(0, begins[0] + (1 if sql.strip() == "BEGIN" else 0))
                        )
                        try:
                            yield conn
                        finally:
                            conn.set_trace_callback(None)

                store._pool.reader = counting_reader
                with store._caller_control_deadline(time.monotonic() + 5.0):
                    with store._batch_read_transaction():
                        store.pending()
                        store.open_plans()
                        store.pending()
                self.assertEqual(begins[0], 1)
            finally:
                store.close()

    def test_invocation_wait_skips_diagnostics_on_pending_and_includes_on_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            class Adapter:
                def execute(self, request, context):
                    context.charge_turn()
                    if request.input == "slow-ok":
                        time.sleep(0.25)
                        return RuntimeResult("ok", None)
                    raise RuntimeError("boom")

            spec = ApplicationSpec({"worker": {"runtime": {"model": "test/model"}}})
            with AgentApp(spec, state_dir=tmp, adapter=Adapter()) as app:
                diag_calls = []
                orig_diag = app.store.diagnostics

                def spy_diag(inv_id):
                    diag_calls.append(inv_id)
                    return orig_diag(inv_id)

                app.store.diagnostics = spy_diag
                inv_ok = app.invoke("worker", "slow-ok", request_id="ok-1")
                self.assertEqual(inv_ok.wait(timeout=15), "ok")
                self.assertEqual(diag_calls, [], "pending/succeeded Invocation.wait() must not query diagnostics")

                inv_fail = app.invoke("worker", "fail-1", request_id="fail-1")
                with self.assertRaises(AgentExecutionError) as ctx:
                    inv_fail.wait(timeout=15)
                self.assertEqual(diag_calls, [inv_fail.invocation_id])
                self.assertIn("diagnostics", ctx.exception.snapshot)


if __name__ == "__main__":
    unittest.main()
