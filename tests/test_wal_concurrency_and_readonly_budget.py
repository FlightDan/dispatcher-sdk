from __future__ import annotations

from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.application import _InvocationContext
from dispatcher_sdk.agents.store import AgentStore
from dispatcher_sdk.application_budget import ApplicationBudget
from dispatcher_sdk.durability import configure_sqlite_connection, validate_durability
from dispatcher_sdk.execution_kernel import (
    ExecutionCommandV2,
    InProcessRuntime,
    RetryPolicy,
    RuntimeHost,
    SQLiteKernel,
)
from dispatcher_sdk.orchestrator import Orchestrator


class WALConcurrencyAndReadonlyBudgetTests(unittest.TestCase):
    def test_g1_1_true_wal_concurrent_readers_under_writer_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            kernel_path = Path(directory) / "kernel.sqlite3"
            orch_path = Path(directory) / "orchestrator.sqlite3"
            agent_path = Path(directory) / "control.sqlite3"
            budget_path = Path(directory) / "budget.sqlite3"

            kernel = SQLiteKernel(kernel_path)
            cmd = ExecutionCommandV2(
                execution_id="exec-wal-1",
                idempotency_key="idem-wal-1",
                handler_id="h",
                handler_contract_version=1,
                registry_revision="rev-1",
                payload={"x": 1},
                timeout_seconds=10.0,
                retry_policy=RetryPolicy(max_attempts=1),
                correlation_id="corr-wal-1",
                causation_id="cause-wal-1",
            )
            kernel.submit(cmd)
            lease = kernel.claim_and_start("w1")
            assert lease is not None

            orch = Orchestrator(orch_path, kernel)
            orch.create_run("run-1", command_id="cmd-1", input={"ok": True})
            agent_store = AgentStore(agent_path)
            cfg_ver = agent_store.config({"agent": "a"})
            req = agent_store.accept(
                "req-1", "a", cfg_ver, {"budget": {"seconds": 30}}, {"k": 1}, "p"
            )
            budget = ApplicationBudget(budget_path)
            budget.create("run-1", "a", "model_turns", allowance=10, deadline=time.time() + 60)

            try:
                warm_barrier = threading.Barrier(9)

                def reader_pass(*, record_ops: bool = False):
                    calls = (
                        kernel.current_time,
                        lambda: self.assertEqual(kernel.get("exec-wal-1").execution_id, "exec-wal-1"),
                        lambda: self.assertIsNone(kernel.claim_outbox("reader-owner", lease_seconds=5.0)),
                        lambda: self.assertEqual(kernel._verify_active_lease_readonly(lease).execution_id, "exec-wal-1"),
                        lambda: orch.get_run("run-1"),
                        agent_store.pending,
                        lambda: agent_store.get(req["invocation_id"]),
                        lambda: agent_store.is_cancel_requested(req["invocation_id"]),
                        lambda: budget.inspect("run-1", "a", "model_turns"),
                    )
                    if not record_ops:
                        for fn in calls:
                            fn()
                        return
                    for fn in calls:
                        op_t0 = time.monotonic()
                        fn()
                        per_op_ms.append((time.monotonic() - op_t0) * 1000.0)

                latencies_ms: list[float] = []
                per_op_ms: list[float] = []
                errors: list[BaseException] = []
                holding = threading.Event()
                release = threading.Event()
                barrier = threading.Barrier(8)

                def hold_writer():
                    with kernel._lock:
                        kernel._connection.execute("BEGIN IMMEDIATE")
                        holding.set()
                        release.wait(timeout=5.0)
                        if kernel._connection.in_transaction:
                            kernel._connection.rollback()

                def reader_worker(idx: int):
                    try:
                        # Warm thread-local read-only WAL connections before measuring
                        # steady-state concurrency under a held write transaction.
                        reader_pass(record_ops=False)
                        warm_barrier.wait(timeout=5.0)
                        self.assertTrue(holding.wait(timeout=5.0))
                        barrier.wait(timeout=5.0)
                        t0 = time.monotonic()
                        reader_pass(record_ops=True)
                        latencies_ms.append((time.monotonic() - t0) * 1000.0)
                    except BaseException as exc:
                        errors.append(exc)

                threads = [threading.Thread(target=reader_worker, args=(i,)) for i in range(8)]
                for t in threads:
                    t.start()
                warm_barrier.wait(timeout=5.0)
                writer_thread = threading.Thread(target=hold_writer, daemon=True)
                writer_thread.start()
                self.assertTrue(holding.wait(timeout=5.0))
                for t in threads:
                    t.join(timeout=5.0)

                release.set()
                writer_thread.join(timeout=2.0)

                self.assertEqual(errors, [])
                self.assertEqual(len(latencies_ms), 8)
                sorted_ops = sorted(per_op_ms)
                p50_op_ms = sorted_ops[len(sorted_ops) // 2]
                p95_op_ms = sorted_ops[min(len(sorted_ops) - 1, int(len(sorted_ops) * 0.95))]
                self.assertLess(p50_op_ms, 50.0)
                self.assertLess(p95_op_ms, 150.0)
                self.assertLess(max(per_op_ms), 400.0)
                self.assertLess(max(latencies_ms), 600.0)
                with agent_store.transaction(_read_only=True) as db:
                    mode = db.execute("PRAGMA journal_mode").fetchone()[0]
                    self.assertEqual(str(mode).lower(), "wal")
            finally:
                budget.close()
                agent_store.close()
                orch.close()
                kernel.close()

    def test_g1_2_budget_property_and_cancelled_zero_write_tx(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "kernel.sqlite3"
            store = AgentStore(Path(directory) / "control.sqlite3")
            cfg_ver = store.config({"agent": "a"})
            req = store.accept("req-ro", "a", cfg_ver, {"budget": {"seconds": 30}}, {}, "hi")

            fake_app = types.SimpleNamespace(
                _closing=threading.Event(),
                store=store,
            )

            observed = {}

            def handler(payload, ctx):
                # Record baseline after handler entry confirmation completes.
                with ctx._kernel._readonly_connection(None) as ro:
                    receipts_before = ro.execute(
                        "SELECT COUNT(*) FROM kernel_budget_sample_receipts"
                    ).fetchone()[0]
                    clock_before = ro.execute(
                        "SELECT watermark, event_sequence FROM kernel_clock WHERE singleton=1"
                    ).fetchone()
                    clock_tuple_before = (clock_before[0], clock_before[1])

                inv_ctx = _InvocationContext(fake_app, req, ctx)
                for _ in range(100):
                    b = ctx.budget
                    self.assertEqual(b.clock_status, "trusted")
                    self.assertFalse(inv_ctx.cancelled())

                with ctx._kernel._readonly_connection(None) as ro:
                    receipts_after = ro.execute(
                        "SELECT COUNT(*) FROM kernel_budget_sample_receipts"
                    ).fetchone()[0]
                    clock_after = ro.execute(
                        "SELECT watermark, event_sequence FROM kernel_clock WHERE singleton=1"
                    ).fetchone()
                    clock_tuple_after = (clock_after[0], clock_after[1])

                observed["receipt_delta"] = receipts_after - receipts_before
                observed["clock_delta"] = (
                    clock_tuple_after[0] - clock_tuple_before[0],
                    clock_tuple_after[1] - clock_tuple_before[1],
                )
                return {"done": True}

            handler.__execution_kernel_revision__ = "g1-test-v1"
            runtime = InProcessRuntime(str(db_path), {"ro_budget": handler}, isolation_mode="thread")
            try:
                cmd = ExecutionCommandV2(
                    execution_id="exec-ro-1",
                    idempotency_key="idem-ro-1",
                    handler_id="ro_budget",
                    handler_contract_version=1,
                    registry_revision=runtime.registry_revision,
                    payload={},
                    timeout_seconds=10.0,
                    retry_policy=RetryPolicy(max_attempts=1),
                    correlation_id="corr-ro-1",
                    causation_id="cause-ro-1",
                )
                runtime.kernel.submit(cmd)
                snap = runtime.run_once(execution_id="exec-ro-1")
                self.assertEqual(snap.state, "succeeded")
                self.assertEqual(observed["receipt_delta"], 0)
                self.assertEqual(observed["clock_delta"], (0.0, 0))
            finally:
                store.close()
                runtime.close()

    def test_g1_3_empty_queue_single_probe_adaptive_backoff_and_fast_wake(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "kernel.sqlite3"
            entered = threading.Event()
            release_long = threading.Event()
            second_entered = threading.Event()
            second_entered_at: list[float] = []

            def long_handler(payload, ctx):
                entered.set()
                release_long.wait(timeout=3.0)
                return {"ok": "long"}

            def fast_handler(payload, ctx):
                second_entered_at.append(time.monotonic())
                second_entered.set()
                return {"ok": "fast"}

            long_handler.__execution_kernel_revision__ = "g1-test-v1"
            fast_handler.__execution_kernel_revision__ = "g1-test-v1"
            runtime = InProcessRuntime(
                str(db_path),
                {"long": long_handler, "fast": fast_handler},
                isolation_mode="thread",
                max_thread_workers=8,
                durability="tiered",
            )

            empty_probes = 0
            counting = False
            wake_watch = False
            claim_woken_at: list[float] = []
            orig_claim = runtime.kernel.claim_and_start

            def counted_claim(*args, **kwargs):
                nonlocal empty_probes
                if wake_watch:
                    claim_woken_at.append(time.monotonic())
                res = orig_claim(*args, **kwargs)
                if counting and res is None:
                    empty_probes += 1
                return res

            class NoopBridge:
                def pump(self, *, limit=100):
                    return types.SimpleNamespace(dispatch_deliveries=0)

                def sweep(self, *, limit=100):
                    return types.SimpleNamespace(dispatch_deliveries=0)

            host = RuntimeHost(
                runtime,
                NoopBridge(),
                worker_count=8,
                pump_interval=0.05,
                sweep_interval=1.0,
            )
            host.start()
            try:
                runtime.kernel.submit(
                    ExecutionCommandV2(
                        execution_id="exec-long-1",
                        idempotency_key="idem-long-1",
                        handler_id="long",
                        handler_contract_version=1,
                        registry_revision=runtime.registry_revision,
                        payload={},
                        timeout_seconds=10.0,
                        retry_policy=RetryPolicy(max_attempts=1),
                        correlation_id="corr-long-1",
                        causation_id="cause-long-1",
                    )
                )
                host.wake()
                self.assertTrue(entered.wait(timeout=2.0))
                time.sleep(0.1)  # allow initial burst to settle into empty state
                runtime.kernel.claim_and_start = counted_claim
                counting = True
                time.sleep(1.0)
                counting = False
                self.assertLessEqual(empty_probes, 5)

                runtime.kernel.submit(
                    ExecutionCommandV2(
                        execution_id="exec-fast-1",
                        idempotency_key="idem-fast-1",
                        handler_id="fast",
                        handler_contract_version=1,
                        registry_revision=runtime.registry_revision,
                        payload={},
                        timeout_seconds=10.0,
                        retry_policy=RetryPolicy(max_attempts=1),
                        correlation_id="corr-fast-1",
                        causation_id="cause-fast-1",
                    )
                )
                t_wake = time.monotonic()
                wake_watch = True
                host.wake()
                self.assertTrue(second_entered.wait(timeout=8.0 if os.name == "nt" else 2.0))
                self.assertLess((claim_woken_at[0] - t_wake) * 1000.0, 1500.0 if os.name == "nt" else 200.0)
                self.assertLess((second_entered_at[0] - t_wake) * 1000.0, 5000.0 if os.name == "nt" else 450.0)
            finally:
                release_long.set()
                host.stop(timeout=5.0)

    def test_g1_4_control_admission_timeout_requeue_without_retry_penalty(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "kernel.sqlite3"
            calls = 0

            def my_handler(payload, ctx):
                nonlocal calls
                calls += 1
                return {"calls": calls, "attempt": ctx.lease.attempt}

            my_handler.__execution_kernel_revision__ = "g1-test-v1"
            runtime = InProcessRuntime(
                str(db_path),
                {"redeliver": my_handler},
                isolation_mode="thread",
                max_control_redeliveries=3,
            )
            try:
                cmd = ExecutionCommandV2(
                    execution_id="exec-redeliver-1",
                    idempotency_key="idem-redeliver-1",
                    handler_id="redeliver",
                    handler_contract_version=1,
                    registry_revision=runtime.registry_revision,
                    payload={},
                    timeout_seconds=10.0,
                    retry_policy=RetryPolicy(max_attempts=1, initial_backoff_seconds=0.01),
                    correlation_id="corr-redeliver-1",
                    causation_id="cause-redeliver-1",
                )
                runtime.kernel.submit(cmd)

                orig_prepare = runtime._prepare_handler_admission
                forced_count = 0

                def contention_twice(lease):
                    nonlocal forced_count
                    if forced_count < 2:
                        forced_count += 1
                        return None, {
                            "kind": "error",
                            "code": "entry_admission_timeout",
                            "message": "simulated contention before handler entry",
                            "retryable": False,
                            "control_error": True,
                            "_sdk_not_invoked": True,
                            "details": {"phase": "entry_admission"},
                            "effect_ids": [],
                        }, time.monotonic() + 1.0
                    return orig_prepare(lease)

                with patch.object(runtime, "_prepare_handler_admission", side_effect=contention_twice):
                    first = runtime.run_once(execution_id="exec-redeliver-1")
                    self.assertEqual(first.state, "queued")
                    self.assertEqual(first.attempt, 1)
                    self.assertEqual(first.fence, 1)
                    self.assertEqual(first.redelivery_count, 1)
                    self.assertEqual(calls, 0)

                    time.sleep(0.03)
                    redelivery_deadline = time.monotonic() + 0.5
                    second_redelivery = runtime.run_once(execution_id="exec-redeliver-1")
                    while second_redelivery is None and time.monotonic() < redelivery_deadline:
                        time.sleep(0.01)
                        second_redelivery = runtime.run_once(execution_id="exec-redeliver-1")
                    self.assertIsNotNone(second_redelivery)
                    self.assertEqual(second_redelivery.state, "queued")
                    self.assertEqual(second_redelivery.attempt, 1)
                    self.assertEqual(second_redelivery.fence, 2)
                    self.assertEqual(second_redelivery.redelivery_count, 2)
                    self.assertEqual(calls, 0)

                time.sleep(0.06)
                second_deadline = time.monotonic() + 0.5
                second = runtime.run_once(execution_id="exec-redeliver-1")
                while second is None and time.monotonic() < second_deadline:
                    time.sleep(0.01)
                    second = runtime.run_once(execution_id="exec-redeliver-1")
                self.assertIsNotNone(second)
                self.assertEqual(second.state, "succeeded")
                self.assertEqual(second.attempt, 1)
                self.assertEqual(second.fence, 3)
                self.assertEqual(second.redelivery_count, 2)
                self.assertEqual(second.result.value, {"calls": 1, "attempt": 1})
                events = runtime.kernel.events("exec-redeliver-1")
                self.assertTrue(any(e["event_type"] == "control_redelivery_scheduled" for e in events))
            finally:
                runtime.close()

    def test_tiered_durability_profile(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tiered.sqlite3"
            self.assertEqual(validate_durability("tiered"), "tiered")
            with closing(sqlite3.connect(path)) as conn:
                configure_sqlite_connection(conn, path, durability="tiered")
                self.assertEqual(conn.execute("PRAGMA synchronous").fetchone()[0], 1)
                self.assertEqual(str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower(), "wal")
            with SQLiteKernel(path, durability="tiered") as k:
                with k._internal_maintenance_access():
                    self.assertEqual(k._connection.execute("PRAGMA synchronous").fetchone()[0], 1)
                with self.assertRaises(sqlite3.DatabaseError):
                    k._connection.execute("PRAGMA synchronous = OFF")


if __name__ == "__main__":
    unittest.main()
