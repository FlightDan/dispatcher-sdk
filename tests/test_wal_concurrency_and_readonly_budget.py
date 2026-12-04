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
from dispatcher_sdk.durability import configure_sqlite_connection, validate_durability
from dispatcher_sdk.execution_kernel import (
    ExecutionCommandV2,
    InProcessRuntime,
    RetryPolicy,
    SQLiteKernel,
)


class WALConcurrencyAndReadonlyBudgetTests(unittest.TestCase):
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
