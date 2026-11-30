"""Pit-of-Success guardrails: 64 KiB application_state, live upgrade_run, handler-v1:, additive AgentApp, .sdk-workspace-id."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

from dispatcher_sdk import DeploymentMismatchError, Dispatcher
from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.agents.application import UnsupportedAgentConfiguration
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.task_instances import workspace_binding_matches
from dispatcher_sdk.execution_kernel import (
    RegistryRevisionMismatchError,
    Runtime,
    SQLiteKernel,
    handler_revision,
)
from dispatcher_sdk.orchestrator import OrchestrationError, Orchestrator
from dispatcher_sdk.orchestrator.contracts import (
    MAX_APPLICATION_STATE_BYTES,
    ApplicationStateTooLargeError,
    CommandConflict,
    CommandReceiptExpired,
    RevisionConflict,
    canonical,
)
from dispatcher_sdk.orchestrator.host import OrchestratorHost


def _keep_v1(payload, context):
    return {"kept": payload["v"]}


def _other_v1(payload, context):
    return {"other": 1}


def _other_v2(payload, context):
    return {"other": 2}


def _extra_v1(payload, context):
    return {"extra": True}


def _keep_v2(payload, context):
    return {"kept": payload["v"] + 1}


def _managed_step_a_v1(payload, context):
    return {"a": payload.get("v", 1)}


def _managed_step_b_v1(payload, context):
    return {"b": "v1", "payload": payload}


def _managed_step_b_v2(payload, context):
    return {"b": "v2", "payload": payload}


def _managed_queued_v1(payload, context):
    return {"q": "v1", "payload": payload}


def _managed_queued_v2(payload, context):
    return {"q": "v2", "payload": payload}


class PitOfSuccessGuardrailsTests(unittest.TestCase):
    def _require_loopback(self):
        try:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
        except OSError as exc:
            self.skipTest(f"loopback unavailable: {exc}")

    def test_application_state_64kib_guardrail_and_historical_compat(self):
        self.assertEqual(MAX_APPLICATION_STATE_BYTES, 65_536)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "orch.sqlite3"
            # Seed historical >64 KiB application_state using explicit None override.
            legacy_kernel = SQLiteKernel(db_path)
            legacy_sdk = Orchestrator(db_path, legacy_kernel, max_application_state_bytes=None)
            try:
                legacy_sdk.create_run("hist-run", command_id="create")
                big_state = {
                    "cursor": "page-9",
                    "big_alpha": "a" * 30_000,
                    "big_beta": "b" * 25_000,
                    "big_gamma": "c" * 20_000,
                    "tiny_delta": "d" * 100,
                }
                hist_snap = legacy_sdk.apply_operations(
                    "hist-run",
                    command_id="legacy-big",
                    expected_revision=0,
                    operations=[],
                    application_state=big_state,
                )
                self.assertEqual(hist_snap["application_state"], big_state)
            finally:
                legacy_sdk.close()
                legacy_kernel.close()

            # Reopen with default 64 KiB enforcement: historical reads, replays,
            # and operations not rewriting application_state all continue working.
            def ok_handler(payload, context):
                return payload

            sdk = Orchestrator.open_sqlite(db_path, {"ok": ok_handler})
            try:
                self.assertEqual(sdk.get_run("hist-run")["application_state"], big_state)
                self.assertEqual(sdk.get_run_at("hist-run", 1)["application_state"], big_state)
                self.assertEqual(
                    sdk.get_command_receipt("hist-run", "legacy-big")["application_state"],
                    big_state,
                )
                events = sdk.read_events("hist-run", limit=20)
                self.assertEqual(events[-1]["payload"]["application_state"], big_state)
                self.assertEqual(sdk.observe("hist-run", subscription="sub")["events"], events)

                # Historical replay with identical >64 KiB application_state must succeed.
                replayed = sdk.apply_operations(
                    "hist-run",
                    command_id="legacy-big",
                    expected_revision=0,
                    operations=[],
                    application_state=big_state,
                )
                self.assertEqual(replayed, hist_snap)

                # Acknowledging events works cleanly (regression check).
                acked = sdk.acknowledge_events(
                    "hist-run",
                    command_id="ack-1",
                    expected_revision=1,
                    subscription="sub",
                    expected_cursor=0,
                    advance_to=events[-1]["sequence"],
                )
                self.assertEqual(acked["application_state"], big_state)

                # Operations without application_state succeed on historical >64 KiB runs.
                with_wait = sdk.apply_operations(
                    "hist-run",
                    command_id="add-wait",
                    expected_revision=1,
                    operations=[{"kind": "wait", "wait_id": "w1"}],
                )
                self.assertEqual(with_wait["application_state"], big_state)
                self.assertEqual(with_wait["waits"]["w1"]["state"], "open")

                # Exact 65,536 byte boundary succeeds.
                overhead = len(canonical({"exact": ""}).encode("utf-8"))
                exact_state = {"exact": "x" * (65_536 - overhead)}
                self.assertEqual(len(canonical(exact_state).encode("utf-8")), 65_536)
                sdk.apply_operations(
                    "hist-run",
                    command_id="exact-64k",
                    expected_revision=2,
                    operations=[],
                    application_state=exact_state,
                )

                # 65,537 bytes fails with ApplicationStateTooLargeError and Top-3 keys + guidance.
                too_big = {
                    "tiny_fourth": "z" * 50,
                    "top_two": "2" * 25_000,
                    "top_one": "1" * 35_000,
                    "top_three": "3" * 10_000,
                }
                with self.assertRaises(ApplicationStateTooLargeError) as caught:
                    sdk.apply_operations(
                        "hist-run",
                        command_id="too-big-1",
                        expected_revision=3,
                        operations=[],
                        application_state=too_big,
                    )
                err = caught.exception
                self.assertIsInstance(err, OrchestrationError)
                self.assertEqual(err.max_bytes, 65_536)
                self.assertGreater(err.actual_bytes, 65_536)
                self.assertEqual([k for k, _ in err.top_keys], ["top_one", "top_two", "top_three"])
                msg = str(err)
                self.assertIn(str(err.actual_bytes), msg)
                self.assertIn("65536", msg)
                self.assertIn("top_one=", msg)
                self.assertIn("top_two=", msg)
                self.assertIn("top_three=", msg)
                self.assertNotIn("tiny_fourth=", msg)
                self.assertIn("Task payloads/results", msg)
                self.assertIn("ArtifactRef/external artifacts", msg)
                self.assertIn("Wait/Signal", msg)

                # Non-dict oversized application_state also raises cleanly.
                with self.assertRaises(ApplicationStateTooLargeError) as scalar_err:
                    sdk.apply_operations(
                        "hist-run",
                        command_id="too-big-scalar",
                        expected_revision=3,
                        operations=[],
                        application_state="s" * 70_000,
                    )
                self.assertEqual(scalar_err.exception.top_keys, ())
            finally:
                sdk.close()

            # Dispatcher forwards max_application_state_bytes=None override cleanly.
            with Dispatcher(
                root / "disp.sqlite3",
                {"ok": ok_handler},
                isolation_mode="thread",
                max_application_state_bytes=None,
            ) as disp:
                disp.orchestrator.create_run("disp-big", command_id="create")
                snap = disp.orchestrator.apply_operations(
                    "disp-big",
                    command_id="big",
                    expected_revision=0,
                    operations=[],
                    application_state={"blob": "q" * 70_000},
                )
                self.assertEqual(len(snap["application_state"]["blob"]), 70_000)

    def test_apply_managed_operations_enforces_64kib_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            class _Kernel:
                def kernel_store_identity(self):
                    return "k-1"

                def get_run_control(self, run_id):
                    return {"state": "active", "generation": 1, "control_epoch": 4}

            lease = {}
            sdk = Orchestrator(
                Path(tmp) / "managed.sqlite3",
                _Kernel(),
                clock=lambda: 100.0,
                control_verifier=lambda _: {"principal": "host", "permissions": [("run", "apply_operations")]},
                control_lease_verifier=lambda _: dict(lease),
            )
            try:
                sdk.create_run("run", command_id="create")
                with sdk._transaction() as db:
                    state = sdk._load(db, "run")
                    state["generation"] = 1
                    state["revision"] = 1
                    sdk._save(db, state)
                    orch, incarnation = db.execute("SELECT store_id,incarnation FROM sdk_storage_identity").fetchone()
                    expected = {
                        "operation_id": "resume",
                        "run_id": "run",
                        "kernel_store_id": "k-1",
                        "orchestrator_store_id": orch,
                        "orchestrator_incarnation": incarnation,
                    }
                    lease.update(
                        {
                            **expected,
                            "lease_id": "lease",
                            "lease_fence": 1,
                            "expires_at": 200.0,
                            "held": True,
                            "scope": "resume_cancel_revoke_through_commit",
                        }
                    )
                    envelope = {**expected, "lease_id": "lease", "lease_fence": 1}
                    remote = {
                        "kind": "revision_resume",
                        "decision": {**expected, "generation": 1, "target_control_epoch": 4},
                    }
                    local = {**expected, "state": "active", "generation": 1, "control_epoch": 4}
                    db.execute(
                        "INSERT INTO sdk_managed_runs VALUES(?,?,?,?,?,?,?,?,?,?)",
                        ("run", "register", "recorded", "active", 4, 1, 7, 200.0, 100.0, 100.0),
                    )
                    db.execute(
                        "INSERT INTO sdk_control_operations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            "decision",
                            "run",
                            "pause",
                            0,
                            2,
                            0,
                            7,
                            200.0,
                            orch,
                            incarnation,
                            "k-1",
                            "host",
                            None,
                            "prepared",
                            None,
                            None,
                            None,
                            None,
                            None,
                            100.0,
                            100.0,
                        ),
                    )
                    db.execute(
                        "INSERT INTO sdk_revision_resumes VALUES(?,?,?,?,?,?)",
                        ("resume", "decision", json.dumps(envelope), json.dumps(remote), json.dumps(local), 100.0),
                    )
                with self.assertRaises(ApplicationStateTooLargeError) as caught:
                    sdk.apply_managed_operations(
                        "run",
                        command_id="big-managed",
                        expected_revision=1,
                        expected_generation=1,
                        expected_control_epoch=4,
                        source_resume_operation_id="resume",
                        credential="operator",
                        lease_credential="lease",
                        operations=[],
                        application_state={"a": "1" * 40_000, "b": "2" * 30_000},
                    )
                self.assertEqual([k for k, _ in caught.exception.top_keys], ["a", "b"])
            finally:
                sdk.close()

    def test_upgrade_run_on_live_managed_run_and_edge_cases(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "managed_upgrade.sqlite3"
            sdk = Orchestrator.open_sqlite(
                db_path,
                {
                    "step_a": _managed_step_a_v1,
                    "step_b": _managed_step_b_v1,
                    "step_q": _managed_queued_v1,
                },
                isolation_mode="thread",
                durability="tiered",
            )
            host = OrchestratorHost(sdk, worker_count=2)
            try:
                cmd_a = sdk.runtime.command(
                    "step_a",
                    execution_id="sdk-managed:upg-run:a",
                    idempotency_key="sdk-managed:upg-run:a",
                    correlation_id="upg-run",
                    payload={"v": 1},
                    timeout_seconds=15.0,
                )
                cmd_b = sdk.runtime.command(
                    "step_b",
                    execution_id="sdk-managed:upg-run:b",
                    idempotency_key="sdk-managed:upg-run:b",
                    correlation_id="upg-run",
                    payload={"v": 1},
                    timeout_seconds=15.0,
                )
                cmd_q = sdk.runtime.command(
                    "step_q",
                    execution_id="sdk-managed:upg-run:q",
                    idempotency_key="sdk-managed:upg-run:q",
                    correlation_id="upg-run",
                    payload={"v": 1},
                    timeout_seconds=15.0,
                )
                sdk.register_managed_run(
                    "upg-run",
                    request_id="create",
                    definition={"kind": "dag"},
                    task_commands=[
                        ("a", cmd_a, []),
                        ("b", cmd_b, ["a"]),
                        ("q", cmd_q, []),
                    ],
                    max_claims=10,
                    deadline_at=time.time() + 120.0,
                )
                # Flush q before resuming? Wait: resume activates, then flush q,
                # execute only a via runtime or run_once while q stays queued or wait:
                # let's resume, flush, and wait for a and q, OR test unleased queued in a second run!
                sdk._request_managed_control(
                    "upg-run",
                    request_id="resume-0",
                    kind="resume",
                    expected_run_revision=0,
                    expected_control_epoch=0,
                )
                sdk.flush(limit=10)
                host.start()
                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    snap = sdk.get_run("upg-run")
                    if (
                        snap["tasks"]["a"]["attempts"][-1]["state"] == "succeeded"
                        and snap["tasks"]["q"]["attempts"][-1]["state"] == "succeeded"
                    ):
                        break
                    time.sleep(0.02)
                else:
                    self.fail(f"initial tasks did not settle: {sdk.get_run('upg-run')}")

                # Replace step_b on the live Runtime while b is still planned.
                sdk.runtime.register_handlers({"step_b": _managed_step_b_v2}, replace=True)
                snap = sdk.get_run("upg-run")
                ctrl = sdk.get_managed_control("upg-run")
                upgraded = sdk.upgrade_run(
                    "upg-run",
                    request_id="upg-1",
                    expected_run_revision=snap["revision"],
                    expected_control_epoch=ctrl["control_epoch"],
                    mode="drain",
                    task_updates={"b": {"payload": {"v": 2}}},
                    resume=True,
                )
                self.assertEqual(upgraded["control_state"], "active")
                self.assertEqual(upgraded["upgraded_tasks"], ["b"])

                # Replay with identical args is idempotent; changed content raises CommandConflict.
                self.assertEqual(
                    sdk.upgrade_run(
                        "upg-run",
                        request_id="upg-1",
                        expected_run_revision=snap["revision"],
                        expected_control_epoch=ctrl["control_epoch"],
                        mode="drain",
                        task_updates={"b": {"payload": {"v": 2}}},
                        resume=True,
                    ),
                    upgraded,
                )
                with self.assertRaises(CommandConflict):
                    sdk.upgrade_run(
                        "upg-run",
                        request_id="upg-1",
                        expected_run_revision=snap["revision"],
                        expected_control_epoch=ctrl["control_epoch"],
                        mode="drain",
                        task_updates={"b": {"payload": {"v": 999}}},
                        resume=True,
                    )

                # Attempting to update an already succeeded task raises OrchestrationError.
                snap_after = sdk.get_run("upg-run")
                ctrl_after = sdk.get_managed_control("upg-run")
                with self.assertRaises(OrchestrationError):
                    sdk.upgrade_run(
                        "upg-run",
                        request_id="upg-bad-task",
                        expected_run_revision=snap_after["revision"],
                        expected_control_epoch=ctrl_after["control_epoch"],
                        task_updates={"a": {"payload": {"v": 3}}},
                    )

                # Accept task a -> task b dispatches with the upgraded binding & payload!
                sdk.record_managed_acceptance(
                    "upg-run",
                    "a",
                    request_id="accept-a",
                    expected_revision=snap_after["revision"],
                    accepted=True,
                    evidence={"ok": True},
                )
                host.wake("upg-run")
                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    final = sdk.get_run("upg-run")
                    if final["tasks"]["b"]["attempts"][-1]["state"] == "succeeded":
                        break
                    time.sleep(0.02)
                else:
                    self.fail(f"upgraded task b did not execute: {sdk.get_run('upg-run')}")
                b_attempt = final["tasks"]["b"]["attempts"][-1]
                self.assertEqual(
                    b_attempt["command"]["registry_revision"],
                    handler_revision(sdk.runtime.handlers, "step_b", 1),
                )
                self.assertEqual(b_attempt["result"]["value"], {"b": "v2", "payload": {"v": 2}})
            finally:
                try:
                    host.stop(timeout=5.0)
                except Exception:
                    pass
                sdk.close()

            # Second scenario: upgrading an already flushed & queued (attempt=0, unleased) task
            # in kernel_executions with resume=False, plus CommandReceiptExpired tombstone.
            db_path_2 = Path(tmp) / "managed_upgrade_queued.sqlite3"
            sdk2 = Orchestrator.open_sqlite(
                db_path_2,
                {"step_q": _managed_queued_v1},
                isolation_mode="thread",
                durability="tiered",
            )
            try:
                cmd_q2 = sdk2.runtime.command(
                    "step_q",
                    execution_id="sdk-managed:upg-queued:q",
                    idempotency_key="sdk-managed:upg-queued:q",
                    correlation_id="upg-queued",
                    payload={"v": 1},
                    timeout_seconds=15.0,
                )
                sdk2.register_managed_run(
                    "upg-queued",
                    request_id="create-upg-queued",
                    definition={"kind": "dag"},
                    task_commands=[("q", cmd_q2, [])],
                    max_claims=3,
                    deadline_at=time.time() + 120.0,
                )
                sdk2._request_managed_control(
                    "upg-queued",
                    request_id="resume-q",
                    kind="resume",
                    expected_run_revision=0,
                    expected_control_epoch=0,
                )
                self.assertEqual(sdk2.flush(limit=10), 1)
                self.assertEqual(sdk2.kernel.get("sdk-managed:upg-queued:q").state, "queued")

                sdk2.runtime.register_handlers({"step_q": _managed_queued_v2}, replace=True)
                q_snap = sdk2.get_run("upg-queued")
                q_ctrl = sdk2.get_managed_control("upg-queued")
                paused_upg = sdk2.upgrade_run(
                    "upg-queued",
                    request_id="upg-q-paused",
                    expected_run_revision=q_snap["revision"],
                    expected_control_epoch=q_ctrl["control_epoch"],
                    mode="drain",
                    task_updates={"q": {"payload": {"v": 42}}},
                    resume=False,
                )
                self.assertEqual(paused_upg["control_state"], "paused")
                self.assertEqual(paused_upg["upgraded_tasks"], ["q"])
                ks_q = sdk2.kernel.get("sdk-managed:upg-queued:q")
                self.assertEqual(
                    ks_q.command.registry_revision,
                    handler_revision(sdk2.runtime.handlers, "step_q", 1),
                )
                self.assertEqual(ks_q.command.payload, {"v": 42})
                # Tombstoned upgrade receipt raises CommandReceiptExpired.
                with sdk2._transaction() as conn:
                    conn.execute(
                        "INSERT INTO sdk_retention_times VALUES('expired_command',?,?)",
                        (canonical(["upg-queued", "expired-upg-req"]), time.time()),
                    )
                with self.assertRaises(CommandReceiptExpired):
                    sdk2.upgrade_run(
                        "upg-queued",
                        request_id="expired-upg-req",
                        expected_run_revision=paused_upg["run_revision"],
                        expected_control_epoch=paused_upg["control_epoch"],
                    )
                # Resume and run_once executes v2 handler!
                sdk2._request_managed_control(
                    "upg-queued",
                    request_id="resume-after-upg",
                    kind="resume",
                    expected_run_revision=paused_upg["run_revision"],
                    expected_control_epoch=paused_upg["control_epoch"],
                )
                executed = sdk2.runtime.run_once()
                self.assertIsNotNone(executed)
                self.assertEqual(executed.state, "succeeded")
                self.assertEqual(executed.result.value, {"q": "v2", "payload": {"v": 42}})

                # Pre-check refusal when an unleased queued task lacks a registered handler must NOT pause an active Run:
                sdk2.runtime.register_handlers(
                    {"temp_upg_h": lambda p, c: {"v": 1, "p": p}}
                )
                cmd_pre = sdk2.runtime.command(
                    "temp_upg_h",
                    execution_id="sdk-managed:upg-precheck:ta",
                    idempotency_key="sdk-managed:upg-precheck:ta",
                    correlation_id="upg-precheck",
                    payload={"x": 1},
                    timeout_seconds=10.0,
                )
                reg_pre = sdk2.register_managed_run(
                    "upg-precheck",
                    request_id="reg-precheck",
                    definition={"kind": "dag"},
                    task_commands=[("ta", cmd_pre, [])],
                    max_claims=5,
                    deadline_at=time.time() + 120.0,
                )
                pre_ctrl = sdk2.get_managed_control("upg-precheck")
                active_pre = sdk2._request_managed_control(
                    "upg-precheck",
                    request_id="resume-precheck",
                    kind="resume",
                    expected_run_revision=reg_pre["revision"],
                    expected_control_epoch=pre_ctrl["control_epoch"],
                )
                sdk2.flush(limit=100)
                pre_rev = sdk2.get_run("upg-precheck")["revision"]
                with self.assertRaises(OrchestrationError):
                    sdk2.upgrade_run(
                        "upg-precheck",
                        request_id="upg-missing-handler",
                        expected_run_revision=pre_rev,
                        expected_control_epoch=active_pre["control_epoch"],
                        task_updates={"ta": {"handler_id": "missing_handler"}},
                    )
                self.assertEqual(
                    sdk2.get_managed_control("upg-precheck")["control_state"],
                    "active",
                )

                # Simulated crash after managed.upgraded + :resume committed without outer receipt must replay idempotently:
                sdk2.runtime.register_handlers(
                    {"temp_upg_h": lambda p, c: {"v": 2, "p": p}},
                    replace=True,
                )
                first_upg = sdk2.upgrade_run(
                    "upg-precheck",
                    request_id="upg-crash-replay",
                    expected_run_revision=pre_rev,
                    expected_control_epoch=active_pre["control_epoch"],
                    resume=True,
                )
                self.assertEqual(first_upg["control_state"], "active")
                self.assertEqual(first_upg["upgraded_tasks"], ["ta"])
                with sdk2._transaction() as conn:
                    conn.execute(
                        "DELETE FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                        ("upg-precheck", "upg-crash-replay"),
                    )
                replayed_upg = sdk2.upgrade_run(
                    "upg-precheck",
                    request_id="upg-crash-replay",
                    expected_run_revision=pre_rev,
                    expected_control_epoch=active_pre["control_epoch"],
                    resume=True,
                )
                self.assertEqual(replayed_upg, first_upg)
                with sdk2._transaction() as conn:
                    conn.execute(
                        "DELETE FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                        ("upg-precheck", "upg-crash-replay"),
                    )
                from dispatcher_sdk.orchestrator.contracts import CommandConflict as _UpgradeConflict
                with self.assertRaises(_UpgradeConflict):
                    sdk2.upgrade_run(
                        "upg-precheck",
                        request_id="upg-crash-replay",
                        expected_run_revision=pre_rev,
                        expected_control_epoch=active_pre["control_epoch"],
                        resume=False,
                    )
            finally:
                sdk2.close()

            # Third scenario: pause_recovery after :pause committed AND a draining execution settled
            # (incrementing sdk_runs.revision via sdk_run_history attempt/execution.observed) both
            # while still 'pausing' and after '_settle_managed_pause' reached 'paused'.
            for settle_before_retry in (False, True):
                with self.subTest(settle_before_retry=settle_before_retry):
                    db_path_3 = Path(tmp) / f"managed_pause_drain_{settle_before_retry}.sqlite3"
                    sdk3 = Orchestrator.open_sqlite(
                        db_path_3,
                        {"step_a": _managed_step_a_v1, "step_b": _managed_step_b_v1},
                        isolation_mode="thread",
                        durability="tiered",
                    )
                    try:
                        cmd_a3 = sdk3.runtime.command(
                            "step_a",
                            execution_id="sdk-managed:upg-drain:a",
                            idempotency_key="sdk-managed:upg-drain:a",
                            correlation_id="upg-drain",
                            payload={"v": 1},
                            timeout_seconds=15.0,
                        )
                        cmd_b3 = sdk3.runtime.command(
                            "step_b",
                            execution_id="sdk-managed:upg-drain:b",
                            idempotency_key="sdk-managed:upg-drain:b",
                            correlation_id="upg-drain",
                            payload={"v": 1},
                            timeout_seconds=15.0,
                        )
                        reg3 = sdk3.register_managed_run(
                            "upg-drain",
                            request_id="reg-drain",
                            definition={"kind": "dag"},
                            task_commands=[("a", cmd_a3, []), ("b", cmd_b3, ["a"])],
                            max_claims=5,
                            deadline_at=time.time() + 120.0,
                        )
                        ctrl3 = sdk3.get_managed_control("upg-drain")
                        active3 = sdk3._request_managed_control(
                            "upg-drain",
                            request_id="resume-drain",
                            kind="resume",
                            expected_run_revision=reg3["revision"],
                            expected_control_epoch=ctrl3["control_epoch"],
                        )
                        self.assertEqual(sdk3.flush(limit=10), 1)
                        # Claim execution a (making it 'leased' in drain_ids), then simulate crash right after :pause commits.
                        lease_a3 = sdk3.kernel.claim("test-worker", execution_id="sdk-managed:upg-drain:a")
                        pre_rev3 = sdk3.get_run("upg-drain")["revision"]
                        pre_epoch3 = active3["control_epoch"]
                        pause_resp3 = sdk3._request_managed_control(
                            "upg-drain",
                            request_id="upg-drain-crash:pause",
                            kind="pause",
                            expected_run_revision=pre_rev3,
                            expected_control_epoch=pre_epoch3,
                            mode="drain",
                        )
                        self.assertEqual(pause_resp3["control_state"], "pausing")
                        self.assertIn("sdk-managed:upg-drain:a", pause_resp3["drain_execution_ids"])
                        # Draining execution a starts, settles on Kernel, and syncs into orchestrator history (revision increments!).
                        lease_a3 = sdk3.kernel.start(lease_a3)
                        snap_a3 = sdk3.kernel.get("sdk-managed:upg-drain:a")
                        res_a3 = sdk3.runtime._outcome_result(
                            snap_a3.command,
                            lease_a3,
                            snap_a3.started_at,
                            {
                                "kind": "ok",
                                "value": {"a": "drained"},
                                "started_at": snap_a3.started_at,
                                "completed_at": sdk3.kernel.current_time(),
                                "effect_ids": [],
                            },
                        )
                        sdk3.kernel._complete_result(lease_a3, res_a3, timeout_seconds=1.0, settlement=True)
                        sdk3.sync_execution("sdk-managed:upg-drain:a")
                        self.assertGreater(sdk3.get_run("upg-drain")["revision"], pre_rev3)
                        if settle_before_retry:
                            settled3 = sdk3._settle_managed_pause(
                                "upg-drain",
                                expected_control_epoch=pause_resp3["control_epoch"],
                            )
                            self.assertEqual(settled3["control_state"], "paused")

                        # Negative check: wrong pre-crash expected_run_revision / expected_control_epoch must reject.
                        with self.assertRaises(RevisionConflict):
                            sdk3.upgrade_run(
                                "upg-drain",
                                request_id="upg-drain-crash",
                                expected_run_revision=pre_rev3 - 1,
                                expected_control_epoch=pre_epoch3,
                                mode="drain",
                                task_updates={"b": {"payload": {"v": 7}}},
                                resume=True,
                            )
                        with self.assertRaises(RevisionConflict):
                            sdk3.upgrade_run(
                                "upg-drain",
                                request_id="upg-drain-crash",
                                expected_run_revision=pre_rev3,
                                expected_control_epoch=pre_epoch3 - 1,
                                mode="drain",
                                task_updates={"b": {"payload": {"v": 7}}},
                                resume=True,
                            )

                        # Replace step_b handler and retry upgrade_run with original pre-crash revision & epoch.
                        sdk3.runtime.register_handlers({"step_b": _managed_step_b_v2}, replace=True)
                        recovered_upg = sdk3.upgrade_run(
                            "upg-drain",
                            request_id="upg-drain-crash",
                            expected_run_revision=pre_rev3,
                            expected_control_epoch=pre_epoch3,
                            mode="drain",
                            task_updates={"b": {"payload": {"v": 7}}},
                            resume=True,
                        )
                        self.assertEqual(recovered_upg["control_state"], "active")
                        self.assertEqual(recovered_upg["upgraded_tasks"], ["b"])
                        self.assertEqual(
                            sdk3.get_run("upg-drain")["tasks"]["b"]["attempts"][-1]["command"]["payload"],
                            {"v": 7},
                        )
                    finally:
                        sdk3.close()

            # Negative check: competing user apply_operations revision during pause_epoch must NOT enter pause_recovery.
            db_path_4 = Path(tmp) / "managed_pause_competing_op.sqlite3"
            sdk4 = Orchestrator.open_sqlite(
                db_path_4,
                {"step_a": _managed_step_a_v1},
                isolation_mode="thread",
                durability="tiered",
            )
            try:
                cmd_a4 = sdk4.runtime.command(
                    "step_a",
                    execution_id="sdk-managed:upg-conflict:a",
                    idempotency_key="sdk-managed:upg-conflict:a",
                    correlation_id="upg-conflict",
                    payload={"v": 1},
                    timeout_seconds=15.0,
                )
                reg4 = sdk4.register_managed_run(
                    "upg-conflict",
                    request_id="reg-conflict",
                    definition={"kind": "dag"},
                    task_commands=[("a", cmd_a4, [])],
                    max_claims=3,
                    deadline_at=time.time() + 120.0,
                )
                ctrl4 = sdk4.get_managed_control("upg-conflict")
                active4 = sdk4._request_managed_control(
                    "upg-conflict",
                    request_id="resume-conflict",
                    kind="resume",
                    expected_run_revision=reg4["revision"],
                    expected_control_epoch=ctrl4["control_epoch"],
                )
                pre_rev4 = sdk4.get_run("upg-conflict")["revision"]
                pre_epoch4 = active4["control_epoch"]
                sdk4._request_managed_control(
                    "upg-conflict",
                    request_id="upg-conflict-crash:pause",
                    kind="pause",
                    expected_run_revision=pre_rev4,
                    expected_control_epoch=pre_epoch4,
                    mode="drain",
                )
                sdk4._apply_operations(
                    "upg-conflict",
                    command_id="competing-user-op",
                    expected_revision=pre_rev4,
                    operations=[],
                    application_state={"competing": True},
                    managed={
                        "check": lambda _conn: None,
                        "source_resume_operation_id": None,
                        "expected_control_epoch": None,
                    },
                )
                with self.assertRaises(RevisionConflict):
                    sdk4.upgrade_run(
                        "upg-conflict",
                        request_id="upg-conflict-crash",
                        expected_run_revision=pre_rev4,
                        expected_control_epoch=pre_epoch4,
                        mode="drain",
                        resume=True,
                    )
            finally:
                sdk4.close()

    def test_handler_v1_survives_unrelated_handler_edits(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "handlers.sqlite3"
            # 1) Runtime direct command submission & reopen after unrelated edit
            rt1 = Runtime(str(db_path), {"keep": _keep_v1, "other": _other_v1}, isolation_mode="thread")
            try:
                cmd = rt1.command(
                    "keep",
                    execution_id="exec-keep-1",
                    idempotency_key="idem-keep-1",
                    correlation_id="corr-1",
                    payload={"v": 41},
                    timeout_seconds=10.0,
                )
                self.assertTrue(cmd.registry_revision.startswith("handler-v1:"))
                rt1.submit(cmd)
            finally:
                rt1.close()

            rt2 = Runtime(
                str(db_path),
                {"keep": _keep_v1, "other": _other_v2, "extra": _extra_v1},
                isolation_mode="thread",
            )
            try:
                self.assertEqual(rt2.handler_revisions[("keep", 1)], cmd.registry_revision)
                self.assertNotEqual(rt2.registry_revision, "")
                snap = rt2.run_once()
                self.assertIsNotNone(snap)
                self.assertEqual(snap.state, "succeeded")
                self.assertEqual(snap.result.value, {"kept": 41})

                # Editing the target handler itself STILL triggers RegistryRevisionMismatchError.
                cmd2 = rt2.command(
                    "keep",
                    execution_id="exec-keep-2",
                    idempotency_key="idem-keep-2",
                    correlation_id="corr-2",
                    payload={"v": 10},
                    timeout_seconds=10.0,
                )
                rt2.submit(cmd2)
            finally:
                rt2.close()

            rt3 = Runtime(str(db_path), {"keep": _keep_v2, "other": _other_v2}, isolation_mode="thread")
            try:
                self.assertIsNone(rt3.run_once())
                with self.assertRaises(RegistryRevisionMismatchError):
                    rt3.submit(cmd2)
            finally:
                rt3.close()

            # 2) Dispatcher preflight & queued task survive unrelated handler edit
            disp_path = root / "disp_handlers.sqlite3"
            d1 = Dispatcher(disp_path, {"keep": _keep_v1, "other": _other_v1}, isolation_mode="thread")
            try:
                t = d1.submit("keep", {"v": 99}, request_id="keep-req")
                self.assertTrue(t.snapshot["command"]["registry_revision"].startswith("handler-v1:"))
            finally:
                d1.close()

            with Dispatcher(
                disp_path,
                {"keep": _keep_v1, "other": _other_v2, "extra": _extra_v1},
                isolation_mode="thread",
            ) as d2:
                res = d2.task("keep-req").wait(timeout=10)
                self.assertEqual(res["status"], "succeeded")
                self.assertEqual(res["value"], {"kept": 99})

            # Modifying the bound queued handler itself still fails preflight cleanly.
            d3_path = root / "disp_mismatch.sqlite3"
            d3 = Dispatcher(d3_path, {"keep": _keep_v1, "other": _other_v1}, isolation_mode="thread")
            try:
                d3.submit("keep", {"v": 1}, request_id="keep-pending")
            finally:
                d3.close()
            with self.assertRaises(DeploymentMismatchError):
                Dispatcher(d3_path, {"keep": _keep_v2, "other": _other_v1}, isolation_mode="thread")

    def test_additive_agent_app_reopen_and_live_update_config(self):
        self._require_loopback()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_dir = root / "state"
            prompt_file = root / "prompt.txt"
            prompt_file.write_text("Initial prompt", encoding="utf-8")

            entered = threading.Event()
            release = threading.Event()
            second_entered = threading.Event()

            class GatedAdapter:
                def execute(self, request, context):
                    context.charge_turn()
                    context.bind_session("s:" + request.invocation_id)
                    if request.input == "hold":
                        entered.set()
                        if not release.wait(15):
                            raise TimeoutError("release missing")
                    elif request.input == "second":
                        second_entered.set()
                    return RuntimeResult({"input": request.input, "prompt": request.prompt}, "s:" + request.invocation_id)

            base_spec = ApplicationSpec(
                {
                    "worker": {
                        "prompt": str(prompt_file),
                        "concurrency": {"agent": 1},
                        "resources": {"memory": {"reservation_bytes": 32}},
                    }
                },
                defaults={
                    "runtime": {"model": "synthetic/model"},
                    "concurrency": {"application": 1},
                    "resources": {"memory": {"capacity_bytes": 64, "reservation_bytes": 32}},
                    "budget": {"seconds": 60, "agent_calls": 10, "model_turns": 10},
                },
            )

            # 1) Create an unfinished plan, close before execution, and reopen with additive changes.
            app = AgentApp(base_spec, state_dir=state_dir, adapter=GatedAdapter())
            try:
                with patch.object(app, "start", return_value=app):
                    inv = app.worker("queued-open", request_id="open-plan-req")
                self.assertFalse(app.store.plan(inv.run.run_id)["closed"])
            finally:
                app.close()

            # Shrunk limits and removed roles in open plans must be rejected on reopen.
            shrunk_app_spec = ApplicationSpec(
                {
                    "worker": {
                        "prompt": str(prompt_file),
                        "concurrency": {"agent": 1},
                        "resources": {"memory": {"reservation_bytes": 32}},
                    }
                },
                defaults={
                    "runtime": {"model": "synthetic/model"},
                    "concurrency": {"application": 1},
                    "resources": {"memory": {"capacity_bytes": 48, "reservation_bytes": 32}},
                },
            )
            with self.assertRaises(UnsupportedAgentConfiguration):
                AgentApp(shrunk_app_spec, state_dir=state_dir, adapter=GatedAdapter())

            removed_role_spec = ApplicationSpec(
                {"replacement": {"concurrency": {"agent": 1}}},
                defaults={
                    "runtime": {"model": "synthetic/model"},
                    "concurrency": {"application": 1},
                    "resources": {"memory": {"capacity_bytes": 64, "reservation_bytes": 32}},
                },
            )
            with self.assertRaises(UnsupportedAgentConfiguration):
                AgentApp(removed_role_spec, state_dir=state_dir, adapter=GatedAdapter())

            # Additive reopen: new role added, prompt edited, supervision enabled, limits widened.
            prompt_file.write_text("Updated prompt", encoding="utf-8")
            reopen_spec = ApplicationSpec(
                {
                    "worker": {
                        "prompt": str(prompt_file),
                        "concurrency": {"agent": 2},
                        "resources": {"memory": {"reservation_bytes": 32}},
                        "supervision": {
                            "enabled": True,
                            "interval_seconds": 5,
                            "metrics": ["custom_progress"],
                            "diagnostic_agent": None,
                            "actions": ["inject_guidance"],
                        },
                    },
                    "helper": {"trigger": {"mode": "call"}},
                },
                defaults={
                    "runtime": {"model": "synthetic/model"},
                    "concurrency": {"application": 2},
                    "resources": {"memory": {"capacity_bytes": 128, "reservation_bytes": 32}},
                    "budget": {"seconds": 60, "agent_calls": 10, "model_turns": 10},
                },
            )
            with AgentApp(reopen_spec, state_dir=state_dir, adapter=GatedAdapter()) as reopened:
                self.assertEqual(reopened.worker("queued-open", request_id="open-plan-req").wait(20)["input"], "queued-open")
                # New role works immediately.
                self.assertEqual(reopened.helper("hi", request_id="helper-1").wait(20)["input"], "hi")

            # 2) Live AgentApp.update_config: widen limits while slot 1 is held -> slot 2 runs immediately!
            live_state = root / "live-state"
            with AgentApp(base_spec, state_dir=live_state, adapter=GatedAdapter()) as live:
                try:
                    first = live.worker("hold", request_id="hold-1")
                    self.assertTrue(entered.wait(15))
                    second = live.worker("second", request_id="hold-2")
                    self.assertFalse(second_entered.wait(0.3))

                    # Reject shrinking limits on live update_config.
                    with self.assertRaises(UnsupportedAgentConfiguration):
                        live.update_config(shrunk_app_spec)

                    # Widen capacity 64->128, application 1->2, agent 1->2, add helper role, edit prompt.
                    prompt_file.write_text("Live updated prompt", encoding="utf-8")
                    live.update_config(reopen_spec)
                    self.assertEqual(live.admission._capacity, 2)
                    self.assertEqual(live.admission._role_limits["worker"], 2)
                    self.assertEqual(live.admission._memory_capacity, 128)
                    self.assertGreaterEqual(live.host.runtime_host.worker_count, 4)
                    # Second blocked invocation now enters while first is still held!
                    self.assertTrue(second_entered.wait(15))
                    self.assertEqual(second.wait(15)["input"], "second")

                    # Create an open plan referencing helper, then verify removing helper is rejected.
                    with patch.object(live, "start", return_value=live):
                        pass
                finally:
                    release.set()
                self.assertEqual(first.wait(15)["input"], "hold")

                # Open plan check during live update_config:
                with patch.object(live.store, "open_plans", return_value=[{"document": {"agents": {"worker": {"config": reopen_spec.agent("worker").to_dict()}, "helper": {"config": reopen_spec.agent("helper").to_dict()}}}}]):
                    only_worker = ApplicationSpec(
                        {"worker": reopen_spec.agent("worker").to_dict()},
                        defaults=reopen_spec.to_dict()["defaults"],
                    )
                    with self.assertRaises(UnsupportedAgentConfiguration):
                        live.update_config(only_worker)

                # Unresolved agent_resource_ownership reservation allows additive reopen, rejects shrunk capacity:
                class _NoopResAdapter:
                    def capabilities(self):
                        return {"resume": True}

                    def execute(self, request, context):
                        raise NotImplementedError

                from dispatcher_sdk.agents.store import AgentConflictError
                with tempfile.TemporaryDirectory() as res_tmp:
                    res_dir = Path(res_tmp) / "state"
                    res_spec_v1 = ApplicationSpec(
                        {
                            "worker": {
                                "trigger": {"mode": "call"},
                                "concurrency": {"agent": 2, "application": 2, "session": 1},
                                "resources": {"memory": {"capacity_bytes": 4096, "reservation_bytes": 1024}},
                            }
                        },
                        defaults={
                            "runtime": {"model": "synthetic/model"},
                            "concurrency": {"application": 2},
                            "resources": {"memory": {"capacity_bytes": 4096, "reservation_bytes": 1024}},
                        },
                    )
                    res_app1 = AgentApp(res_spec_v1, state_dir=res_dir, adapter=_NoopResAdapter())
                    try:
                        import json as _json
                        res_deadline = time.time() + 120.0
                        res_app1.resource_ownership.reserve(
                            {
                                "run_id": "res-run-1",
                                "invocation_id": "res-inv-1",
                                "role": "worker",
                                "execution_id": "exec-res-1",
                                "lease_id": "lease-res-1",
                                "effect_id": "runtime:res-inv-1",
                                "session": None,
                                "memory": 1024,
                                "attempt": 1,
                                "fence": 1,
                                "deadline": res_deadline,
                            }
                        )
                        native_id = {
                            "invocation_id": "res-inv-1",
                            "execution_id": "exec-res-1",
                            "lease_id": "lease-res-1",
                            "attempt": 1,
                            "fence": 1,
                            "effect_id": "runtime:res-inv-1",
                            "deadline": res_deadline,
                        }
                        with res_app1.store.transaction() as db:
                            db.execute(
                                "INSERT INTO agent_native_ownership VALUES(?,?,?,?,?,?,?)",
                                (
                                    "op-res-1",
                                    "res-inv-1",
                                    _json.dumps(native_id, sort_keys=True, separators=(",", ":")),
                                    "a" * 64,
                                    "authorized",
                                    None,
                                    time.time(),
                                ),
                            )
                    finally:
                        res_app1.close()

                    res_spec_additive = ApplicationSpec(
                        {
                            "worker": {
                                "trigger": {"mode": "call"},
                                "concurrency": {"agent": 3, "application": 4, "session": 1},
                                "resources": {"memory": {"capacity_bytes": 8192, "reservation_bytes": 1024}},
                            },
                            "helper": {"trigger": {"mode": "call"}},
                        },
                        defaults={
                            "runtime": {"model": "synthetic/model"},
                            "concurrency": {"application": 4},
                            "resources": {"memory": {"capacity_bytes": 8192, "reservation_bytes": 1024}},
                        },
                    )
                    res_app2 = AgentApp(res_spec_additive, state_dir=res_dir, adapter=_NoopResAdapter())
                    try:
                        self.assertIn("res-inv-1", res_app2.resource_ownership._restored)
                    finally:
                        res_app2.close()

                    res_spec_shrunk = ApplicationSpec(
                        {
                            "worker": {
                                "trigger": {"mode": "call"},
                                "concurrency": {"agent": 1, "application": 1, "session": 1},
                                "resources": {"memory": {"capacity_bytes": 4096, "reservation_bytes": 1024}},
                            }
                        },
                        defaults={
                            "runtime": {"model": "synthetic/model"},
                            "concurrency": {"application": 1},
                            "resources": {"memory": {"capacity_bytes": 4096, "reservation_bytes": 1024}},
                        },
                    )
                    with self.assertRaises(AgentConflictError):
                        AgentApp(res_spec_shrunk, state_dir=res_dir, adapter=_NoopResAdapter())

    @unittest.skipUnless(FileTools._supported(), "Linux openat2 required")
    def test_sdk_workspace_v2_survives_inode_change_and_rejects_mismatch_or_symlink(self):
        self._require_loopback()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws_root = root / "workspace_root"
            ws = ws_root / "task_ws"
            registry = root / "registry"
            state = root / "state"
            for d in (ws_root, ws, registry, state):
                d.mkdir(mode=0o700)

            observations = {}

            class WorkspaceAdapter:
                def capabilities(self):
                    return {"resume": True}

                def execute(self, request, context):
                    context.charge_turn()
                    session = request.session_id or ("ws:" + request.invocation_id)
                    context.bind_session(session)

                    def tool(name, arguments):
                        req = Request(
                            context.tool_endpoint + "/call",
                            data=json.dumps({"name": name, "arguments": arguments}).encode(),
                            headers={
                                "Authorization": "Bearer " + context.tool_token,
                                "Content-Type": "application/json",
                            },
                        )
                        with urlopen(req, timeout=10) as resp:
                            return json.load(resp)

                    if request.input["op"] == "seed":
                        w = tool("file_write", {"path": "notes.txt", "content": "hello"})
                        assert not w.get("isError"), w
                        listed = tool("file_list", {"path": "."})
                        observations["list"] = json.loads(listed["content"][0]["text"])
                        observations["tamper_write"] = tool(
                            "file_write", {"path": ".sdk-workspace-id", "content": "forged"}
                        )
                    else:
                        r = tool("file_read", {"path": "notes.txt"})
                        observations["read"] = json.loads(r["content"][0]["text"])
                    return RuntimeResult(request.input["op"], session)

            spec = ApplicationSpec(
                {
                    "worker": {
                        "instance": {"mode": "fixed"},
                        "session": {"mode": "keyed", "key": "thread"},
                        "workspace": {"mode": "persistent", "path": str(ws)},
                        "files": {"read": ["."], "write": ["."]},
                    }
                },
                defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 60}},
            )

            with AgentApp(
                spec,
                state_dir=state,
                adapter=WorkspaceAdapter(),
                workspace_roots=[ws_root],
                workspace_registry=registry,
            ) as app:
                first = app.worker({"thread": "T1", "op": "seed"}, request_id="seed-1")
                self.assertEqual(first.run.wait(30), "seed")
                self.assertEqual(observations["list"], ["notes.txt"])
                self.assertTrue(observations["tamper_write"].get("isError"))
                marker = ws / ".sdk-workspace-id"
                self.assertTrue(marker.is_file())
                original_ws_id = marker.read_text(encoding="ascii").strip()
                with app.store.transaction(_read_only=True) as db:
                    saved_ws = db.execute(
                        "SELECT workspace FROM agent_task_runtime_bindings WHERE invocation_id=?",
                        (first.invocation_id,),
                    ).fetchone()[0]
                parsed_ws = json.loads(saved_ws)
                self.assertEqual(parsed_ws["version"], "sdk-workspace-v2")
                self.assertEqual(parsed_ws["path"], str(ws))
                self.assertEqual(parsed_ws["workspace_id"], original_ws_id)

            # Simulate directory inode replacement at the same canonical path while preserving .sdk-workspace-id.
            old_stat = ws.stat()
            copy_dir = ws_root / "workspace_copy"
            shutil.copytree(ws, copy_dir)
            shutil.rmtree(ws)
            copy_dir.rename(ws)
            os.chmod(ws, 0o700)
            new_stat = ws.stat()
            self.assertNotEqual(old_stat.st_ino, new_stat.st_ino)
            self.assertEqual((ws / ".sdk-workspace-id").read_text(encoding="ascii").strip(), original_ws_id)

            reopened_spec = ApplicationSpec(
                {
                    "worker": {
                        "tags": ["v2"],
                        "instance": {"mode": "fixed"},
                        "session": {"mode": "keyed", "key": "thread"},
                        "workspace": {"mode": "persistent", "path": str(ws)},
                        "files": {"read": ["."], "write": ["."]},
                    }
                },
                defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 60}},
            )

            with AgentApp(
                reopened_spec,
                state_dir=state,
                adapter=WorkspaceAdapter(),
                workspace_roots=[ws_root],
                workspace_registry=registry,
            ) as reopened:
                second = reopened.worker(
                    {"thread": "T1", "op": "resume"},
                    request_id="resume-after-inode",
                    resume_from=first.invocation_id,
                )
                self.assertEqual(second.run.wait(30), "resume")
                self.assertEqual(observations["read"], "hello")

                # Mismatched .sdk-workspace-id must fail handoff / validation.
                marker.write_text("00000000000000000000000000000000\n", encoding="ascii")
                mismatch_spec = ApplicationSpec(
                    {
                        "worker": {
                            "tags": ["v3"],
                            "instance": {"mode": "fixed"},
                            "session": {"mode": "keyed", "key": "thread"},
                            "workspace": {"mode": "persistent", "path": str(ws)},
                            "files": {"read": ["."], "write": ["."]},
                        }
                    },
                    defaults={"runtime": {"model": "synthetic/model"}, "budget": {"seconds": 60}},
                )
                reopened.update_config(mismatch_spec)
                with self.assertRaises(Exception):
                    reopened.worker(
                        {"thread": "T1", "op": "mismatch"},
                        request_id="mismatch-ws",
                        resume_from=second.invocation_id,
                    )

                # Symlink .sdk-workspace-id must be rejected.
                real_id_target = root / "real_ws_id"
                real_id_target.write_text(original_ws_id + "\n", encoding="ascii")
                marker.unlink()
                marker.symlink_to(real_id_target)
                with self.assertRaises(UnsupportedAgentConfiguration):
                    reopened.worker(
                        {"thread": "T1", "op": "symlink"},
                        request_id="symlink-marker",
                        resume_from=second.invocation_id,
                    )
                marker.unlink()
                marker.write_text(original_ws_id + "\n", encoding="ascii")

                # Symlink workspace path itself must be rejected.
                sym_ws = root / "ws_symlink"
                sym_ws.symlink_to(ws)
                with self.assertRaises(UnsupportedAgentConfiguration):
                    AgentApp._task_workspace({"primary": str(sym_ws), "shared": (), "roots": ()})

                # Verify legacy [path, dev, ino] check still works for historical bindings.
                legacy_saved = json.dumps([str(ws), new_stat.st_dev, new_stat.st_ino])
                current_v2 = {"version": "sdk-workspace-v2", "path": str(ws), "workspace_id": original_ws_id}
                self.assertTrue(workspace_binding_matches(legacy_saved, current_v2))
                stale_legacy = json.dumps([str(ws), new_stat.st_dev, new_stat.st_ino + 999])
                self.assertFalse(workspace_binding_matches(stale_legacy, current_v2))


if __name__ == "__main__":
    unittest.main()
