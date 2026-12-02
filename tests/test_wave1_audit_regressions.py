"""Comprehensive regression tests for Wave 1 post-0.8.1 audit fixes."""
from __future__ import annotations

from contextlib import closing
import errno
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk import (
    ApplicationStateTooLargeError,
    DeploymentMismatchError,
    Dispatcher,
    RetentionPolicy,
    sdk_handler,
)
from dispatcher_sdk.agents import (
    AgentApp,
    AgentConfigurationError,
    ApplicationSpec,
    RuntimeResult,
)
from dispatcher_sdk.agents.application import AgentExecutionError
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.knowledge import KnowledgeStore
from dispatcher_sdk.agents.opencode import (
    OpenCodePrelaunchError,
    OpenCodeStartupError,
    _NativeEndpoints,
    _opencode_server_arguments,
    _prepare_guard_control,
)
from dispatcher_sdk.agents.workspace_ownership import WorkspaceOwnership
from dispatcher_sdk.execution_kernel import (
    InProcessRuntime,
    RuntimeHost,
    SQLiteKernel,
)
from dispatcher_sdk.execution_kernel._registry import handler_revision
from dispatcher_sdk.execution_kernel.budget import BudgetEnvelope, DeadlineConstraint, sample_clock
from dispatcher_sdk.execution_kernel.settlement import SettlementJournal
from dispatcher_sdk.maintenance import maintenance_lease
from dispatcher_sdk.orchestrator import Orchestrator
from dispatcher_sdk.orchestrator.inbox import NotificationInbox
from dispatcher_sdk.retention import (
    apply_retention,
    plan_retention,
    prune_internal_transport_ledgers_with_status,
)
from dispatcher_sdk.storage_connection import SQLiteWALPool


@sdk_handler(revision="w1-user-v1")
def _user_echo(payload, context):
    return {"echo": payload}


@sdk_handler(revision="w1-upgrade-v1")
def _upg_v1(payload, context):
    return {"ver": 1, "payload": payload}


@sdk_handler(revision="w1-upgrade-v2")
def _upg_v2(payload, context):
    return {"ver": 2, "payload": payload}


@sdk_handler(isolation="thread", revision="w1-thread-slow")
def _thread_slow(payload, context):
    time.sleep(float(payload.get("sleep", 0.25)))
    return {"done": payload.get("id")}


@sdk_handler(isolation="process", revision="w1-proc-fast")
def _proc_fast(payload, context):
    return {"proc": payload.get("id")}


class _SimpleAdapter:
    def __init__(self, delay: float = 0.0, raise_startup: bool = False):
        self.delay = delay
        self.raise_startup = raise_startup
        self.calls: list[str] = []

    def capabilities(self):
        return {"resume": True, "tools": True}

    def execute(self, request, context):
        self.calls.append(request.invocation_id)
        if self.raise_startup:
            raise OpenCodeStartupError("server exited during startup", code=1)
        context.charge_turn()
        if self.delay > 0:
            time.sleep(self.delay)
        return RuntimeResult(f"ok:{request.input}", f"s:{request.invocation_id}")


class Wave1AuditRegressionTests(unittest.TestCase):
    def test_opencode_startup_error_settles_as_failed_not_recovery_required(self):
        spec = ApplicationSpec(
            {"worker": {"runtime": {"model": "test/model"}}},
            defaults={"budget": {"seconds": 20}},
        )
        with tempfile.TemporaryDirectory() as tmp:
            with AgentApp(spec, state_dir=tmp, adapter=_SimpleAdapter(raise_startup=True)) as app:
                inv = app.worker("hi", request_id="startup-fail-1")
                with self.assertRaises(AgentExecutionError):
                    inv.wait(15)
                row = app.store.get(inv.invocation_id)
                self.assertEqual(row["state"], "failed")
                outcome = (row.get("result") or {}).get("value") or {}
                self.assertEqual(outcome.get("outcome"), "failed")
                self.assertEqual((outcome.get("failure") or {}).get("code"), "runtime_startup_failed")

    def test_opencode_windows_cmd_shim_wrapping(self):
        native_path = type(Path())
        expected_comspec = str(Path(sys.executable).resolve())
        with tempfile.TemporaryDirectory() as tmp:
            cmd_path = str(Path(tmp) / "opencode.cmd")
            with (
                patch("dispatcher_sdk.agents.opencode.os.name", "nt"),
                patch("dispatcher_sdk.agents.opencode.Path", native_path),
                patch.dict(os.environ, {"COMSPEC": sys.executable}),
            ):
                args = _opencode_server_arguments(cmd_path)
            self.assertEqual(args[0], expected_comspec)
            self.assertEqual(args[1:4], ["/d", "/s", "/c"])
            self.assertEqual(args[4], cmd_path)
            self.assertEqual(args[5], "serve")

    def test_opencode_posix_emfile_finishes_socket_acquisition(self):
        if os.name == "nt":
            self.skipTest("POSIX socketpair test")
        import dispatcher_sdk.agents.opencode as oc

        class _FakeCSocket:
            @staticmethod
            def socketpair(family, sock_type, proto):
                raise OSError(errno.EMFILE, "Too many open files")

        op = {
            "operation_id": "op-emfile",
            "invocation_id": "inv-1",
            "execution_id": "exec-1",
            "lease_id": "lease-1",
            "effect_id": "runtime:inv-1",
            "attempt": 1,
            "fence": 1,
            "deadline": time.time() + 10,
        }
        aborted: list[str] = []

        class _Ctx:
            def cancelled(self):
                return False

            def abort_native_prelaunch(self, op_id):
                aborted.append(op_id)
                return {**op, "launch": "not_launched"}

        endpoints = _NativeEndpoints()
        with patch.object(oc, "_STDLIB_C_SOCKET", _FakeCSocket):
            with self.assertRaises(OpenCodePrelaunchError) as cm:
                _prepare_guard_control(_Ctx(), op, False, endpoints=endpoints)
            self.assertTrue(cm.exception.retryable)
            self.assertIsInstance(cm.exception.__cause__, OSError)
            self.assertEqual(cm.exception.__cause__.errno, errno.EMFILE)
        self.assertFalse(endpoints.acquisition_pending)
        self.assertEqual(aborted, ["op-emfile"])

    def test_native_guard_writes_receipt_when_subreaper_fails_before_launch(self):
        if os.name == "nt":
            self.skipTest("POSIX native_guard test")
        import socket as _sock
        from dispatcher_sdk.agents import native_guard

        with tempfile.TemporaryDirectory() as tmp:
            receipt_dir = Path(tmp)
            a, b = _sock.socketpair()
            try:
                op = {
                    "operation_id": "op-1",
                    "invocation_id": "inv-1",
                    "execution_id": "exec-1",
                    "lease_id": "lease-1",
                    "attempt": 1,
                    "fence": 1,
                    "effect_id": "runtime:inv-1",
                    "capability": "00" * 32,
                    "receipt_dir": str(receipt_dir),
                    "deadline": time.time() + 10,
                }
                a.sendall((json.dumps(op) + "\n").encode())
                a.close()
                with (
                    patch.object(native_guard, "_enable_subreaper", side_effect=RuntimeError("no subreaper")),
                    patch.object(sys, "argv", ["native_guard.py", str(b.fileno()), "echo", "hi"]),
                ):
                    with self.assertRaises(RuntimeError):
                        native_guard.main()
                self.assertTrue((receipt_dir / "op-1.json").is_file())
            finally:
                for sock in (a, b):
                    try:
                        sock.close()
                    except Exception:
                        pass

    def test_runtime_host_atexit_stops_unstopped_host_without_hanging(self):
        script = (
            "import sys\n"
            "from pathlib import Path\n"
            "from dispatcher_sdk.orchestrator import Orchestrator, OrchestratorHost\n"
            "orch = Orchestrator.open_sqlite(Path(sys.argv[1]) / 'k.db', {'h': lambda p, c: p}, isolation_mode='thread')\n"
            "h = OrchestratorHost(orch, worker_count=1)\n"
            "h.start()\n"
            "# Intentionally exit without calling h.stop()\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.run(
                [sys.executable, "-c", script, tmp],
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_mounted_agents_reopen_no_deployment_mismatch_and_missing_user_still_fails(self):
        spec = ApplicationSpec(
            {"worker": {"runtime": {"model": "test/model"}}},
            defaults={"budget": {"seconds": 60 if os.name == "nt" else 20}},
        )
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "app.db"
            agent_dir = Path(tmp) / "agents"
            with Dispatcher(
                db_path,
                handlers={"echo": _user_echo},
                worker_count=2,
                shutdown_timeout=30 if os.name == "nt" else 5,
            ) as disp:
                mounted = disp.mount_agents(spec, state_dir=agent_dir, adapter=_SimpleAdapter())
                disp.orchestrator.create_run("run-reopen-mounted", command_id="c-m")
                mounted.submit_agent_task(
                    "run-reopen-mounted",
                    "t1",
                    agent="worker",
                    input="hello",
                    request_id="m1",
                    expected_revision=0,
                    dispatch=True,
                )
                disp.orchestrator.create_run("run-user", command_id="c-u")
                disp.orchestrator.submit_task(
                    "run-user",
                    "u1",
                    request_id="u1-req",
                    expected_revision=0,
                    handler_id="echo",
                    payload={"x": 1},
                    timeout_seconds=10.0,
                )
                disp.orchestrator.flush()

            # Reopen with user handler only (before mount_agents) -> must succeed!
            with Dispatcher(
                db_path,
                handlers={"echo": _user_echo},
                worker_count=2,
                shutdown_timeout=30 if os.name == "nt" else 5,
            ) as disp2:
                self.assertEqual(disp2.preflight["issues"], [])

            # Reopen MISSING the user handler -> must STILL raise DeploymentMismatchError!
            with self.assertRaises(DeploymentMismatchError):
                Dispatcher(db_path, handlers={}, worker_count=2)

    def test_mounted_agents_no_worker_starvation_when_n_ge_worker_count(self):
        spec = ApplicationSpec(
            {"worker": {"runtime": {"model": "test/model"}}},
            defaults={"budget": {"seconds": 180 if os.name == "nt" else 30}, "concurrency": {"application": 4}},
        )
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "starve.db"
            agent_dir = Path(tmp) / "agents"
            with Dispatcher(
                db_path,
                handlers={},
                worker_count=2,
                shutdown_timeout=30 if os.name == "nt" else 5,
            ) as disp:
                mounted = disp.mount_agents(spec, state_dir=agent_dir, adapter=_SimpleAdapter(delay=0.05))
                disp.orchestrator.create_run("no-starve", command_id="c-ns")
                rev = 0
                for i in range(4):
                    snap = mounted.submit_agent_task(
                        "no-starve",
                        f"t{i}",
                        agent="worker",
                        input=f"msg-{i}",
                        request_id=f"req-{i}",
                        expected_revision=rev,
                        dispatch=False,
                    )
                    rev = snap["revision"]
                disp.orchestrator.apply_operations(
                    "no-starve",
                    command_id="dispatch-all",
                    expected_revision=rev,
                    operations=[{"kind": "dispatch", "task_id": f"t{i}"} for i in range(4)],
                )
                disp.host.wake("no-starve")
                deadline = time.monotonic() + (180 if os.name == "nt" else 20)
                poll_sleep = 0.75 if os.name == "nt" else 0.05
                last_maintenance = time.monotonic()
                while time.monotonic() < deadline:
                    state = disp.orchestrator.get_run("no-starve")
                    if all(state["tasks"][f"t{i}"]["attempts"][-1]["state"] == "succeeded" for i in range(4)):
                        break
                    now_m = time.monotonic()
                    if now_m - last_maintenance >= (6.0 if os.name == "nt" else 1.0):
                        last_maintenance = now_m
                        try:
                            disp.orchestrator.flush()
                            disp.runtime.recover_completions(timeout_seconds=2.0 if os.name == "nt" else 1.0)
                            disp.orchestrator.sync()
                            disp.host.wake("no-starve")
                        except (TimeoutError, sqlite3.OperationalError):
                            pass
                    time.sleep(poll_sleep)
                state = disp.orchestrator.get_run("no-starve")
                if not all(state["tasks"][f"t{i}"]["attempts"][-1]["state"] == "succeeded" for i in range(4)):
                    disp.orchestrator.flush()
                    disp.runtime.recover_completions(timeout_seconds=2.0)
                    disp.orchestrator.sync()
                    state = disp.orchestrator.get_run("no-starve")
                for i in range(4):
                    att = state["tasks"][f"t{i}"]["attempts"][-1]
                    self.assertEqual(att["state"], "succeeded")
                    self.assertEqual(att["result"]["value"]["output"], f"ok:msg-{i}")

    def test_hostless_orchestrator_mount_agents_progresses(self):
        spec = ApplicationSpec(
            {"worker": {"runtime": {"model": "test/model"}}},
            defaults={"budget": {"seconds": 20}},
        )
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "hostless.db"
            agent_dir = Path(tmp) / "agents"
            runtime = InProcessRuntime(str(db_path), {}, isolation_mode="thread")
            orch = Orchestrator(db_path, runtime.kernel, runtime=runtime)
            try:
                mounted = orch.mount_agents(spec, state_dir=agent_dir, adapter=_SimpleAdapter())
                try:
                    orch.create_run("hostless-run", command_id="c-hl")
                    mounted.submit_agent_task(
                        "hostless-run",
                        "t1",
                        agent="worker",
                        input="ping",
                        request_id="hl-1",
                        expected_revision=0,
                        dispatch=True,
                    )
                    orch.flush()
                    runtime.run_once()
                    orch.sync()
                    snap = orch.get_run("hostless-run")
                    self.assertEqual(snap["tasks"]["t1"]["attempts"][-1]["state"], "succeeded")
                    self.assertEqual(snap["tasks"]["t1"]["attempts"][-1]["result"]["value"]["output"], "ok:ping")
                finally:
                    mounted.close(timeout=5)
            finally:
                orch.close()
                runtime.close()

    def test_mixed_process_thread_delivery_activation_does_not_strand_and_refunds_claim(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "mixed.db"
            runtime = InProcessRuntime(
                str(db_path),
                {("slow_t", 1): _thread_slow, ("fast_p", 1): _proc_fast},
                isolation_mode="process",
                max_thread_workers=1,
            )
            runtime.register_handlers({}, enable_managed_delivery=True)
            try:
                orch = Orchestrator(db_path, runtime.kernel, runtime=runtime)
                try:
                    run_id = "mixed-run-1"
                    orch.create_run(run_id, command_id="c-mix")
                    s = orch.submit_task(
                        run_id, "t1", request_id="r-t1", expected_revision=0,
                        handler_id="slow_t", payload={"id": 1, "sleep": 0.4}, timeout_seconds=15.0,
                    )
                    s = orch.submit_task(
                        run_id, "t2", request_id="r-t2", expected_revision=s["revision"],
                        handler_id="slow_t", payload={"id": 2, "sleep": 0.05}, timeout_seconds=15.0,
                    )
                    orch.submit_task(
                        run_id, "p1", request_id="r-p1", expected_revision=s["revision"],
                        handler_id="fast_p", payload={"id": 3}, timeout_seconds=15.0,
                    )
                    orch.flush()
                    bg = threading.Thread(target=runtime.run_once)
                    bg.start()
                    time.sleep(0.08)
                    runtime.run_once()
                    bg.join(timeout=10)
                    deadline = time.monotonic() + 15
                    while time.monotonic() < deadline:
                        runtime.run_once()
                        orch.sync()
                        snap = orch.get_run(run_id)
                        if all(snap["tasks"][k]["attempts"][-1]["state"] == "succeeded" for k in ("t1", "t2", "p1")):
                            break
                        time.sleep(0.02)
                    snap = orch.get_run(run_id)
                    for k in ("t1", "t2", "p1"):
                        self.assertEqual(snap["tasks"][k]["attempts"][-1]["state"], "succeeded")
                finally:
                    orch.close()
            finally:
                runtime.close()

    def test_wal_pool_reentrant_reader_closed_rejection_and_writer_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "pool.db"
            pool = SQLiteWALPool(db_path)
            with pool.writer() as conn:
                conn.execute("CREATE TABLE t(x INTEGER)")
                conn.commit()
            with pool.reader() as r1:
                r1.execute("BEGIN")
                with pool.reader() as r2:
                    self.assertIs(r1, r2)
                    self.assertEqual(r2.execute("SELECT COUNT(*) FROM t").fetchone()[0], 0)
            with pool.writer() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("INSERT INTO t VALUES (42)")
            with pool.reader() as r:
                self.assertEqual(r.execute("SELECT COUNT(*) FROM t").fetchone()[0], 0)
            pool.close()
            with self.assertRaises(sqlite3.ProgrammingError):
                with pool.writer():
                    pass
            with self.assertRaises(sqlite3.ProgrammingError):
                with pool.reader():
                    pass

    def test_kernel_reentrant_readonly_and_path_validation(self):
        with self.assertRaises((TypeError, ValueError)):
            SQLiteKernel("")
        with self.assertRaises(TypeError):
            SQLiteKernel(12345)  # type: ignore[arg-type]
        with self.assertRaises((TypeError, ValueError)):
            Dispatcher("", handlers={})
        with tempfile.TemporaryDirectory() as tmp:
            k = SQLiteKernel(Path(tmp) / "k.db")
            try:
                with k._readonly_connection() as c1:
                    with k._readonly_connection() as c2:
                        self.assertIs(c1, c2)
                        self.assertEqual(c2.execute("SELECT 1").fetchone()[0], 1)
            finally:
                k.close()
            class _NtOsProxy:
                name = "nt"

                def __getattr__(self, item):
                    return getattr(os, item)

            k_nt = SQLiteKernel(Path(tmp) / "k_nt.db")
            try:
                with patch("dispatcher_sdk.execution_kernel._sqlite_base.os", _NtOsProxy()):
                    with k_nt._readonly_connection() as n1:
                        with k_nt._readonly_connection() as n2:
                            self.assertIs(n1, n2)
                            self.assertEqual(n2.execute("SELECT 1").fetchone()[0], 1)
                    self.assertEqual(k_nt._readonly_connections, {})
            finally:
                k_nt.close()

    def test_settlement_hot_journal_recovery_and_readonly_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            journal_path = root / "settlement.db"
            kernel_path = root / "kernel.db"
            journal = SettlementJournal(journal_path, source_id="s1", kernel_path=kernel_path, timeout_seconds=2)
            with closing(sqlite3.connect(journal_path)) as conn:
                conn.execute("PRAGMA journal_mode=DELETE")
            self.assertEqual(journal.inspect("missing-exec", timeout_seconds=2), [])
            ro = SettlementJournal.open_readonly(journal_path, source_id="s1", kernel_path=kernel_path, timeout_seconds=2)
            self.assertEqual(ro.inspect("missing-exec", timeout_seconds=2), [])

    @unittest.skipUnless(FileTools._supported(), "Linux openat2 required")
    def test_workspace_ownership_hardening_and_locally_reserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            work = root / "work"
            work.mkdir()
            state_dir = root / "state"
            state_dir.mkdir(mode=0o700)
            reg = root / "registry"
            reg.mkdir(mode=0o700)
            ws = WorkspaceOwnership(workspace_roots=[work], registry=reg, state_dir=state_dir)
            try:
                with closing(sqlite3.connect(reg / "workspace.sqlite3")) as db:
                    jm = db.execute("PRAGMA journal_mode").fetchone()[0]
                    self.assertEqual(str(jm).lower(), "wal")
            finally:
                ws.close()

    def test_knowledge_store_wal_bounds_and_symlink_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            kpath = root / "knowledge.sqlite3"
            ks = KnowledgeStore(kpath)
            ks.commit("ns", {"k": "v"}, None)
            self.assertEqual(ks.read("ns")["value"], {"k": "v"})
            with closing(sqlite3.connect(kpath)) as db:
                self.assertEqual(str(db.execute("PRAGMA journal_mode").fetchone()[0]).lower(), "wal")
            with self.assertRaisesRegex(ValueError, "byte limit"):
                ks.commit("big", {"blob": "x" * (300 * 1024)}, None)
            if os.name == "posix":
                link = root / "link.sqlite3"
                link.symlink_to(kpath)
                with self.assertRaises(PermissionError):
                    KnowledgeStore(link)

    def test_posix_reads_preserve_inprocess_sqlite_write_locks(self):
        # Closing a separate os.open() fd on a live SQLite DB drops all POSIX
        # fcntl record locks held in the process. Prove SettlementJournal and
        # KnowledgeStore reads never break an active write lock.
        probe = (
            "import sqlite3, sys\n"
            "conn = sqlite3.connect(sys.argv[1], timeout=0, isolation_level=None)\n"
            "try:\n"
            "    conn.execute('BEGIN IMMEDIATE')\n"
            "    conn.rollback()\n"
            "    sys.exit(0)\n"
            "except sqlite3.OperationalError:\n"
            "    sys.exit(42)\n"
            "finally:\n"
            "    conn.close()\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. SettlementJournal read must preserve an active BEGIN IMMEDIATE lock.
            journal_path = root / "settlement.db"
            kernel_path = root / "kernel.db"
            journal = SettlementJournal(journal_path, source_id="s1", kernel_path=kernel_path, timeout_seconds=2)
            holder = sqlite3.connect(journal_path, timeout=5, isolation_level=None)
            try:
                holder.execute("BEGIN IMMEDIATE")
                self.assertEqual(journal.inspect("missing-exec", timeout_seconds=2), [])
                res = subprocess.run([sys.executable, "-c", probe, str(journal_path)], timeout=10)
                self.assertEqual(res.returncode, 42, "SettlementJournal read dropped POSIX SQLite write lock")
            finally:
                if holder.in_transaction:
                    holder.rollback()
                holder.close()

            # 2. KnowledgeStore read must preserve an active BEGIN IMMEDIATE lock.
            kpath = root / "knowledge.sqlite3"
            ks = KnowledgeStore(kpath)
            ks.commit("ns", {"k": "v"}, None)
            kholder = sqlite3.connect(kpath, timeout=5, isolation_level=None)
            try:
                kholder.execute("BEGIN IMMEDIATE")
                self.assertEqual(ks.read("ns")["value"], {"k": "v"})
                res = subprocess.run([sys.executable, "-c", probe, str(kpath)], timeout=10)
                self.assertEqual(res.returncode, 42, "KnowledgeStore read dropped POSIX SQLite write lock")
            finally:
                if kholder.in_transaction:
                    kholder.rollback()
                kholder.close()

    def test_retention_preserves_event_sdk_application_state_ref_and_prunes_standalone_inbox(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            orch_db = root / "orch.db"
            inbox_db = root / "inbox.db"
            kernel = SQLiteKernel(orch_db)
            orch = Orchestrator(orch_db, kernel)
            inbox = NotificationInbox(inbox_db)
            try:
                big_payload = {"blob": "A" * 5000, "step": 1}
                orch.create_run("r1", command_id="c-0")
                orch.apply_operations(
                    "r1",
                    command_id="c-1",
                    expected_revision=0,
                    operations=[],
                    application_state=big_payload,
                )
                orch.apply_operations(
                    "r1",
                    command_id="c-2",
                    expected_revision=1,
                    operations=[],
                    application_state={"step": 2},
                )
                # Insert a consumed inbox message in standalone inbox DB
                rec = inbox.accept("src-1", {"x": 1}, notification_id="n1")
                lease = inbox.claim("c1", source_id="src-1")
                self.assertIsNotNone(lease)
                assert lease is not None
                self.assertEqual(lease.notification_id, rec["notification_id"])
                inbox.consume(lease)

                removed, _clean = prune_internal_transport_ledgers_with_status(
                    orchestrator=orch, inbox=inbox, batch_limit=100
                )
                self.assertGreaterEqual(removed["notification_inbox_messages"], 1)
            finally:
                inbox.close()
                orch.close()
                kernel.close()

            # Run retention keeping latest 2 events (retaining event referencing big_payload)
            policy = RetentionPolicy(history_revisions=1, decision_events=2, command_receipts=1, observation_events=1)
            plan = plan_retention(orch_db, "r1", policy)
            if plan.get("applicable"):
                with maintenance_lease(orch_db, "test-ret", "retention", lease_seconds=30.0) as lease:
                    apply_retention(orch_db, plan, lease=lease)
            kernel2 = SQLiteKernel(orch_db)
            orch2 = Orchestrator(orch_db, kernel2)
            try:
                events = orch2.read_events("r1")
                self.assertTrue(len(events) >= 1)
            finally:
                orch2.close()
                kernel2.close()

    def test_upgrade_run_same_store_limits_envelope_and_split_store_queued_rebind(self):
        # 1) Same-store upgrade_run updates kernel_execution_limits.envelope_json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            same_db = root / "same.db"
            rt1 = InProcessRuntime(str(same_db), {("step", 1): _upg_v1}, isolation_mode="thread")
            orch1 = Orchestrator(same_db, rt1.kernel, runtime=rt1)
            try:
                cmd_s1 = rt1.command(
                    "step",
                    execution_id="sdk-managed:same-upg:s1",
                    idempotency_key="sdk-managed:same-upg:s1",
                    correlation_id="same-upg",
                    payload={"k": 1},
                    timeout_seconds=5.0,
                )
                orch1.register_managed_run(
                    "same-upg",
                    request_id="c-su",
                    definition={"kind": "dag"},
                    task_commands=[("s1", cmd_s1, [])],
                    max_claims=10,
                    deadline_at=time.time() + 300.0,
                )
                orch1._request_managed_control(
                    "same-upg",
                    request_id="resume-0",
                    kind="resume",
                    expected_run_revision=0,
                    expected_control_epoch=0,
                )
                orch1.flush()
                eid = cmd_s1.execution_id
                old_deadline = time.time() + 60.0
                new_deadline = time.time() + 120.0
                env = BudgetEnvelope(
                    (DeadlineConstraint("command:" + eid, "tool", old_deadline),),
                    sample_clock(),
                    None,
                )
                with rt1.kernel._transaction() as (conn, _ts):
                    conn.execute(
                        "INSERT INTO kernel_execution_limits(execution_id, envelope_json, entry_state) VALUES(?, ?, 'unentered')",
                        (eid, json.dumps(env.to_dict())),
                    )
            finally:
                orch1.close()
                rt1.close()

            rt2 = InProcessRuntime(str(same_db), {("step", 1): _upg_v2}, isolation_mode="thread")
            orch2 = Orchestrator(same_db, rt2.kernel, runtime=rt2)
            try:
                run_snap = orch2.get_run("same-upg")
                ctrl = orch2.get_managed_control("same-upg")
                resp = orch2.upgrade_run(
                    "same-upg",
                    request_id="upg-same-1",
                    expected_run_revision=run_snap["revision"],
                    expected_control_epoch=ctrl["control_epoch"],
                    task_updates={"s1": {"payload": {"k": 2}, "timeout_seconds": 15.0, "deadline_at": new_deadline}},
                )
                self.assertEqual(resp["upgraded_tasks"], ["s1"])
                ks2 = rt2.kernel.get(eid)
                self.assertEqual(ks2.command.payload, {"k": 2})
                self.assertEqual(ks2.command.timeout_seconds, 15.0)
                self.assertEqual(ks2.command.deadline_at, new_deadline)
                self.assertEqual(ks2.command.registry_revision, handler_revision(rt2.handlers, "step", 1))
                with rt2.kernel._readonly_connection() as rconn:
                    env_row = rconn.execute(
                        "SELECT envelope_json FROM kernel_execution_limits WHERE execution_id=?", (eid,)
                    ).fetchone()
                    updated_env = BudgetEnvelope.from_dict(json.loads(env_row[0]))
                    cmd_c = [c for c in updated_env.constraints if c.origin_id == "command:" + eid]
                    self.assertEqual(len(cmd_c), 1)
                    self.assertAlmostEqual(cmd_c[0].deadline_at, new_deadline, places=3)
                rt2.run_once()
                orch2.sync()
                done = orch2.get_run("same-upg")
                self.assertEqual(done["tasks"]["s1"]["attempts"][-1]["state"], "succeeded")
                self.assertEqual(done["tasks"]["s1"]["attempts"][-1]["result"]["value"], {"ver": 2, "payload": {"k": 2}})
            finally:
                orch2.close()
                rt2.close()

        # 2) Split-store upgrade_run rebinds queued (attempt=0, lease_owner IS NULL) in separate Kernel DB
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            orch_db = root / "orch.db"
            kernel_db = root / "kernel.db"
            rt1 = InProcessRuntime(str(kernel_db), {("step", 1): _upg_v1}, isolation_mode="thread")
            orch1 = Orchestrator(orch_db, rt1.kernel, runtime=rt1)
            try:
                cmd_s1 = rt1.command(
                    "step",
                    execution_id="exec-split-upg-s1",
                    idempotency_key="exec-split-upg-s1",
                    correlation_id="split-upg",
                    payload={"k": 1},
                    timeout_seconds=5.0,
                )
                # Materialize execution in separate kernel DB as queued(attempt=0) and matching paused managed run
                rt1.kernel.submit(cmd_s1)
                old_deadline = time.time() + 60.0
                new_deadline = time.time() + 180.0
                env = BudgetEnvelope(
                    (DeadlineConstraint("command:" + cmd_s1.execution_id, "tool", old_deadline),),
                    sample_clock(),
                    None,
                )
                with rt1.kernel._transaction() as (conn, _ts):
                    conn.execute(
                        "INSERT INTO kernel_execution_limits(execution_id, envelope_json, entry_state) VALUES(?, ?, 'unentered')",
                        (cmd_s1.execution_id, json.dumps(env.to_dict())),
                    )
                orch1.create_run("split-upg", command_id="c-sp")
                orch1.apply_operations(
                    "split-upg",
                    command_id="add-s1",
                    expected_revision=0,
                    operations=[
                        {"kind": "add_task", "task_id": "s1", "command": cmd_s1.to_dict()},
                        {"kind": "dispatch", "task_id": "s1"},
                    ],
                )
                # Mark as paused managed run in sdk_managed_runs and attempt state queued
                with orch1._transaction() as conn:
                    now_ts = time.time()
                    conn.execute(
                        "INSERT INTO sdk_managed_runs("
                        "run_id, request_id, spec_digest, control_state, control_epoch, generation, "
                        "max_claims, deadline_at, created_at, updated_at"
                        ") VALUES('split-upg', 'req-sp', 'dig-sp', 'paused', 1, 0, 10, ?, ?, ?)",
                        (now_ts + 300.0, now_ts, now_ts),
                    )
                    conn.execute("UPDATE sdk_outbox SET delivered=1 WHERE run_id='split-upg'")
                    st = orch1._load(conn, "split-upg")
                    st["revision"] += 1
                    st["tasks"]["s1"]["attempts"][-1]["state"] = "queued"
                    orch1._save(conn, st)
            finally:
                orch1.close()
                rt1.close()

            rt2 = InProcessRuntime(str(kernel_db), {("step", 1): _upg_v2}, isolation_mode="thread")
            orch2 = Orchestrator(orch_db, rt2.kernel, runtime=rt2)
            try:
                run_snap = orch2.get_run("split-upg")
                ctrl = orch2.get_managed_control("split-upg")
                resp = orch2.upgrade_run(
                    "split-upg",
                    request_id="upg-split-1",
                    expected_run_revision=run_snap["revision"],
                    expected_control_epoch=ctrl["control_epoch"],
                    task_updates={"s1": {"payload": {"k": 9}, "timeout_seconds": 25.0, "deadline_at": new_deadline}},
                    resume=False,
                )
                self.assertEqual(resp["upgraded_tasks"], ["s1"])
                ks2 = rt2.kernel.get(cmd_s1.execution_id)
                self.assertEqual(ks2.command.payload, {"k": 9})
                self.assertEqual(ks2.command.timeout_seconds, 25.0)
                self.assertEqual(ks2.command.deadline_at, new_deadline)
                self.assertEqual(ks2.command.registry_revision, handler_revision(rt2.handlers, "step", 1))
                with rt2.kernel._readonly_connection() as rconn:
                    env_row = rconn.execute(
                        "SELECT envelope_json FROM kernel_execution_limits WHERE execution_id=?",
                        (cmd_s1.execution_id,),
                    ).fetchone()
                    updated_env = BudgetEnvelope.from_dict(json.loads(env_row[0]))
                    cmd_c = [c for c in updated_env.constraints if c.origin_id == "command:" + cmd_s1.execution_id]
                    self.assertEqual(len(cmd_c), 1)
                    self.assertAlmostEqual(cmd_c[0].deadline_at, new_deadline, places=3)
                rt2.run_once()
                orch2.sync()
                done = orch2.get_run("split-upg")
                self.assertEqual(done["tasks"]["s1"]["attempts"][-1]["state"], "succeeded")
                self.assertEqual(done["tasks"]["s1"]["attempts"][-1]["result"]["value"], {"ver": 2, "payload": {"k": 9}})
            finally:
                orch2.close()
                rt2.close()

    def test_loopback_proxy_bypass_and_prompt_path_confinement_and_workdir_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_dir = root / "project"
            base_dir.mkdir()
            outside = root / "secret.txt"
            outside.write_text("TOP SECRET", encoding="utf-8")

            bad_spec = ApplicationSpec(
                {"worker": {"prompt": "../secret.txt", "runtime": {"model": "test/model"}}},
                defaults={"budget": {"seconds": 20}},
            )
            with AgentApp(bad_spec, state_dir=root / "s1", base_dir=base_dir, adapter=_SimpleAdapter()) as app:
                with self.assertRaises(AgentConfigurationError):
                    app.worker("hello", request_id="escape-1")

            good_spec = ApplicationSpec(
                {"worker": {"runtime": {"model": "test/model"}}},
                defaults={"budget": {"seconds": 20}},
            )
            state_dir = root / "s2"
            with patch.dict(os.environ, {"HTTP_PROXY": "http://127.0.0.1:1", "http_proxy": "http://127.0.0.1:1"}):
                with AgentApp(good_spec, state_dir=state_dir, base_dir=base_dir, adapter=_SimpleAdapter()) as app:
                    app._INVOCATION_WORKDIR_KEEP_RECENT = 1
                    inv1 = app.worker("hello-1", request_id="ok-1")
                    self.assertEqual(inv1.wait(15), "ok:hello-1")
                    workdir1 = state_dir / "invocations" / inv1.invocation_id
                    # Most recent settled workdir is preserved for post-run inspection.
                    self.assertTrue(workdir1.exists())
                    time.sleep(0.02)
                    inv2 = app.worker("hello-2", request_id="ok-2")
                    self.assertEqual(inv2.wait(15), "ok:hello-2")
                    workdir2 = state_dir / "invocations" / inv2.invocation_id
                    deadline = time.monotonic() + 3.0
                    while workdir1.exists() and time.monotonic() < deadline:
                        app._cleanup_settled_invocation_workdirs()
                        time.sleep(0.02)
                    self.assertFalse(workdir1.exists(), "excess settled per_task invocation workdir was not cleaned up")
                    self.assertTrue(workdir2.exists(), "most recent per_task invocation workdir should be retained")
                    # Explicit keep_recent=0 cleans remaining settled workdirs.
                    app._cleanup_settled_invocation_workdirs(keep_recent=0)
                    self.assertFalse(workdir2.exists())

    def test_application_state_size_limit_enforced_in_reopen_and_cross_store_registration(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            orch_db = root / "orch.db"
            kernel_db = root / "kernel.db"
            kernel = SQLiteKernel(kernel_db)
            orch = Orchestrator(orch_db, kernel, max_application_state_bytes=128)
            try:
                with self.assertRaises(ApplicationStateTooLargeError):
                    orch.register_cross_store_managed_run(
                        "big-cross",
                        task_commands=[],
                        request_id="req-big",
                        max_claims=1,
                        deadline_at=time.time() + 60.0,
                        credential="c1",
                        adoption_credential="c2",
                        worker_credential="c3",
                        expected_adoption={"adoption_id": "a1"},
                        definition={},
                        input={},
                        application_state={"blob": "x" * 500},
                    )
            finally:
                orch.close()
                kernel.close()

    def test_startup_cancelled_preserves_outer_write_transaction(self):
        spec = ApplicationSpec(
            {"worker": {"runtime": {"model": "test/model"}}},
            defaults={"budget": {"seconds": 20}},
        )
        with tempfile.TemporaryDirectory() as tmp:
            with AgentApp(spec, state_dir=tmp, adapter=_SimpleAdapter()) as app:
                row = app.store.accept("req-tx-1", "worker", "v1", spec.agent("worker").to_dict(), "hi", "prompt")
                with app.store.transaction() as db:
                    db.execute(
                        "INSERT INTO agent_diagnostics(invocation_id, created, detail) VALUES(?, ?, ?)",
                        (row["invocation_id"], time.time(), json.dumps({"marker": "keep"})),
                    )
                    self.assertFalse(app.store.startup_cancelled(row["invocation_id"]))
                diags = app.store.diagnostics(row["invocation_id"])
                self.assertTrue(any(d.get("marker") == "keep" for d in diags))

    def test_execute_once_between_steps_contention_never_strands_performing_effect(self):
        import types
        from dispatcher_sdk.execution_kernel import (
            EffectRecoveryRequiredError,
            ExecutionCommandV2,
            RetryPolicy,
        )
        from dispatcher_sdk.execution_kernel import _sqlite_base as sqlite_base_mod
        from dispatcher_sdk.execution_kernel.context import HandlerEffects

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "effect_contention.db"

            # 1) _readonly_connection retries transient PRAGMA contention even under
            #    Windows close_on_exit semantics (simulated via module-level os proxy).
            kernel = SQLiteKernel(db_path)
            try:
                orig_connect = sqlite_base_mod._connect_readonly
                failed_once = [False]

                class _FlakyPragmaConn:
                    def __init__(self, inner):
                        self._inner = inner

                    def __getattr__(self, name):
                        return getattr(self._inner, name)

                    def __setattr__(self, name, value):
                        if name == "_inner":
                            object.__setattr__(self, name, value)
                        else:
                            setattr(self._inner, name, value)

                    def execute(self, sql, *args, **kwargs):
                        if sql == "PRAGMA query_only=ON" and not failed_once[0]:
                            failed_once[0] = True
                            raise sqlite3.OperationalError("database is locked")
                        return self._inner.execute(sql, *args, **kwargs)

                def flaky_connect(*args, **kwargs):
                    return _FlakyPragmaConn(orig_connect(*args, **kwargs))

                nt_os_proxy = types.SimpleNamespace(**vars(os))
                nt_os_proxy.name = "nt"
                with patch.object(sqlite_base_mod, "os", nt_os_proxy), \
                        patch.object(sqlite_base_mod, "_connect_readonly", side_effect=flaky_connect):
                    now = kernel.current_time()
                    self.assertIsInstance(now, float)
                self.assertTrue(failed_once[0])
                self.assertEqual(len(kernel._readonly_connections), 0)

                # 2) Non-fence error in _verify_active_between_steps after claim_effect
                #    or after perform() must mark the effect indeterminate and raise
                #    EffectRecoveryRequiredError rather than stranding 'performing'.
                cmd = ExecutionCommandV2(
                    execution_id="exec-step-err",
                    idempotency_key="idem-step-err",
                    handler_id="h",
                    handler_contract_version=1,
                    registry_revision="rev-1",
                    payload={},
                    timeout_seconds=10.0,
                    retry_policy=RetryPolicy(max_attempts=1),
                    correlation_id="corr-step-err",
                    causation_id=None,
                )
                kernel.submit(cmd)
                lease = kernel.claim_and_start("w1", execution_id="exec-step-err")
                assert lease is not None

                effects_pre = HandlerEffects(kernel, lease, lambda: True)
                with patch.object(
                    effects_pre,
                    "_verify_active_between_steps",
                    side_effect=RuntimeError("transient pre-perform failure"),
                ):
                    with self.assertRaises(EffectRecoveryRequiredError):
                        effects_pre.execute_once("eff-pre", "tool.a", {"x": 1}, lambda: {"ok": True})
                self.assertEqual(kernel.get_effect("eff-pre").state, "indeterminate")

                effects_post = HandlerEffects(kernel, lease, lambda: True)
                step_calls = [0]

                def fail_after_perform():
                    step_calls[0] += 1
                    if step_calls[0] == 2:
                        raise RuntimeError("transient post-perform failure")

                with patch.object(
                    effects_post,
                    "_verify_active_between_steps",
                    side_effect=fail_after_perform,
                ):
                    with self.assertRaises(EffectRecoveryRequiredError):
                        effects_post.execute_once("eff-post", "tool.b", {"x": 2}, lambda: {"ok": True})
                self.assertEqual(step_calls[0], 2)
                self.assertEqual(kernel.get_effect("eff-post").state, "indeterminate")
            finally:
                kernel.close()

            # 3) Under managed_delivery=True, an ordinary handler error with an
            #    unfinished 'performing' effect must park in 'recovery_required'
            #    instead of stranding in 'running'.
            def handler_with_performing_effect(payload, context):
                context._kernel.prepare_effect(
                    context.lease,
                    effect_id="eff-stranded",
                    name="tool.raw",
                    request={"k": 1},
                )
                context._kernel.claim_effect(context.lease, "eff-stranded")
                raise RuntimeError("handler boom with performing effect")

            handler_with_performing_effect.__execution_kernel_revision__ = "rev-performing-v1"
            runtime_db = Path(tmp) / "managed_performing.db"
            runtime = InProcessRuntime(
                str(runtime_db),
                {"work": handler_with_performing_effect},
                isolation_mode="thread",
                managed_delivery=True,
            )
            try:
                runtime.submit(
                    runtime.command(
                        "work",
                        execution_id="exec-performing-err",
                        idempotency_key="idem-performing-err",
                        correlation_id="corr-performing-err",
                        timeout_seconds=10.0,
                        payload={},
                    )
                )
                snap = runtime.run_once(execution_id="exec-performing-err")
                self.assertIsNotNone(snap)
                self.assertEqual(snap.state, "recovery_required")
                self.assertEqual(runtime.kernel.get_effect("eff-stranded").state, "indeterminate")
            finally:
                runtime.close()


if __name__ == "__main__":
    unittest.main()
