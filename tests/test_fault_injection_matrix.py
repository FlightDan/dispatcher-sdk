"""Fault-injection matrix: loopback HTTP adapter faults, DBOS dual-state, process reaping, and lock timeouts."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time
from typing import Any

import pytest
import sqlalchemy as sa

from _concurrency_harness import assert_sdk_invariants
from dispatcher_sdk import (
    AgentApp,
    CallableAgentAdapter,
    HeadlessCLIAdapter,
    RecoveryOutcome,
    RecoveryRequiredError,
    RetryAuthorization,
    WorkflowEngine,
    step,
    workflow,
)
from dispatcher_sdk.adapters.opencode import OpenCodeAdapter
from dispatcher_sdk.agents import app as app_module
from dispatcher_sdk.agents.ports import RuntimeResult
from dispatcher_sdk.core.workspace_guard import _is_pid_alive, _process_start_ticks, acquire_workspace_lock
from dispatcher_sdk.workflows._runtime_bridge import settlement_path


class _ControllableOpenCodeServer:
    """Loopback HTTP server recording Idempotency-Key receipts and injecting transport faults."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.mode = "ok"
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self.committed_ledger: dict[str, dict[str, Any]] = {}

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: Any) -> None:
                del fmt, args

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                body = json.loads(raw.decode("utf-8"))
                idem_key = str(self.headers.get("Idempotency-Key") or "")
                with outer.lock:
                    outer.requests.append((idem_key, body))
                    mode = outer.mode
                    if mode == "drop_before_effect":
                        # Close connection before side effect executes on server.
                        self.close_connection = True
                        return
                    # Side effect executes and records in server ledger.
                    resp_doc = {
                        "output": {"answer": f"echo:{body.get('prompt')}", "calls": len(outer.requests)},
                        "session_id": body.get("session_id") or "oc-sess-1",
                    }
                    outer.committed_ledger[idem_key] = resp_doc
                    if mode == "drop_after_effect":
                        self.close_connection = True
                        return

                encoded = json.dumps(resp_doc).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._httpd.server_port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def __enter__(self) -> _ControllableOpenCodeServer:
        self._thread.start()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=3.0)


def _opencode_crash_after_receipt_worker(state_dir: Path, base_url: str) -> None:
    spec = {"agents": {"oc": {"runtime": {"name": "opencode", "model": "mock-model"}}}}
    adp = OpenCodeAdapter(base_url=base_url)
    app = AgentApp(spec, state_dir=state_dir, adapters={"opencode": adp})
    orig_commit = app.db.commit_intent

    def _crash_after_commit(*args: Any, **kwargs: Any) -> Any:
        res = orig_commit(*args, **kwargs)
        os._exit(41)
        return res

    app.db.commit_intent = _crash_after_commit  # type: ignore[method-assign]
    inv = app.invoke("oc", "crash-test", request_id="req-oc-crash")
    inv.wait(timeout=15.0)


def test_opencode_http_loopback_fault_matrix(tmp_path: Path) -> None:
    """Verify OpenCodeAdapter crash-after-receipt replay, drop-after-effect reconciliation, and verified retry."""
    spec = {"agents": {"oc": {"runtime": {"name": "opencode", "model": "mock-model"}}}}

    with _ControllableOpenCodeServer() as srv:
        # Case 1: Subprocess dies right after durable receipt commit -> replay uses saved receipt with 1 HTTP POST.
        crash_dir = tmp_path / "case_crash_receipt"
        ctx = multiprocessing.get_context("spawn")
        proc = ctx.Process(target=_opencode_crash_after_receipt_worker, args=(crash_dir, srv.base_url))
        proc.start()
        proc.join(25.0)
        assert proc.exitcode == 41
        assert len(srv.requests) == 1

        with AgentApp(spec, state_dir=crash_dir, adapters={"opencode": OpenCodeAdapter(base_url=srv.base_url)}) as app:
            inv = app.invoke("oc", "crash-test", request_id="req-oc-crash")
            out = inv.wait(timeout=15.0, cancel_on_timeout=False)
            assert out == {"answer": "echo:crash-test", "calls": 1}
            assert len(srv.requests) == 1, "completed receipt must NOT send a second HTTP POST on recovery"
            assert_sdk_invariants(app.db, app=app)

        # Case 2: Transport drops AFTER server committed side effect -> parks in recovery_required, reconciler adopts.
        srv.requests.clear()
        srv.committed_ledger.clear()
        srv.mode = "drop_after_effect"
        drop_dir = tmp_path / "case_drop_after"
        with AgentApp(spec, state_dir=drop_dir, adapters={"opencode": OpenCodeAdapter(base_url=srv.base_url)}) as app:
            inv = app.invoke("oc", "ambiguous-call", request_id="req-oc-drop-after")
            with pytest.raises(Exception):
                inv.wait(timeout=10.0, cancel_on_timeout=False)
            row = app.get_invocation(inv.invocation_id)
            assert row is not None and row["state"] == "recovery_required"
            assert len(srv.requests) == 1

        srv.mode = "ok"

        def _reconcile_from_server(op: Any) -> RecoveryOutcome:
            hit = srv.committed_ledger.get(op.key)
            if hit is not None:
                return RecoveryOutcome("succeeded", RuntimeResult(output=hit["output"], session_id=hit["session_id"]))
            return RecoveryOutcome("retry", RetryAuthorization(op.key, op.generation, "not_executed"))

        with AgentApp(
            spec,
            state_dir=drop_dir,
            reconciler=_reconcile_from_server,
            adapters={"opencode": OpenCodeAdapter(base_url=srv.base_url)},
        ) as app2:
            out2 = app2.wait(inv.invocation_id, timeout=15.0, cancel_on_timeout=False)
            assert out2 == {"answer": "echo:ambiguous-call", "calls": 1}
            assert len(srv.requests) == 1, "reconciled server receipt must NOT re-POST"
            assert_sdk_invariants(app2.db, app=app2)

        # Case 3: Transport drops BEFORE server side effect -> verified retry authorization safely executes once.
        srv.requests.clear()
        srv.committed_ledger.clear()
        srv.mode = "drop_before_effect"
        retry_dir = tmp_path / "case_drop_before"
        with AgentApp(spec, state_dir=retry_dir, adapters={"opencode": OpenCodeAdapter(base_url=srv.base_url)}) as app3:
            inv3 = app3.invoke("oc", "retry-call", request_id="req-oc-drop-before")
            with pytest.raises(Exception):
                inv3.wait(timeout=10.0, cancel_on_timeout=False)
            assert (app3.get_invocation(inv3.invocation_id) or {})["state"] == "recovery_required"
            assert len(srv.committed_ledger) == 0

        srv.mode = "ok"
        with AgentApp(
            spec,
            state_dir=retry_dir,
            reconciler=_reconcile_from_server,
            adapters={"opencode": OpenCodeAdapter(base_url=srv.base_url)},
        ) as app4:
            out3 = app4.wait(inv3.invocation_id, timeout=15.0, cancel_on_timeout=False)
            assert out3["answer"] == "echo:retry-call"
            assert len(srv.committed_ledger) == 1
            assert_sdk_invariants(app4.db, app=app4)


def test_dbos_dual_state_crash_between_sdk_commit_and_enqueue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Crash after sdk_invocations commits `queued` but before DBOS enqueue reconciles idempotently."""
    calls: list[str] = []
    spec = {
        "agents": {
            "worker": {"runtime": {"name": "callable"}},
            "audit": {
                "runtime": {"name": "callable"},
                "lifetime": "service",
                "trigger": {
                    "mode": "state",
                    "events": ["worker.succeeded", "worker.cancelled"],
                    "session_key": "audit-s",
                },
            },
        }
    }

    def _handle(req: Any, _port: Any) -> Any:
        if req.agent == "worker":
            calls.append(str(req.input))
            return {"processed": req.input}
        return {"audit_saw": req.input["state"]}

    state_dir = tmp_path / "dual_state"
    with AgentApp(spec, state_dir=state_dir, adapters={"callable": CallableAgentAdapter(_handle)}) as app1:
        with monkeypatch.context() as mp:
            mp.setattr(app_module, "enqueue_invocation_isolated", lambda *_a, **_kw: None)
            inv_run = app1.invoke("worker", "job-1", request_id="r-job-1")
            inv_can = app1.invoke("worker", "job-2", request_id="r-job-2")
            with app1.db.begin() as conn:
                from dispatcher_sdk.core._tables import sdk_invocations

                conn.execute(
                    sa.update(sdk_invocations)
                    .where(sdk_invocations.c.invocation_id == inv_can.invocation_id)
                    .values(cancel_requested=1)
                )

    # Reopening reconciles both un-enqueued rows; repeated reconcile_startup calls must be idempotent.
    with AgentApp(spec, state_dir=state_dir, adapters={"callable": CallableAgentAdapter(_handle)}) as app2:
        app2.reconcile_startup()
        app2.reconcile_startup()
        assert app2.wait(inv_run.invocation_id, timeout=15.0) == {"processed": "job-1"}
        assert (app2.get_invocation(inv_can.invocation_id) or {})["state"] == "cancelled"

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            audits = app2.list_invocations(agent="audit")
            if len(audits) >= 2 and all(a["state"] == "succeeded" for a in audits):
                break
            time.sleep(0.05)
        audits = app2.list_invocations(agent="audit")
        assert len(audits) == 2
        assert calls == ["job-1"]
        assert_sdk_invariants(app2.db, app=app2)


def test_grandchild_process_reaped_before_workspace_lock_handoff(tmp_path: Path) -> None:
    """Cancelling a CLI invocation must reap spawned grandchild processes before workspace lock handoff."""
    ws_root = tmp_path / "ws_root"
    target_ws = ws_root / "shared_ws"
    target_ws.mkdir(parents=True)
    pids_file = tmp_path / "spawned_pids.json"
    script = tmp_path / "spawn_tree.py"
    script.write_text(
        f"""
import json, os, subprocess, sys, time
from pathlib import Path

grandchild = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path({str(pids_file)!r}).write_text(
    json.dumps({{"child": os.getpid(), "grandchild": grandchild.pid}}),
    encoding="utf-8",
)
time.sleep(60)
""",
        encoding="utf-8",
    )

    spec = {
        "agents": {
            "cli_worker": {
                "runtime": {"name": "cli"},
                "workspace": {"mode": "persistent", "path": str(target_ws)},
            }
        }
    }
    cli = HeadlessCLIAdapter(executable=sys.executable, args_template=(str(script),), runtime_name="cli")
    with AgentApp(spec, state_dir=tmp_path / "state", workspace_roots=[ws_root], adapters={"cli": cli}) as app:
        inv = app.invoke("cli_worker", "start")
        deadline = time.monotonic() + 10.0
        while not pids_file.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert pids_file.is_file(), "CLI script never recorded child/grandchild PIDs"
        pids = json.loads(pids_file.read_text(encoding="utf-8"))
        child_pid, grand_pid = int(pids["child"]), int(pids["grandchild"])
        child_ticks = _process_start_ticks(child_pid)
        grand_ticks = _process_start_ticks(grand_pid)

        app.terminate(invocation_id=inv.invocation_id, reason="abort_tree", wait=True, timeout=10.0)
        row = app.get_invocation(inv.invocation_id)
        assert row and row["state"] == "recovery_required"
        intent = app.db.get_intent(row["error"]["intent_key"])
        assert intent and intent.invocation_id == inv.invocation_id and intent.state == "recovery_required"

        # Immediately acquire workspace lock as successor: both child & grandchild MUST already be dead.
        handle = acquire_workspace_lock(
            target_ws,
            state_dir=app.state_dir,
            invocation_id="successor-inv",
            allowed_roots=[ws_root],
        )
        try:
            assert not _is_pid_alive(child_pid, child_ticks), "child process still alive after workspace lock handoff"
            assert not _is_pid_alive(grand_pid, grand_ticks), "grandchild escaped reaping before workspace handoff"
        finally:
            handle.release()
        assert_sdk_invariants(app.db, app=app)


def test_unadopted_settlement_survives_online_gc_and_failed_step_cleans_up(tmp_path: Path) -> None:
    """Online gc_blobs preserves unadopted EphemeralWorkspaceAdapter settlements and cleans unused blobs."""
    state_dir = tmp_path / "wf_gc"
    eng = WorkflowEngine(state_dir, enable_dbos=False)
    try:
        eng.store.create_or_get_run("r-gc", "wf_gc", None)
        # Simulate an EphemeralWorkspaceAdapter settlement file persisted right before driver crash.
        pending_art = eng.blobs.put_text("unadopted-settlement-payload", name="report")
        orphan_art = eng.blobs.put_text("truly-unreferenced-payload", name="orphan")
        # Clear any transient input pin on orphan_art so we isolate settlement protection.
        for pin_file in (eng.blobs.root / "_inputs").glob("*"):
            if pin_file.name == orphan_art.sha256:
                pin_file.unlink(missing_ok=True)
            elif pin_file.name == pending_art.sha256:
                pin_file.unlink(missing_ok=True)

        s_path = settlement_path(eng.sdk_dir, "inv-unadopted-1")
        s_path.parent.mkdir(parents=True, exist_ok=True)
        s_path.write_text(
            json.dumps({"artifacts": {"report": pending_art.to_dict()}, "git_commit": None, "session_id": None}),
            encoding="utf-8",
        )

        removed = eng.gc_blobs()
        assert removed >= 1
        assert eng.blobs.exists(pending_art.sha256), "unadopted settlement artifact must survive online gc_blobs()"
        assert not eng.blobs.exists(orphan_art.sha256), "orphan blob should be collected by gc_blobs()"

        # Once settlement is deleted without snapshot adoption, subsequent gc_blobs reclaims it.
        s_path.unlink()
        assert eng.gc_blobs() == 1
        assert not eng.blobs.exists(pending_art.sha256)

        # Now run a step that publishes an artifact and fails: inspect pin behavior & invariants.
        leaked_digests: list[str] = []

        @step(name="failing_pub", declared_artifacts={"draft": "draft.txt"})
        def failing_pub(ctx: Any) -> dict[str, Any]:
            art = ctx.publish_artifact("draft", "failed-draft-bytes")
            leaked_digests.append(art.sha256)
            raise RuntimeError("boom after publish_artifact")

        @workflow
        async def wf_fail(_ctx: Any) -> Any:
            return (await failing_pub()).data

        res = eng.run(wf_fail, run_id="r-step-fail")
        assert res.status == "failed"
        assert len(leaked_digests) == 1
        eng.gc_blobs()
        assert not eng.blobs.exists(leaked_digests[0]), (
            "failed step leaked its blob publication pin; gc_blobs() could not reclaim unreferenced artifact"
        )
        assert_sdk_invariants(eng.db, blobs=eng.blobs, git=eng.git)
    finally:
        eng.close()


def test_sqlite_busy_lock_timeout_rolls_back_without_spurious_after_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQLITE_BUSY lock timeouts must abort cleanly without firing after_commit signals or corrupting state."""
    eng = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        eng.store.create_or_get_run("r-busy", "wf_busy", None)
        signals: list[tuple[Any, ...]] = []
        monkeypatch.setattr(
            "dispatcher_sdk.workflows._run_lease.signal_superseded_drivers",
            lambda *args: signals.append(args),
        )

        # Force short busy_timeout on engine pool connections so contention fails fast.
        def _short_timeout(dbapi_conn: Any, _rec: Any) -> None:
            dbapi_conn.execute("PRAGMA busy_timeout=100")

        sa.event.listen(eng.db.engine, "connect", _short_timeout)
        eng.db.engine.dispose()

        blocker = sqlite3.connect(tmp_path / "state.sqlite3", timeout=1.0, isolation_level=None)
        try:
            blocker.execute("BEGIN IMMEDIATE")
            with pytest.raises(sa.exc.OperationalError):
                eng.reopen_run("r-busy")
            with pytest.raises(sa.exc.OperationalError):
                eng.cancel_run("r-busy")
            assert signals == [], "after_commit driver notifications must NOT fire when SQLite write tx fails"
        finally:
            blocker.execute("ROLLBACK")
            blocker.close()

        # Once external lock releases, normal control operations succeed and invariants hold.
        eng.reopen_run("r-busy")
        assert len(signals) == 1
        assert eng.store.get_reopen_epoch("r-busy") == 1
        eng.cancel_run("r-busy")
        assert eng.store.get_run("r-busy")["status"] == "cancelled"
        assert_sdk_invariants(eng.db, blobs=eng.blobs, git=eng.git)
    finally:
        eng.close()
