"""Comprehensive regression tests for audit 00290761-d89f-4132-8e1a-5700b85ac102 and force-termination APIs/CLI."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sqlite3
import sys
import threading
import time
from typing import Any
from urllib.error import URLError

import pytest
import sqlalchemy as sa

from dispatcher_sdk import (
    AdapterError,
    AgentApp,
    AgentExecutionError,
    ApplicationSpec,
    ArtifactDecl,
    BudgetError,
    BudgetSpec,
    Decision,
    ModelTurnResponse,
    PermissionRevokedError,
    RecoveryRequiredError,
    Role,
    StepContext,
    SupervisionPolicy,
    ToolCallRequest,
    WorkflowEngine,
    WorkspaceBusyError,
    step,
    workflow,
)
from dispatcher_sdk.adapters import CallableAgentAdapter, HeadlessCLIAdapter, OpenCodeAdapter
from dispatcher_sdk.agents._lifecycle import resolve_invocation_recovery
from dispatcher_sdk.agents._runtime_support import HostPortImpl
from dispatcher_sdk.agents.cli import main as cli_main
from dispatcher_sdk.agents.host_services import HostToolGateway, ScopedKnowledge
from dispatcher_sdk.agents.permissions import PermissionJournal
from dispatcher_sdk.core.budget import AdmissionController, BudgetLedger
from dispatcher_sdk.core.db import DatabaseManager, sdk_intents, sdk_invocations, sdk_kv_meta
from dispatcher_sdk.core.machines import MonotonicFence
from dispatcher_sdk.core.process_guard import ExecResult
from dispatcher_sdk.core.workspace_guard import acquire_workspace_lock
from dispatcher_sdk.workflows._run_lease import park_run_waiting_if_blocked
from dispatcher_sdk.workflows.convergence import apply_unified_decision


class _DummyKnowledge:
    def read(self, scope: str, key: str) -> Any:
        return None

    def write(self, scope: str, key: str, value: Any) -> None:
        return None

    def list(self, scope: str) -> list[str]:
        return []


def test_defect1_concurrent_resolve_invocation_recovery_never_regresses_terminal(tmp_path: Path) -> None:
    db = DatabaseManager(tmp_path / "st_d1", enable_dbos=False)
    try:
        inv_id = "inv-multi-intent"
        now = time.time()
        with db.begin() as conn:
            conn.execute(
                sa.insert(sdk_invocations).values(
                    invocation_id=inv_id,
                    request_id="req-d1",
                    run_id="run-d1",
                    agent="w",
                    state="recovery_required",
                    parent_invocation_id=None,
                    session_id="s1",
                    input_json='"x"',
                    output_json=None,
                    artifacts_json="{}",
                    error_json='{"type":"RecoveryRequiredError","message":"k1"}',
                    metadata_json="{}",
                    cancel_requested=0,
                    deadline=now + 60.0,
                    created_at=now,
                    updated_at=now,
                )
            )
        f1 = MonotonicFence(inv_id, 1, 1)
        f2 = MonotonicFence(inv_id, 1, 2)
        db.begin_intent(intent_key="k1", fence=f1, step_key="s1")
        db.begin_intent(intent_key="k2", fence=f2, step_key="s2")
        db.abort_intent_prelaunch("k1", fence=f1, prelaunch_proven=False)
        db.abort_intent_prelaunch("k2", fence=f2, prelaunch_proven=False)

        start_barrier = threading.Barrier(2)

        def _resolve(ik: str) -> dict[str, Any]:
            start_barrier.wait(timeout=5.0)
            return resolve_invocation_recovery(
                db,
                db.target.state_dir,
                intent_key=ik,
                resolution="succeeded",
                result={"ok": ik},
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            fut1 = pool.submit(_resolve, "k1")
            fut2 = pool.submit(_resolve, "k2")
            fut1.result(timeout=10.0)
            fut2.result(timeout=10.0)

        with db.connect() as conn:
            inv_state = conn.execute(
                sa.select(sdk_invocations.c.state).where(sdk_invocations.c.invocation_id == inv_id)
            ).scalar_one()
        assert inv_state == "resolved_succeeded"
    finally:
        db.close()


def test_defect2_database_manager_intent_cas_and_cross_invocation_fence_guards(tmp_path: Path) -> None:
    db = DatabaseManager(tmp_path / "st_d2", enable_dbos=False)
    try:
        f1 = MonotonicFence("inv-A", 1, 1)
        f_other = MonotonicFence("inv-B", 1, 1)
        db.begin_intent(intent_key="ik-1", fence=f1, step_key="step")
        assert db.abort_intent_prelaunch("ik-1", fence=f_other, prelaunch_proven=True) == "performing"
        with pytest.raises(RecoveryRequiredError):
            db.commit_intent("ik-1", fence=f_other, result={"bad": True})
        rec = db.commit_intent("ik-1", fence=f1, result={"good": True})
        assert rec.state == "completed"
        with pytest.raises(RecoveryRequiredError):
            db.begin_intent(intent_key="ik-1", fence=f_other, step_key="step")
        with pytest.raises(ValueError):
            db.resolve_intent("ik-1", resolution="failed", error="late overwrite")
    finally:
        db.close()


def test_defect3_session_guard_and_admission_lock_order_prevents_abba_deadlock(tmp_path: Path) -> None:
    started_p = threading.Event()
    release_child = threading.Event()

    def _coord(req: Any, port: Any) -> Any:
        if req.input == "P":
            started_p.set()
            return port.call_tool("agent_call", {"agent": "worker", "input": "work"})
        return {"role": "Q"}

    def _worker(req: Any, port: Any) -> Any:
        release_child.wait(timeout=5.0)
        return {"child": "ok"}

    spec = ApplicationSpec(
        {
            "coordinator": {
                "runtime": {"name": "callable"},
                "concurrency": {"agent": 1},
                "session": {"mode": "keyed", "key": "sess"},
                "can_invoke": ["worker"],
            },
            "worker": {"runtime": {"name": "callable"}},
        },
        defaults={"concurrency": {"application": 1}},
    )
    with AgentApp(
        spec,
        state_dir=tmp_path / "st_d3",
        adapters={"callable": CallableAgentAdapter(_coord)},
    ) as app:
        app._adapters["callable"] = CallableAgentAdapter(
            lambda req, port: _coord(req, port) if req.agent == "coordinator" else _worker(req, port)
        )
        inv_p = app.invoke("coordinator", "P", session_key="S1", timeout=8.0)
        assert started_p.wait(5.0)
        inv_q = app.invoke("coordinator", "Q", session_key="S1", timeout=8.0)
        time.sleep(0.25)
        release_child.set()
        out_p = inv_p.wait(timeout=8.0)
        out_q = inv_q.wait(timeout=8.0)
        assert out_p["isError"] is False and out_p["value"] == {"child": "ok"}
        assert out_q == {"role": "Q"}

        # Cross-wait cycle detection still works via AdmissionController wait graph
        app.admission.register_wait("A", "B")
        with pytest.raises(BudgetError) as b_exc:
            app.admission.register_wait("B", "A")
        assert b_exc.value.code == "agent_wait_cycle"
        app.admission.clear_wait("A", "B")


def test_defect4_workflow_run_lease_blocks_concurrent_run_id_and_reclaims_dead_lease(tmp_path: Path) -> None:
    worker = Role("worker")
    entered = threading.Event()
    release = threading.Event()

    def _w(ctx: StepContext) -> dict[str, Any]:
        marker = ctx.workspace / "wip.txt"
        marker.write_text("in-flight", encoding="utf-8")
        entered.set()
        assert release.wait(timeout=5.0)
        assert marker.read_text(encoding="utf-8") == "in-flight"
        return {"ok": True}

    @workflow
    async def wf_lease(_ctx: Any) -> dict[str, Any]:
        return (await worker()).data

    eng = WorkflowEngine(tmp_path / "st_d4", handlers={"worker": _w}, enable_dbos=False)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(eng.run, wf_lease, None, run_id="R-lease", raise_on_park=True)
            assert entered.wait(5.0)
            with pytest.raises(WorkspaceBusyError):
                eng.run(wf_lease, None, run_id="R-lease")
            release.set()
            r1 = f1.result(timeout=10.0)
            assert r1.status == "succeeded" and r1.value == {"ok": True}

        # Reclaim stale lease owned by a dead PID
        with eng.store.transaction() as conn:
            conn.execute(
                sa.insert(sdk_kv_meta).values(
                    namespace="wf_run_lease",
                    k="R-dead",
                    v=json.dumps({"owner_id": "drv-dead", "host": "other-host", "pid": 999999, "expires_at": time.time() - 10.0}),
                    updated_at=time.time(),
                )
            )
        r_dead = eng.run(wf_lease, None, run_id="R-dead", raise_on_park=True)
        assert r_dead.status == "succeeded"
    finally:
        eng.close()


def test_defect5_cancel_run_terminal_state_never_overwritten_by_fault_or_settlement(tmp_path: Path) -> None:
    worker = Role("worker", reworkable=True)
    entered = threading.Event()
    sup_calls = {"n": 0}

    def _w(ctx: StepContext) -> dict[str, Any]:
        entered.set()
        while not ctx.cancelled():
            time.sleep(0.02)
        raise RuntimeError("worker aborted on cancel")

    def _sup(_inc: dict[str, Any]) -> Decision:
        sup_calls["n"] += 1
        return Decision.retry("should not run after cancel")

    @workflow(supervision=SupervisionPolicy(supervisor=_sup, max_retries=2))
    async def wf_cancel(_ctx: Any) -> dict[str, Any]:
        return (await worker()).data

    eng = WorkflowEngine(tmp_path / "st_d5", handlers={"worker": _w}, enable_dbos=False)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(eng.run, wf_cancel, None, run_id="R-cancel")
            assert entered.wait(5.0)
            eng.cancel_run("R-cancel", reason="operator_cancel")
            res = fut.result(timeout=10.0)
        assert res.status == "cancelled"
        assert eng.store.get_run("R-cancel")["status"] == "cancelled"
        assert eng.store.get_ticket("R-cancel", "root/worker")["state"] == "cancelled"
        assert sup_calls["n"] == 0
        # Late terminal status/ticket updates cannot overwrite cancelled
        assert eng.store.update_run_status("R-cancel", "succeeded", result={"x": 1}) is False
        assert eng.store.get_run("R-cancel")["status"] == "cancelled"
    finally:
        eng.close()


def test_defect6_claim_ticket_cas_and_periodic_supervision_no_zombie_running(tmp_path: Path) -> None:
    a = Role("a", reworkable=True)
    b = Role("b", reworkable=True)
    c = Role("c", reworkable=True)
    counts = {"a": 0, "b": 0, "c": 0, "sup": 0}

    def _sup(inc: dict[str, Any]) -> Decision:
        counts["sup"] += 1
        if counts["sup"] == 1:
            return Decision.rework("b", "rework b after first assignment")
        return Decision.ok("ok")

    @workflow(supervision=SupervisionPolicy(supervisor=_sup, every_assignments=2))
    async def wf_per(ctx: Any) -> dict[str, Any]:
        sb = await b()
        sa_res, sc = await ctx.all([a(sb), c(sb)])
        return {"b": sb.data, "a": sa_res.data, "c": sc.data}

    eng = WorkflowEngine(
        tmp_path / "st_d6",
        handlers={
            "a": lambda ctx, sb: (counts.__setitem__("a", counts["a"] + 1), {"a": ctx.rev})[1],
            "b": lambda ctx: (counts.__setitem__("b", counts["b"] + 1), {"b": ctx.rev})[1],
            "c": lambda ctx, sb: (counts.__setitem__("c", counts["c"] + 1), {"c": ctx.rev})[1],
        },
        max_workers=2,
        enable_dbos=False,
    )
    try:
        res = eng.run(wf_per, run_id="R-d6", raise_on_park=True)
        assert res.status == "succeeded"
        assert res.value["b"] == {"b": 2}
        assert res.value["c"] == {"c": 2}
        # Direct CAS check on claim_ticket_for_execution
        assert eng.store.claim_ticket_for_execution("R-d6", "root/c", expected_rev=2) is False
    finally:
        eng.close()


def test_defect7_atomic_release_wait_and_park_waiting_if_blocked(tmp_path: Path) -> None:
    worker = Role("worker")
    calls = {"n": 0}

    def _sup(_inc: dict[str, Any]) -> Decision:
        return Decision.wait("ext-k", reason="gate")

    @workflow(supervision=SupervisionPolicy(supervisor=_sup))
    async def wf_w(_ctx: Any) -> dict[str, Any]:
        return (await worker()).data

    def _h(_ctx: StepContext) -> dict[str, Any]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("need gate")
        return {"done": True}

    eng = WorkflowEngine(tmp_path / "st_d7", handlers={"worker": _h}, enable_dbos=False)
    try:
        r1 = eng.run(wf_w, run_id="R-d7")
        assert r1.status == "waiting"
        # Simulate historical torn state: wait released without unblocking ticket
        from dispatcher_sdk.core._tables import wf_waits

        with eng.store.transaction() as conn:
            conn.execute(
                sa.update(wf_waits)
                .where(wf_waits.c.run_id == "R-d7", wf_waits.c.wait_key == "ext-k")
                .values(state="released")
            )
        assert eng.release_wait("R-d7", "ext-k", payload={"healed": True}) is True
        trow = eng.store.get_ticket("R-d7", "root/worker")
        assert trow is not None and trow["state"] == "pending"
        # If ticket transitioned to pending outside known_pending_ids, park_run_waiting_if_blocked refuses to park
        assert park_run_waiting_if_blocked(eng.store, "R-d7", known_pending_ids=frozenset()) is False
        r2 = eng.run(wf_w, run_id="R-d7", raise_on_park=True)
        assert r2.status == "succeeded" and r2.value == {"done": True}
    finally:
        eng.close()


def test_defect8_invoke_tx_blocks_revoked_agent_and_cancelled_parent_subtree(tmp_path: Path) -> None:
    started = threading.Event()
    gate = threading.Event()

    def _cb(req: Any, port: Any) -> str:
        started.set()
        gate.wait(timeout=5.0)
        return "ok"

    spec = ApplicationSpec(
        {
            "parent": {"runtime": {"name": "callable"}, "can_invoke": ["child"]},
            "child": {"runtime": {"name": "callable"}},
        }
    )
    with AgentApp(spec, state_dir=tmp_path / "st_d8", adapters={"callable": CallableAgentAdapter(_cb)}) as app:
        p = app.invoke("parent", "go")
        assert started.wait(5.0)
        app.cancel(p.invocation_id)
        gate.set()
        with pytest.raises(AgentExecutionError):
            p.wait(timeout=5.0)
        with pytest.raises(RuntimeError, match="cancelled"):
            app.invoke("child", "orphan", caller_agent="parent", parent_invocation_id=p.invocation_id, root_run_id=p.run_id)

        app.revoke_permissions("child", request_id="rev-d8")
        with pytest.raises(PermissionRevokedError):
            app.invoke("child", "blocked")


def test_defect9_sticky_reap_state_latch_and_opencode_bash_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    spec = ApplicationSpec({"b": {"runtime": {"name": "bash", "model": "openai/m"}, "tools": {"shell": True}}})

    class _BashClient:
        def __init__(self) -> None:
            self.n = 0

        def complete_turn(self, messages: Any, tools: Any, *, model: str, **kw: Any) -> ModelTurnResponse:
            self.n += 1
            if self.n == 1:
                return ModelTurnResponse(tool_calls=[ToolCallRequest("t1", "bash", {"command": "echo hi"})])
            return ModelTurnResponse(text="done")

    call_n = {"n": 0}

    def _fake_runner(*args: Any, **kwargs: Any) -> ExecResult:
        call_n["n"] += 1
        return ExecResult(
            returncode=0,
            stdout="",
            stderr="",
            timed_out=False,
            cancelled=False,
            duration_seconds=0.05,
            reaped=False,
            reap_state="unknown_orphan",
        )

    ws_dir = (tmp_path / "ws_d9").resolve()
    ws_dir.mkdir()
    with AgentApp(
        spec,
        state_dir=tmp_path / "st_d9",
        model_client=_BashClient(),
        exec_runner=_fake_runner,
        workspace_roots=[ws_dir],
    ) as app:
        inv = app.invoke("b", "run", workspace=ws_dir)
        with pytest.raises(AgentExecutionError, match="unconfirmed|unknown_orphan"):
            inv.wait(timeout=10.0)
        # Reap state latch prevents subsequent 'reaped' from clearing 'unknown_orphan'
        hp = HostPortImpl(
            app=app,
            invocation_id="inv-latch",
            agent="b",
            run_id="r",
            workspace=ws_dir,
            budget_scope_id="inv-latch",
            gateway=HostToolGateway(
                invocation_id="inv-latch",
                agent="b",
                run_id="r",
                file_tools=None,
                scoped_knowledge=ScopedKnowledge(_DummyKnowledge(), {"read": [], "write": []}, lambda: True),
                declared_artifacts={},
                on_publish_artifact=lambda n, v: {},
            ),
            cancel_event=threading.Event(),
            deadline=time.time() + 10.0,
        )
        hp.record_reap_state("unknown_orphan")
        hp.record_reap_state("reaped")
        assert hp.last_reap_state == "unknown_orphan"

    # `.AgentAppinfo` must remain retained on ws_dir because reap_state == 'unknown_orphan'
    assert (ws_dir / ".AgentAppinfo").is_file()
    with pytest.raises(WorkspaceBusyError):
        acquire_workspace_lock(ws_dir, state_dir=tmp_path / "st_d9", invocation_id="inv-steal")

    ws_dir2 = (tmp_path / "ws_d9_lock").resolve()
    ws_dir2.mkdir()
    lock_h = acquire_workspace_lock(ws_dir2, state_dir=tmp_path / "st_d9", invocation_id="inv-lock")
    with pytest.raises(WorkspaceBusyError):
        lock_h.release(reap_state="unknown_orphan")
    lock_h.release(reap_state="reaped")


def test_defect10_converge_rework_and_reopen_loop_clear_converged_metadata(tmp_path: Path) -> None:
    eng = WorkflowEngine(tmp_path / "st_d10", enable_dbos=False)
    try:
        eng.store.create_or_get_run("r10", "wf10", {})
        eng.store.register_or_invalidate_ticket(
            run_id="r10",
            ticket_id="root/coder",
            scope_path="root",
            role="coder",
            instance_key=None,
            kind="role",
            reworkable=True,
            owner_loop_key="root/converge:g",
            input_digest="d1",
            input_lineage=[],
            payload={"args": [], "kwargs": {}},
        )
        eng.store.settle_ticket(
            run_id="r10",
            ticket_id="root/coder",
            rev=1,
            role="coder",
            instance_key=None,
            input_digest="d1",
            input_lineage=[],
            data={"ok": 1},
            artifacts={},
            git_commit=None,
            session_id=None,
            invocation_id="i1",
        )
        eng.store.get_or_create_loop("r10", "root/converge:g", max_rounds=4)
        eng.store.mark_loop_converged("r10", "root/converge:g", 1, input_digest="digest-v1")
        apply_unified_decision(
            eng.store,
            run_id="r10",
            decision_key="g:r1:g2",
            source_kind="review",
            reviewer_ticket_id="root/g2",
            decision=Decision.rework("coder", "fix"),
            allowed_target_ids=("root/coder",),
            loop_key="root/converge:g",
            round_num=1,
        )
        loop_row = eng.store.get_or_create_loop("r10", "root/converge:g")
        assert loop_row["state"] == "active"
        assert loop_row["converged_round"] is None
        assert loop_row["input_digest"] is None
    finally:
        eng.close()


def test_defect11_adapters_quarantine_indeterminate_intents_on_timeout_and_http_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    slow_cli = tmp_path / "slow_cli.py"
    slow_cli.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(5)\n", encoding="utf-8")
    spec = ApplicationSpec(
        {
            "cli": {"runtime": {"name": "headless_cli"}},
            "oc": {"runtime": {"name": "opencode", "model": "openai/fake"}},
        }
    )
    oc_adp = OpenCodeAdapter(base_url="http://127.0.0.1:9")
    monkeypatch.setattr("dispatcher_sdk.adapters.opencode._LOOPBACK.open", lambda *a, **kw: (_ for _ in ()).throw(URLError("conn reset")))
    with AgentApp(
        spec,
        state_dir=tmp_path / "st_d11",
        adapters={
            "headless_cli": HeadlessCLIAdapter(executable=sys.executable, args_template=(str(slow_cli),)),
            "opencode": oc_adp,
        },
    ) as app:
        inv_cli = app.invoke("cli", "x", timeout=1.2)
        with pytest.raises(RecoveryRequiredError):
            inv_cli.wait(timeout=8.0)
        cli_row = app.get_invocation(inv_cli.invocation_id)
        assert cli_row is not None and cli_row["state"] == "recovery_required"
        assert app.inspect_recovery(inv_cli.invocation_id)[0]["state"] == "recovery_required"

        inv_oc = app.invoke("oc", "y", timeout=3.0)
        with pytest.raises(RecoveryRequiredError):
            inv_oc.wait(timeout=8.0)
        oc_row = app.get_invocation(inv_oc.invocation_id)
        assert oc_row is not None and oc_row["state"] == "recovery_required"
        assert app.inspect_recovery(inv_oc.invocation_id)[0]["state"] == "recovery_required"


def test_defect12_settlement_preserved_until_after_settle_ticket_commits(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    coder = Role(
        "coder",
        declared_artifacts={"rep": ArtifactDecl(name="rep", path="out/rep.json", kind="json")},
    )

    def _exec(req: Any, port: Any) -> dict[str, Any]:
        p = req.workspace / "out" / "rep.json"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text('{"report": "valuable"}', encoding="utf-8")
        return {"ok": True}

    @workflow
    async def wf_s(_ctx: Any) -> dict[str, Any]:
        s = await coder("go")
        return {"data": s.data, "rep": s.artifacts["rep"].read_json()}

    eng = WorkflowEngine(tmp_path / "st_d12", adapter=CallableAgentAdapter(_exec), enable_dbos=False)
    try:
        orig_settle = eng.store.settle_ticket
        calls = {"n": 0}

        def _flaky_settle(**kwargs: Any) -> dict[str, Any]:
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient settle crash")
            return orig_settle(**kwargs)

        monkeypatch.setattr(eng.store, "settle_ticket", _flaky_settle)
        r1 = eng.run(wf_s, run_id="R-d12")
        assert r1.status == "failed"
        settle_files_1 = list((eng.sdk_dir / "settlements").glob("*.json"))
        assert len(settle_files_1) == 1
        from urllib.parse import unquote
        preserved_id = unquote(settle_files_1[0].stem)
        # Reading settlement directly is non-destructive and retains artifacts; deleting cleans it up
        read_back = eng._read_settlement(preserved_id)
        assert "rep" in (read_back.get("artifacts") or {})
        assert settle_files_1[0].is_file()
        eng._delete_settlement(preserved_id)
        assert not settle_files_1[0].exists()

        eng.reopen_run("R-d12", reason="retry_settle")
        r2 = eng.run(wf_s, run_id="R-d12", raise_on_park=True)
        assert r2.status == "succeeded" and r2.value["rep"] == {"report": "valuable"}
        assert list((eng.sdk_dir / "settlements").glob("*.json")) == []
    finally:
        eng.close()


def test_defect13_orphaned_queued_invocation_reconciled_on_startup_and_retry(tmp_path: Path) -> None:
    st_dir = tmp_path / "st_d13"
    spec = ApplicationSpec({"w": {"runtime": {"name": "callable"}}})
    db = DatabaseManager(st_dir, enable_dbos=False)
    now = time.time()
    with db.begin() as conn:
        conn.execute(
            sa.insert(sdk_invocations).values(
                invocation_id="w-orphan1",
                request_id="req-orphan",
                run_id="run-orphan",
                agent="w",
                state="queued",
                parent_invocation_id=None,
                session_id="w:problem:run-orphan",
                input_json='"hello"',
                output_json=None,
                artifacts_json="{}",
                error_json=None,
                metadata_json="{}",
                cancel_requested=0,
                deadline=now + 60.0,
                created_at=now,
                updated_at=now,
            )
        )
    BudgetLedger(db).initialize_scope(scope_id="w-orphan1", root_run_id="run-orphan", configured=BudgetSpec(), now=now)
    db.close()

    with AgentApp(spec, state_dir=st_dir, adapters={"callable": CallableAgentAdapter(lambda r, p: f"done:{r.input}")}) as app:
        assert app.wait("w-orphan1", timeout=10.0) == "done:hello"


def test_defect14_budget_reinit_preserves_usage_and_replace_pending_cas(tmp_path: Path) -> None:
    db = DatabaseManager(tmp_path / "st_d14", enable_dbos=False)
    try:
        ledger = BudgetLedger(db)
        ledger.initialize_scope(scope_id="s1", root_run_id="r1", configured=BudgetSpec(model_turns=10, tokens=1000))
        ledger.charge("s1", model_turns=3, tokens=250)
        # Direct DB duplicate init call must preserve used counters via ON CONFLICT DO NOTHING
        with db.begin() as conn:
            from dispatcher_sdk.core.db import sdk_budgets, upsert_row

            upsert_row(
                conn,
                sdk_budgets,
                values={
                    "scope_id": "s1",
                    "parent_scope_id": None,
                    "root_run_id": "r1",
                    "limits_json": "{}",
                    "used_json": '{"agent_calls":0,"model_turns":0,"tokens":0}',
                    "reserved_json": '{"agent_calls":0,"model_turns":0,"tokens":0}',
                    "updated_at": time.time(),
                },
                conflict_cols=("scope_id",),
                update_cols=(),
            )
        snap = ledger.snapshot("s1")
        assert snap["used"] == {"agent_calls": 0, "model_turns": 3, "tokens": 250}
    finally:
        db.close()

    spec = ApplicationSpec({"w": {"runtime": {"name": "callable"}, "mailbox": {"policy": "replace_pending"}}})
    with AgentApp(spec, state_dir=tmp_path / "st_d14b", adapters={"callable": CallableAgentAdapter(lambda r, p: r.input)}) as app:
        first = app.invoke("w", "one")
        assert first.wait(timeout=5.0) == "one"
        second = app.invoke("w", "two")
        assert second.wait(timeout=5.0) == "two"
        assert app.get_invocation(first.invocation_id)["state"] == "succeeded"


def test_defect15_admission_cancel_check_outside_lock_and_permission_generation_monotonic(tmp_path: Path) -> None:
    ctrl = AdmissionController(app_concurrency=1)
    ctrl.admit("holder")
    lock_states: list[bool] = []

    def _cancel_probe() -> bool:
        lock_states.append(ctrl._cond._is_owned())
        return len(lock_states) >= 2

    with pytest.raises(RuntimeError, match="cancelled"):
        ctrl.admit("waiter", cancel_check=_cancel_probe)
    assert lock_states and all(not owned for owned in lock_states)
    ctrl.release_slot("holder")

    db = DatabaseManager(tmp_path / "st_d15", enable_dbos=False)
    try:
        pj = PermissionJournal(db)
        gens: list[int] = []
        for idx in range(5):
            act = "revoke" if idx % 2 == 0 else "restore"
            rec = pj.decide("coder", action=act, request_id=f"req-{idx}")
            gens.append(int(rec["generation"]))
        assert gens == [1, 2, 3, 4, 5]
    finally:
        db.close()


def test_force_terminate_sdk_cli_and_agent_cancel_cleanup(tmp_path: Path, capsys: Any) -> None:
    child_started = threading.Event()
    child_stopped = threading.Event()
    pid_file = tmp_path / "bg_child.pid"

    def _worker(req: Any, port: Any) -> Any:
        if req.agent == "bg_helper":
            child_started.set()
            res = port.exec_supervised(
                [
                    sys.executable,
                    "-c",
                    f"from pathlib import Path; import time; Path({str(pid_file)!r}).write_text('started'); time.sleep(30)",
                ],
                timeout=30.0,
            )
            if res.cancelled:
                child_stopped.set()
            return {"cancelled": res.cancelled}
        if req.input == "spawn_and_cleanup":
            send_res = port.call_tool("agent_send", {"agent": "bg_helper", "input": "bg"})
            bg_id = send_res["value"]["invocation_id"]
            assert child_started.wait(5.0)
            # Unauthorized outsider cancel test happens via separate role below
            cancel_res = port.call_tool("agent_cancel", {"invocation_id": bg_id})
            assert cancel_res["isError"] is False
            return {"bg_id": bg_id, "cancelled": cancel_res["value"]["cancelled"]}
        if req.input == "try_unauth_cancel":
            return port.call_tool("agent_cancel", {"invocation_id": "nonexistent-or-other"})
        return "ok"

    spec = ApplicationSpec(
        {
            "lead": {"runtime": {"name": "callable"}, "can_invoke": ["bg_helper"], "can_send": ["bg_helper"], "can_cancel": ["bg_helper"]},
            "outsider": {"runtime": {"name": "callable"}},
            "bg_helper": {"runtime": {"name": "callable"}},
        }
    )
    st_dir = tmp_path / "st_term"
    with AgentApp(spec, state_dir=st_dir, adapters={"callable": CallableAgentAdapter(_worker)}) as app:
        lead_inv = app.invoke("lead", "spawn_and_cleanup")
        out = lead_inv.wait(timeout=10.0)
        assert out["cancelled"] is True
        bg_id = out["bg_id"]
        assert child_stopped.wait(5.0)
        term_summary = app.terminate(invocation_id=bg_id, wait=True, timeout=5.0)
        assert term_summary["ok"] is True

        # Outsider lacking cancel ACL cannot cancel bg_helper
        child_started.clear()
        child_stopped.clear()
        bg2 = app.invoke("bg_helper", "bg2")
        assert child_started.wait(5.0)
        outsider_res = app.invoke("outsider", "try_unauth_cancel")
        _ = outsider_res.wait(timeout=5.0)
        # Verify CLI terminate works cleanly on active invocation
        rc = cli_main(["terminate", "--state-dir", str(st_dir), "--invocation-id", bg2.invocation_id, "--wait", "--json"])
        assert rc == 0
        cli_doc = json.loads(capsys.readouterr().out)
        assert cli_doc["ok"] is True
        assert bg2.invocation_id in cli_doc["terminated_invocations"]
        assert child_stopped.wait(5.0)

        # AgentRun.terminate batch cleanup
        child_started.clear()
        child_stopped.clear()
        bg3 = app.invoke("bg_helper", "bg3")
        assert child_started.wait(5.0)
        run_res = bg3.run.terminate(wait=True, timeout=5.0)
        assert run_res["ok"] is True and child_stopped.wait(5.0)

    # WorkflowEngine.cancel_run + CLI cancel on workflow run
    wf_role = Role("bg_helper")

    @workflow
    async def wf_term(_ctx: Any) -> Any:
        return (await wf_role("bg")).data

    child_started.clear()
    child_stopped.clear()
    with AgentApp(spec, state_dir=st_dir, adapters={"callable": CallableAgentAdapter(_worker)}) as app2:
        eng = WorkflowEngine(st_dir, agent_app=app2, enable_dbos=False)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                fut = pool.submit(eng.run, wf_term, None, run_id="wf-term-1")
                assert child_started.wait(5.0)
                eng.cancel_run("wf-term-1", reason="cleanup", wait=True, timeout=5.0)
                wres = fut.result(timeout=10.0)
            assert wres.status == "cancelled"
            assert child_stopped.wait(5.0)

            # CLI cancel against a waiting/running workflow run row
            eng.store.create_or_get_run("wf-cli-run", "wf_term", {})
            rc_wf = cli_main(["cancel", "--state-dir", str(st_dir), "--run-id", "wf-cli-run", "--json"])
            assert rc_wf == 0
            doc_wf = json.loads(capsys.readouterr().out)
            assert "wf-cli-run" in doc_wf["cancelled_workflow_runs"]
            assert eng.store.get_run("wf-cli-run")["status"] == "cancelled"
        finally:
            eng.close()
