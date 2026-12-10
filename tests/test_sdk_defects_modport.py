"""Regression tests for ModPort SDK_DEFECTS.md fixes and Phase 1 D1/D2/D6/D7 changes."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import multiprocessing as mp
from pathlib import Path
import threading
import time
from typing import Any

import pytest

from dispatcher_sdk import (
    AdapterError,
    AgentApp,
    AgentExecutionError,
    ApplicationSpec,
    Decision,
    ModelTurnResponse,
    Role,
    RuntimeResult,
    StdlibSSEClient,
    ToolCallRequest,
    WorkflowEngine,
)
from dispatcher_sdk.agents._context import compact_messages_for_budget
from dispatcher_sdk.agents._sse_protocol import to_anthropic_messages
from dispatcher_sdk.agents.cli import main as cli_main
from dispatcher_sdk.agents.host_services import HostToolGateway
from dispatcher_sdk.adapters import CallableAgentAdapter
from dispatcher_sdk.workflows._run_lease import _ACTIVE_OWNERS, _ACTIVE_OWNERS_LOCK, DriverLease
from dispatcher_sdk.workflows._supervision import invoke_supervisor
from dispatcher_sdk.workflows.contracts import ContractError
from dispatcher_sdk.workflows.convergence import apply_unified_decision


def _mp_race_worker(state_dir_str: str, run_id: str, action: str, barrier: Any, out_q: Any) -> None:
    engine = WorkflowEngine(state_dir_str, enable_dbos=False)
    try:
        barrier.wait(10.0)
        if action == "reopen":
            try:
                res = engine.reopen_run(run_id, reason="mp-reopen")
                out_q.put(("reopen", res["status"]))
            except ContractError:
                out_q.put(("reopen", "blocked"))
        else:
            res = engine.cancel_run(run_id, reason="mp-cancel")
            out_q.put(("cancel", res["status"]))
    finally:
        engine.close()


def test_defect1_wait_and_ask_timeout_terminate_and_release_workspace_lock(tmp_path: Path) -> None:
    ws = tmp_path / "persistent_ws"
    ws.mkdir()
    started = threading.Event()

    def _worker(req: Any, port: Any) -> RuntimeResult:
        if req.input == "hold":
            started.set()
            while not port.cancelled():
                time.sleep(0.02)
            raise RuntimeError("cancelled")
        return RuntimeResult(output=f"ok:{req.input}")

    spec = ApplicationSpec(
        {
            "worker": {
                "runtime": {"name": "callable"},
                "workspace": {"mode": "persistent", "path": str(ws)},
                "recovery": {"cancel_grace_seconds": 1},
            }
        }
    )
    with AgentApp(
        spec,
        state_dir=tmp_path / "state_d1_wait",
        workspace_roots=[ws],
        adapters={"callable": CallableAgentAdapter(_worker)},
    ) as app:
        started.clear()
        inv = app.worker("hold")
        assert started.wait(3.0)
        assert (ws / ".AgentAppinfo").exists()

        with pytest.raises(TimeoutError):
            inv.wait(timeout=0.15)

        row = app.get_invocation(inv.invocation_id)
        assert row is not None and row["state"] in ("cancelled", "failed")
        assert app.worker("after").wait(timeout=5.0) == "ok:after"

        # Repeated terminate after wait timeout must remain an idempotent no-op.
        term_receipt = inv.terminate(wait=True)
        assert term_receipt["ok"] is True

        started.clear()
        with pytest.raises(TimeoutError):
            app.ask("worker", "hold", timeout=0.15)
        assert app.ask("worker", "ask-ok", timeout=5.0) == "ok:ask-ok"


def test_defect1_wait_cancel_on_timeout_false_allows_completion(tmp_path: Path) -> None:
    gate = threading.Event()
    started = threading.Event()

    def _worker(req: Any, port: Any) -> RuntimeResult:
        started.set()
        gate.wait(5.0)
        return RuntimeResult(output=f"done:{req.input}")

    spec = ApplicationSpec({"worker": {"runtime": {"name": "callable"}}})
    with AgentApp(
        spec,
        state_dir=tmp_path / "state_d1_optout",
        adapters={"callable": CallableAgentAdapter(_worker)},
    ) as app:
        inv = app.worker("slow")
        assert started.wait(3.0)
        with pytest.raises(TimeoutError):
            inv.wait(timeout=0.1, cancel_on_timeout=False)
        row = app.get_invocation(inv.invocation_id)
        assert row is not None and row["state"] in ("queued", "running")
        gate.set()
        assert inv.wait(timeout=5.0) == "done:slow"


def test_defect1_hostport_agent_call_cancels_child_but_agent_wait_preserves_non_child(tmp_path: Path) -> None:
    child_ws = tmp_path / "child_ws"
    child_ws.mkdir()
    child_started = threading.Event()
    child_cancelled = threading.Event()
    indep_started = threading.Event()
    indep_gate = threading.Event()

    def _handler(req: Any, port: Any) -> RuntimeResult:
        if req.agent == "child":
            if req.input == "hold":
                child_started.set()
                while not port.cancelled():
                    time.sleep(0.02)
                child_cancelled.set()
                raise RuntimeError("cancelled")
            return RuntimeResult(output=f"child:{req.input}")
        if req.agent == "parent":
            res = port.call_tool("agent_call", {"agent": "child", "input": "hold", "timeout_seconds": 0.15})
            return RuntimeResult(output=res)
        if req.agent == "independent":
            indep_started.set()
            indep_gate.wait(5.0)
            return RuntimeResult(output="indep:done")
        if req.agent == "observer":
            res = port.call_tool(
                "agent_wait",
                {"invocation_id": req.input["target_inv_id"], "timeout_seconds": 0.15},
            )
            return RuntimeResult(output=res)
        raise AssertionError(f"unexpected role {req.agent}")

    spec = ApplicationSpec(
        {
            "parent": {"runtime": {"name": "callable"}},
            "child": {
                "runtime": {"name": "callable"},
                "access": {"invoke": ["parent"]},
                "workspace": {"mode": "persistent", "path": str(child_ws)},
                "recovery": {"cancel_grace_seconds": 1},
            },
            "observer": {"runtime": {"name": "callable"}},
            "independent": {
                "runtime": {"name": "callable"},
                "access": {"read_artifacts": ["observer"]},
            },
        }
    )
    with AgentApp(
        spec,
        state_dir=tmp_path / "state_d1_hostport",
        workspace_roots=[child_ws],
        adapters={"callable": CallableAgentAdapter(_handler)},
    ) as app:
        parent_out = app.parent("go").wait(timeout=5.0)
        assert parent_out["isError"] is True
        assert "TimeoutError" in str(parent_out.get("error") or "")
        assert child_started.is_set()
        assert child_cancelled.wait(2.0)
        children = app.list_invocations(agent="child")
        assert len(children) == 1 and children[0]["state"] in ("cancelled", "failed")
        assert app.child("quick").wait(timeout=5.0) == "child:quick"

        indep = app.independent("wait-for-gate")
        assert indep_started.wait(3.0)
        obs_out = app.observer({"target_inv_id": indep.invocation_id}).wait(timeout=5.0)
        assert obs_out["isError"] is True
        assert "TimeoutError" in str(obs_out.get("error") or "")
        indep_row = app.get_invocation(indep.invocation_id)
        assert indep_row is not None and indep_row["state"] in ("queued", "running")
        indep_gate.set()
        assert indep.wait(timeout=5.0) == "indep:done"


def test_defect2_cancel_run_seals_failed_run_and_preserves_succeeded_and_idempotency(tmp_path: Path) -> None:
    engine = WorkflowEngine(tmp_path / "eng_d2", enable_dbos=False)
    try:
        store = engine.store
        store.create_or_get_run("r-failed", "wf", None)
        store.register_or_invalidate_ticket(
            run_id="r-failed",
            ticket_id="t1",
            scope_path="root",
            role="maker",
            instance_key=None,
            kind="role",
            reworkable=True,
            owner_loop_key=None,
            input_digest="d1",
            input_lineage=[],
            payload={"input": "x"},
        )
        store.open_wait("r-failed", "approval")
        store.update_run_status("r-failed", "failed", error={"type": "Boom", "message": "failed"})
        prev_rev = int(store.get_run("r-failed")["revision"])

        cancelled = engine.cancel_run("r-failed", reason="user_aborted")
        assert cancelled["status"] == "cancelled"
        assert cancelled["error"] == {"type": "Cancelled", "message": "user_aborted"}
        assert any(ev["event_type"] == "run_cancelled" for ev in store.trace_events("r-failed"))
        assert store.get_wait("r-failed", "approval")["state"] == "released"
        t1 = store.get_ticket("r-failed", "t1")
        assert t1 is not None and t1["state"] == "cancelled"

        with pytest.raises(ContractError, match="cancelled workflow run cannot be reopened"):
            engine.reopen_run("r-failed", reason="after-cancel")
        blocked = engine.recover_failed_run(
            "r-failed",
            reason="after-cancel",
            expected_epoch=0,
            expected_revision=prev_rev,
        )
        assert blocked["status"] == "blocked" and blocked["reason"] == "recovery_guard_changed"

        rev_after_cancel = int(cancelled["revision"])
        again = engine.cancel_run("r-failed", reason="second")
        assert again["status"] == "cancelled" and int(again["revision"]) == rev_after_cancel

        store.create_or_get_run("r-ok", "wf", None)
        store.update_run_status("r-ok", "succeeded", result={"done": True})
        res_ok = engine.cancel_run("r-ok", reason="late")
        assert res_ok["status"] == "succeeded" and res_ok["result"] == {"done": True}
    finally:
        engine.close()


def test_defect2_cancel_failed_run_notifies_driver_lease_after_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = WorkflowEngine(tmp_path / "eng_d2_lease", enable_dbos=False)
    try:
        store = engine.store
        store.create_or_get_run("r-rollback", "wf", None)
        store.update_run_status("r-rollback", "failed", error={"message": "boom"})
        observed: list[tuple[str, int]] = []
        monkeypatch.setattr(
            "dispatcher_sdk.workflows._run_lease.signal_superseded_drivers",
            lambda _url, rid, ep: observed.append((rid, ep)),
        )
        with pytest.raises(ValueError):
            with store.run_transaction("r-rollback", control=True):
                engine.cancel_run("r-rollback", reason="aborted")
                assert not observed
                raise ValueError("abort-tx")
        assert not observed
        assert store.get_run("r-rollback")["status"] == "failed"

        engine.cancel_run("r-rollback", reason="committed")
        assert observed == [("r-rollback", 1)]
    finally:
        monkeypatch.undo()
        engine.close()

    engine2 = WorkflowEngine(tmp_path / "eng_d2_real_lease", enable_dbos=False)
    lease = DriverLease(
        database_url=engine2.db.target.url,
        run_id="r-lease",
        owner_id="drv-cancel-test",
        driver_epoch=1,
        reopen_epoch=0,
        request=None,
    )
    with _ACTIVE_OWNERS_LOCK:
        _ACTIVE_OWNERS[lease.owner_id] = lease
    try:
        engine2.store.create_or_get_run("r-lease", "wf", None)
        engine2.store.update_run_status("r-lease", "failed", error={"message": "boom"})
        assert not lease.cancel_event.is_set()
        res = engine2.cancel_run("r-lease", reason="seal")
        assert res["status"] == "cancelled"
        assert lease.cancel_event.is_set()
    finally:
        with _ACTIVE_OWNERS_LOCK:
            _ACTIVE_OWNERS.pop(lease.owner_id, None)
        engine2.close()


def test_defect2_cli_cancel_run_id_seals_failed_while_all_preserves_failed(tmp_path: Path) -> None:
    state_dir = tmp_path / "cli_state"
    engine = WorkflowEngine(state_dir, enable_dbos=False)
    try:
        for rid, status in (
            ("r-failed-target", "failed"),
            ("r-failed-unrelated", "failed"),
            ("r-running-active", "running"),
        ):
            engine.store.create_or_get_run(rid, "wf", None)
            if status != "running":
                engine.store.update_run_status(rid, status, error={"message": "err"})
    finally:
        engine.close()

    rc_all = cli_main(["cancel", "--state-dir", str(state_dir), "--all", "--reason", "stop-all"])
    assert rc_all == 0

    check_eng = WorkflowEngine(state_dir, enable_dbos=False)
    try:
        assert check_eng.store.get_run("r-running-active")["status"] == "cancelled"
        assert check_eng.store.get_run("r-failed-target")["status"] == "failed"
        assert check_eng.store.get_run("r-failed-unrelated")["status"] == "failed"
    finally:
        check_eng.close()

    rc_one = cli_main(["cancel", "--state-dir", str(state_dir), "--run-id", "r-failed-target", "--reason", "seal-one"])
    assert rc_one == 0

    verify_eng = WorkflowEngine(state_dir, enable_dbos=False)
    try:
        assert verify_eng.store.get_run("r-failed-target")["status"] == "cancelled"
        assert any(ev["event_type"] == "run_cancelled" for ev in verify_eng.store.trace_events("r-failed-target"))
        assert verify_eng.store.get_run("r-failed-unrelated")["status"] == "failed"
    finally:
        verify_eng.close()


def test_defect2_multiprocess_cancel_vs_reopen_race_on_failed_run(tmp_path: Path) -> None:
    state_dir = tmp_path / "mp_race_state"
    ctx = mp.get_context("spawn")
    setup = WorkflowEngine(state_dir, enable_dbos=False)
    try:
        for idx in range(6):
            rid = f"r-race-{idx}"
            setup.store.create_or_get_run(rid, "wf", None)
            setup.store.update_run_status(rid, "failed", error={"message": "boom"})
    finally:
        setup.close()

    for idx in range(6):
        rid = f"r-race-{idx}"
        barrier = ctx.Barrier(2)
        out_q = ctx.Queue()
        p_reopen = ctx.Process(target=_mp_race_worker, args=(str(state_dir), rid, "reopen", barrier, out_q))
        p_cancel = ctx.Process(target=_mp_race_worker, args=(str(state_dir), rid, "cancel", barrier, out_q))
        p_reopen.start()
        p_cancel.start()
        p_reopen.join(timeout=20.0)
        p_cancel.join(timeout=20.0)
        assert p_reopen.exitcode == 0 and p_cancel.exitcode == 0
        results = dict([out_q.get(timeout=5.0), out_q.get(timeout=5.0)])
        assert results["cancel"] == "cancelled"
        assert results["reopen"] in ("running", "blocked")

    verify = WorkflowEngine(state_dir, enable_dbos=False)
    try:
        for idx in range(6):
            rid = f"r-race-{idx}"
            assert verify.store.get_run(rid)["status"] == "cancelled"
            with pytest.raises(ContractError):
                verify.reopen_run(rid, reason="after-race")
    finally:
        verify.close()


def test_d1_session_mode_new_and_supervisor_session_mode(tmp_path: Path) -> None:
    seen_callable_sessions: list[str | None] = []
    seen_sup_messages: list[list[dict[str, Any]]] = []
    seen_sup_sessions: list[str | None] = []

    def _callable(req: Any, port: Any) -> RuntimeResult:
        seen_callable_sessions.append(req.session_id)
        return RuntimeResult(output="ok", session_id=req.session_id)

    class _SupClient:
        def complete_turn(self, messages: Any, tools: Any, *, model: str, reasoning: Any = None, timeout_seconds: Any = None) -> ModelTurnResponse:
            seen_sup_messages.append([dict(m) for m in messages])
            has_tool_res = any(m.get("role") == "tool" for m in messages)
            if not has_tool_res:
                return ModelTurnResponse(
                    text="",
                    tool_calls=[
                        ToolCallRequest(
                            id="tc-sup",
                            name="submit_decision",
                            arguments={"action": "retry", "reason": "retry-fresh"},
                        )
                    ],
                )
            return ModelTurnResponse(text="submitted")

    spec = ApplicationSpec(
        {
            "new_worker": {"runtime": {"name": "callable"}, "session": {"mode": "new"}},
            "keyed_worker": {"runtime": {"name": "callable"}, "session": {"mode": "keyed"}},
            "sup_agent": {
                "runtime": {"name": "bash", "model": "openai/mock"},
                "session": {"mode": "keyed"},
            },
        }
    )
    with AgentApp(
        spec,
        state_dir=tmp_path / "d1_app",
        adapters={"callable": CallableAgentAdapter(_callable)},
        model_client=_SupClient(),
    ) as app:
        app.invoke("new_worker", "a", session_key="shared-k").wait(timeout=5.0)
        app.invoke("new_worker", "b", session_key="shared-k").wait(timeout=5.0)
        assert seen_callable_sessions[0] != seen_callable_sessions[1]

        app.invoke("keyed_worker", "a", session_key="shared-k").wait(timeout=5.0)
        app.invoke("keyed_worker", "b", session_key="shared-k").wait(timeout=5.0)
        assert seen_callable_sessions[2] == seen_callable_sessions[3]

        engine = WorkflowEngine(tmp_path / "d1_wf", agent_app=app, enable_dbos=False)
        try:
            engine.store.create_or_get_run("r-sup", "wf", None)
            sup_role = Role("sup_agent", session_mode="new")
            d1 = invoke_supervisor(
                engine,
                sup_role,
                {"kind": "branch_fault", "run_id": "r-sup", "ticket_id": "t1", "attempt": 1},
                allowed_targets=[],
            )
            d2 = invoke_supervisor(
                engine,
                sup_role,
                {"kind": "branch_fault", "run_id": "r-sup", "ticket_id": "t1", "attempt": 2},
                allowed_targets=[],
            )
            assert d1.action == "retry" and d2.action == "retry"
            for row in app.list_invocations(agent="sup_agent"):
                seen_sup_sessions.append(row["session_id"])
            assert len(seen_sup_messages) == 4
            # Second invocation starts fresh (same 2-message initial prompt prefix, no prior tool history).
            assert len(seen_sup_messages[0]) == 2 and len(seen_sup_messages[2]) == 2
            assert len(set(seen_sup_sessions)) == 2
        finally:
            engine.close()


def test_d2_submit_decision_targets_and_apply_unified_decision(tmp_path: Path) -> None:
    gw = HostToolGateway(
        invocation_id="inv-dec",
        agent="reviewer",
        run_id="r-d2",
        file_tools=None,
        scoped_knowledge=None,
        declared_artifacts={},
        on_publish_artifact=lambda _n, _v: {},
        context_payload={"decision_context": {"kind": "review"}},
    )
    tool_res = gw.call_tool(
        "submit_decision",
        {"action": "rework", "targets": ["a", "b"], "instructions": "fix both"},
    )
    assert tool_res["isError"] is False
    dec_dict = tool_res["decision"]
    assert dec_dict["targets"] == ["a", "b"] and dec_dict["target"] == "a"
    dec = Decision.coerce(dec_dict)
    assert dec.targets == ("a", "b") and dec.target == "a"

    engine = WorkflowEngine(tmp_path / "d2_wf", enable_dbos=False)
    try:
        store = engine.store
        store.create_or_get_run("r-d2", "wf", None)
        for tid, role, lineage in (
            ("t-a", "a", []),
            ("t-b", "b", []),
            ("t-c", "c", [["t-a", 1], ["t-b", 1]]),
        ):
            store.register_or_invalidate_ticket(
                run_id="r-d2",
                ticket_id=tid,
                scope_path="root",
                role=role,
                instance_key=None,
                kind="role",
                reworkable=True,
                owner_loop_key="root/loop",
                input_digest=f"d-{role}",
                input_lineage=lineage,
                payload={"role": role},
            )
            store.settle_ticket(
                run_id="r-d2",
                ticket_id=tid,
                rev=1,
                role=role,
                instance_key=None,
                input_digest=f"d-{role}",
                input_lineage=lineage,
                data={"done": role},
                artifacts={},
                git_commit=None,
                session_id=None,
                invocation_id=None,
            )
        outcome = apply_unified_decision(
            store,
            run_id="r-d2",
            decision_key="rev-1",
            source_kind="review",
            reviewer_ticket_id="t-rev",
            decision=dec,
            allowed_target_ids=["t-a", "t-b"],
            loop_key="root/loop",
            round_num=1,
        )
        assert outcome["action"] == "rework"
        assert set(outcome["target_ticket_ids"]) == {"t-a", "t-b"}
        assert set(outcome["affected_tickets"]) == {"t-a", "t-b", "t-c"}
        assert store.get_ticket("r-d2", "t-a")["state"] == "pending"
        assert store.get_ticket("r-d2", "t-b")["state"] == "pending"
        assert store.get_ticket("r-d2", "t-c")["state"] == "invalidated"
    finally:
        engine.close()


def test_d6_d7_anthropic_thinking_compaction_prefix_and_truncation(tmp_path: Path) -> None:
    thinking_blk = {"type": "thinking", "thinking": "analyze first", "signature": "sig-valid-1"}
    msgs: list[dict[str, Any]] = [
        {"role": "system", "content": "sys-prompt"},
        {"role": "user", "content": "go"},
        {
            "role": "assistant",
            "content": "",
            "thinking_blocks": [thinking_blk],
            "tool_calls": [{"id": "tc-1", "type": "function", "function": {"name": "bash", "arguments": '{"command":"false"}'}}],
        },
        {"role": "tool", "tool_call_id": "tc-1", "name": "bash", "content": "exit 1", "is_error": True},
    ]
    sys_txt, anth_msgs = to_anthropic_messages(msgs)
    assert sys_txt == "sys-prompt"
    assert anth_msgs[1]["role"] == "assistant"
    assert anth_msgs[1]["content"][0] == thinking_blk
    assert anth_msgs[1]["content"][1]["type"] == "tool_use"
    assert anth_msgs[2]["role"] == "user"
    assert anth_msgs[2]["content"][0]["is_error"] is True

    class _RefusalHandler(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            chunks = (
                'data: {"type":"message_start","message":{"usage":{"input_tokens":10}}}\n\n',
                'data: {"type":"message_delta","delta":{"stop_reason":"refusal"},"usage":{"output_tokens":1}}\n\n',
                'data: {"type":"message_stop"}\n\n',
            )
            for ch in chunks:
                self.wfile.write(ch.encode("utf-8"))
            self.wfile.flush()

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _RefusalHandler)
    thr = threading.Thread(target=srv.serve_forever, daemon=True)
    thr.start()
    try:
        client = StdlibSSEClient(base_url=f"http://127.0.0.1:{srv.server_port}", api_key="k")
        with pytest.raises(AdapterError) as exc_info:
            client.complete_turn([{"role": "user", "content": "hi"}], [], model="anthropic/claude-sonnet-4")
        assert exc_info.value.code == "llm_refusal"
    finally:
        srv.shutdown()
        srv.server_close()

    heavy_msgs: list[dict[str, Any]] = [{"role": "system", "content": "s"}, {"role": "user", "content": "u0"}]
    for i in range(5):
        heavy_msgs += [
            {
                "role": "assistant",
                "content": "",
                "reasoning_content": "R" * 400,
                "tool_calls": [{"id": f"c{i}", "type": "function", "function": {"name": "bash", "arguments": "{}"}}],
            },
            {"role": "tool", "tool_call_id": f"c{i}", "name": "bash", "content": "Y" * 1800},
        ]
    heavy_msgs += [
        {
            "role": "assistant",
            "content": "",
            "thinking_blocks": [thinking_blk],
            "tool_calls": [{"id": "c-recent", "type": "function", "function": {"name": "bash", "arguments": "{}"}}],
        },
        {"role": "tool", "tool_call_id": "c-recent", "name": "bash", "content": "ok"},
    ]
    compacted, did_compact = compact_messages_for_budget(heavy_msgs, max_input_tokens=1600, reserved_tokens=200, keep_recent_groups=2)
    assert did_compact is True
    recent_asst = [m for m in compacted if m.get("role") == "assistant" and m.get("thinking_blocks")]
    assert len(recent_asst) == 1 and recent_asst[0]["thinking_blocks"] == [thinking_blk]

    mode = {"scenario": "keyed"}
    seen_sys: list[str] = []

    class _HarnessClient:
        def __init__(self) -> None:
            self.calls = 0

        def complete_turn(self, messages: Any, tools: Any, *, model: str, reasoning: Any = None, timeout_seconds: Any = None) -> ModelTurnResponse:
            seen_sys.append(str(messages[0]["content"]))
            if mode["scenario"] == "keyed":
                return ModelTurnResponse(text="keyed-ok")
            if mode["scenario"] == "trunc_recover":
                self.calls += 1
                if self.calls == 1:
                    return ModelTurnResponse(text="part1-", stop_reason="length")
                return ModelTurnResponse(text="part2", stop_reason="end_turn")
            return ModelTurnResponse(text="cut-", stop_reason="max_tokens")

    client_obj = _HarnessClient()
    spec = ApplicationSpec(
        {
            "keyed": {"runtime": {"name": "bash", "model": "openai/mock"}, "session": {"mode": "keyed"}, "prompt_text": "p-v1"},
            "trunc": {"runtime": {"name": "bash", "model": "openai/mock"}},
        }
    )
    with AgentApp(spec, state_dir=tmp_path / "d7_app", model_client=client_obj) as app:
        inv1 = app.invoke("keyed", "one", session_key="cache-k")
        assert inv1.wait(timeout=5.0) == "keyed-ok"
        inv2 = app.invoke("keyed", "two", resume_from=inv1.invocation_id)
        assert inv2.wait(timeout=5.0) == "keyed-ok"
        assert len(seen_sys) == 2 and seen_sys[0] == seen_sys[1]

        mode["scenario"] = "trunc_recover"
        assert app.invoke("trunc", "go").wait(timeout=5.0) == "part1-part2"

        mode["scenario"] = "trunc_fail"
        with pytest.raises(AgentExecutionError, match="continuation prompts"):
            app.invoke("trunc", "fail").wait(timeout=5.0)
