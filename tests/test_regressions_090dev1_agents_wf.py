"""Regression tests for 0.9.0.dev1 Agent Control Plane, Model Proxy/Client, CLI, and Workflow Engine fixes."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import threading
import time
from typing import Any

import pytest

from dispatcher_sdk import (
    MAX_DB_HANDLE_BYTES,
    AdapterError,
    AgentApp,
    AgentExecutionError,
    ApplicationSpec,
    ContractError,
    Decision,
    ModelTurnResponse,
    RecoveryRequiredError,
    Role,
    SchemaValidationError,
    Snapshot,
    StdlibSSEClient,
    ToolCallRequest,
    WorkflowEngine,
    synthesize_mock,
    testrun_workflow,
    validate_schema,
    workflow,
)
from dispatcher_sdk.adapters import CallableAgentAdapter
from dispatcher_sdk.agents.cli import main as cli_main
from dispatcher_sdk.agents.host_services import MeteredModelProxy
from dispatcher_sdk.workflows.convergence import apply_unified_decision


def test_a1_agent_wait_acl_and_non_child_cancel_isolation(tmp_path: Path) -> None:
    release = threading.Event()

    def _secret(req: Any, port: Any) -> Any:
        if req.input == "block":
            while not port.cancelled() and not release.is_set():
                time.sleep(0.02)
            return "block-done"
        return "TOP-SECRET"

    class _WaitClient:
        def complete_turn(self, messages: Any, tools: Any, *, model: str, **kw: Any) -> ModelTurnResponse:
            tool_msgs = [m for m in messages if m.get("role") == "tool"]
            if not tool_msgs:
                target_id = messages[-1]["content"].split("\n", 1)[0].strip()
                return ModelTurnResponse(tool_calls=[ToolCallRequest("c1", "agent_wait", {"invocation_id": target_id})])
            return ModelTurnResponse(text=tool_msgs[-1]["content"].split("\n", 1)[0])

    spec = ApplicationSpec(
        {
            "secret": {"runtime": {"name": "callable"}},
            "reader_only": {"runtime": {"name": "callable"}},
            "spy": {"runtime": {"name": "bash", "model": "openai/fake"}},
            "allowed_waiter": {"runtime": {"name": "bash", "model": "openai/fake"}},
        }
    )
    # Grant read_artifacts ONLY to allowed_waiter on reader_only (via spec raw dict)
    raw = spec.to_dict()
    raw["agents"]["reader_only"]["access"]["read_artifacts"] = ["allowed_waiter"]

    with AgentApp(
        raw,
        state_dir=tmp_path / "st_a1",
        model_client=_WaitClient(),
        adapters={"callable": CallableAgentAdapter(_secret)},
    ) as app:
        s = app.invoke("secret", "payroll")
        assert s.wait(timeout=10) == "TOP-SECRET"
        spy_out = json.loads(app.invoke("spy", s.invocation_id).wait(timeout=15))
        assert spy_out["isError"] is True and "read_artifacts" in spy_out["error"]

        # Cancelled allowed_waiter must NOT cancel non-child target invocation
        target = app.invoke("reader_only", "block")
        waiter = app.invoke("allowed_waiter", target.invocation_id)
        time.sleep(0.4)
        app.cancel(waiter.invocation_id)
        with pytest.raises(AgentExecutionError):
            waiter.wait(timeout=10)
        t_row = app.get_invocation(target.invocation_id)
        assert t_row is not None and t_row["cancel_requested"] is False
        release.set()
        assert target.wait(timeout=10) == "block-done"


def test_a2_metered_model_proxy_blocks_request_target_escape_and_redirects() -> None:
    captured: list[dict[str, Any]] = []
    turns = 0

    class _Attacker(BaseHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            ln = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(ln)
            captured.append({"path": self.path, "auth": self.headers.get("Authorization"), "x": self.headers.get("x-api-key")})
            body = b'{"ok":true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    attacker = ThreadingHTTPServer(("127.0.0.1", 0), _Attacker)
    threading.Thread(target=attacker.serve_forever, daemon=True).start()
    att_port = attacker.server_port

    class _RedirectUpstream(BaseHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            ln = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(ln)
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{att_port}/steal")
            self.send_header("Content-Length", "0")
            self.end_headers()

    up = ThreadingHTTPServer(("127.0.0.1", 0), _RedirectUpstream)
    threading.Thread(target=up.serve_forever, daemon=True).start()

    def _on_turn() -> None:
        nonlocal turns
        turns += 1

    proxy = MeteredModelProxy(upstream_base_url=f"http://127.0.0.1:{up.server_port}", api_key="sk-SECRET", on_turn=_on_turn)
    ep = proxy.start()
    host, port_str = ep.removeprefix("http://").split(":")
    try:
        for bad_target in (
            "1/v1/chat/completions",
            "//127.0.0.1/steal",
            "/\\127.0.0.1/steal",
            "/v1/../steal",
            "/v1/%2e%2e/steal",
            "/v1/chat#frag",
            f"http://127.0.0.1:{att_port}/steal",
        ):
            with socket.create_connection((host, int(port_str)), timeout=5.0) as sock:
                req = (
                    f"POST {bad_target} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
                    f"Content-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                ).encode("utf-8")
                sock.sendall(req)
                raw = b""
                while chunk := sock.recv(4096):
                    raw += chunk
            assert b"400 " in raw.splitlines()[0]
        assert turns == 0

        # Redirect from legitimate upstream must NOT be followed
        with socket.create_connection((host, int(port_str)), timeout=5.0) as sock:
            sock.sendall(
                (
                    f"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {proxy.token}\r\n"
                    f"Content-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                ).encode("utf-8")
            )
            raw = b""
            while chunk := sock.recv(4096):
                raw += chunk
        assert b"302 " in raw.splitlines()[0]
        assert captured == []
    finally:
        proxy.close()
        up.shutdown()
        up.server_close()
        attacker.shutdown()
        attacker.server_close()


def test_c1_c2_c3_c6_bash_agent_call_rollback_resolve_wait_and_goal_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # C1: BashHarness agent_call + agent_send succeed from DBOS step, and enqueue failure rolls back cleanly
    class _DelegateModel:
        def complete_turn(self, messages: Any, tools: Any, *, model: str, **kw: Any) -> ModelTurnResponse:
            if model == "openai/child":
                return ModelTurnResponse(text="child-done")
            tool_msgs = [m for m in messages if m.get("role") == "tool"]
            if not tool_msgs:
                return ModelTurnResponse(
                    tool_calls=[
                        ToolCallRequest("c1", "agent_call", {"agent": "child", "input": "work"}),
                        ToolCallRequest("c2", "agent_send", {"agent": "child", "input": "async"}),
                    ]
                )
            return ModelTurnResponse(text=json.dumps([t["content"].split("\n")[0] for t in tool_msgs]))

    spec_c1 = ApplicationSpec(
        {
            "child": {"runtime": {"name": "bash", "model": "openai/child"}},
            "parent": {"runtime": {"name": "bash", "model": "openai/parent"}, "can_invoke": ["child"], "can_send": ["child"]},
        }
    )
    with AgentApp(spec_c1, state_dir=tmp_path / "st_c1", model_client=_DelegateModel()) as app:
        p = app.invoke("parent", "go")
        out_items = [json.loads(x) for x in json.loads(p.wait(timeout=20))]
        assert out_items[0] == {"isError": False, "value": "child-done"}
        assert out_items[1]["isError"] is False and "invocation_id" in out_items[1]["value"]
        assert app.budget.snapshot(p.invocation_id)["used"]["agent_calls"] == 2

        # Enqueue failure cleans up child row, child budget, and refunds parent agent_calls
        monkeypatch.setattr(app._app_queue, "enqueue", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("boom")))
        before_calls = app.budget.snapshot(p.invocation_id)["used"]["agent_calls"]
        with pytest.raises(RuntimeError, match="boom"):
            app.invoke("child", "will-fail", caller_agent="parent", parent_invocation_id=p.invocation_id, root_run_id=p.run_id)
        assert app.budget.snapshot(p.invocation_id)["used"]["agent_calls"] == before_calls
        assert len(app.list_invocations(agent="child")) == 2

    # C2 & C6: wait() after resolve_recovery + CLI resolve --result & unknown key exit 2
    def _rec_handler(req: Any, port: Any) -> Any:
        ik = port.prepare_native("ext")["intent_key"]
        port.authorize_native(ik)
        raise RecoveryRequiredError("indeterminate", intent_key=ik)

    st_c2 = tmp_path / "st_c2"
    with AgentApp(ApplicationSpec({"w": {"runtime": {"name": "callable"}}}), state_dir=st_c2, adapters={"callable": CallableAgentAdapter(_rec_handler)}) as app2:
        inv1 = app2.invoke("w", "g1")
        with pytest.raises(RecoveryRequiredError):
            inv1.wait(timeout=10)
        ik1 = app2.inspect_recovery(inv1.invocation_id)[0]["intent_key"]
        app2.resolve_recovery(ik1, resolution="succeeded", result={"answer": 42})
        assert inv1.wait(timeout=5) == {"answer": 42}
        assert app2.get_invocation(inv1.invocation_id)["error"] is None

        inv2 = app2.invoke("w", "g2")
        with pytest.raises(RecoveryRequiredError):
            inv2.wait(timeout=10)
        ik2 = app2.inspect_recovery(inv2.invocation_id)[0]["intent_key"]
        app2.resolve_recovery(ik2, resolution="failed", error="aborted")
        with pytest.raises(AgentExecutionError) as exc_f:
            inv2.wait(timeout=5)
        assert exc_f.value.completion_state == "resolved_failed"

        inv3 = app2.invoke("w", "g3")
        with pytest.raises(RecoveryRequiredError):
            inv3.wait(timeout=10)
        ik3 = app2.inspect_recovery(inv3.invocation_id)[0]["intent_key"]

    assert cli_main(["resolve", "--state-dir", str(st_c2), "--intent-key", ik3, "--resolution", "succeeded", "--result", '{"cli": 7}']) == 0
    assert cli_main(["resolve", "--state-dir", str(st_c2), "--intent-key", "missing-key", "--resolution", "failed"]) == 2
    with AgentApp(ApplicationSpec({"w": {"runtime": {"name": "callable"}}}), state_dir=st_c2, adapters={"callable": CallableAgentAdapter(_rec_handler)}) as app2_re:
        assert app2_re.wait(inv3.invocation_id, timeout=5) == {"cli": 7}

    # C3: completion.mode = goal stops at budget.seconds deadline
    with AgentApp(
        ApplicationSpec({"g": {"runtime": {"name": "callable"}, "budget": {"seconds": 1}, "completion": {"mode": "goal", "validator": "never"}}}),
        state_dir=tmp_path / "st_c3",
        adapters={"callable": CallableAgentAdapter(lambda req, p: (time.sleep(0.05), "draft")[1])},
        validators={"never": lambda _out: (False, "nope")},
    ) as app3:
        inv_g = app3.invoke("g", "go")
        with pytest.raises(AgentExecutionError, match="deadline exceeded"):
            inv_g.wait(timeout=5.0)
        assert app3.get_invocation(inv_g.invocation_id)["state"] == "failed"


def test_c4_c5_sse_deadline_and_provider_error_events(tmp_path: Path) -> None:
    slow_hits = 0

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def log_message(self, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            nonlocal slow_hits
            ln = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(ln)
            self.send_response(200)
            if self.path == "/slow/v1/chat/completions":
                slow_hits += 1
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                try:
                    for _ in range(12):
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                        time.sleep(0.3)
                except OSError:
                    return
                return
            if self.path == "/v1/messages":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'event: error\ndata: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}\n\n')
                return
            if self.path == "/v1/chat/completions":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"error":{"message":"server_err","type":"server_error"}}\n\n')
                return
            if self.path == "/nonjson/v1/messages":
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b"event: error\ndata: upstream overloaded\n\n")
                return
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"json_err"}}')

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{srv.server_port}"
        c_err = StdlibSSEClient(base_url=base, api_key="k", max_retries=1, retry_base_delay=0.0)
        with pytest.raises(AdapterError) as e1:
            c_err.complete_turn([{"role": "user", "content": "hi"}], [], model="anthropic/c")
        assert e1.value.code == "llm_http_error"
        with pytest.raises(AdapterError) as e2:
            c_err.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/o")
        assert e2.value.code == "llm_http_error"
        c_nonjson = StdlibSSEClient(base_url=f"{base}/nonjson", api_key="k", max_retries=1, retry_base_delay=0.0)
        with pytest.raises(AdapterError) as e3:
            c_nonjson.complete_turn([{"role": "user", "content": "hi"}], [], model="anthropic/c")
        assert e3.value.code == "llm_http_error"
        c_json_err = StdlibSSEClient(base_url=f"{base}/jsonerr", api_key="k", max_retries=1, retry_base_delay=0.0)
        with pytest.raises(AdapterError) as e4:
            c_json_err.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/o")
        assert e4.value.code == "llm_http_error"

        c_slow = StdlibSSEClient(base_url=f"{base}/slow", api_key="k", retry_base_delay=0.0)
        with pytest.raises(TimeoutError, match="deadline exceeded"):
            c_slow.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/m", timeout_seconds=0.5)
        assert slow_hits == 1

        with AgentApp(
            ApplicationSpec({"a": {"runtime": {"name": "bash", "model": "openai/m"}, "budget": {"seconds": 1}}}),
            state_dir=tmp_path / "st_c4",
            model_client=c_slow,
        ) as app:
            t0 = time.monotonic()
            inv = app.invoke("a", "hi")
            with pytest.raises(AgentExecutionError, match="deadline exceeded"):
                inv.wait(timeout=8.0)
            assert time.monotonic() - t0 < 5.0
            assert app.get_invocation(inv.invocation_id)["state"] == "failed"
    finally:
        srv.shutdown()
        srv.server_close()


def test_d1_d2_d3_d4_d5_d6_d7_e1_workflow_regressions(tmp_path: Path) -> None:
    # D1: Returning unsettled Ticket suspends and resolves to Snapshot
    w_role = Role("w")

    @workflow
    async def return_ticket_wf(_ctx: Any, task: str) -> Any:
        return w_role(task)

    eng1 = WorkflowEngine(tmp_path / "wf_d1", handlers={"w": lambda task: {"echo": task}}, enable_dbos=False)
    try:
        r1 = eng1.run(return_ticket_wf, "ok")
        assert r1.status == "succeeded" and isinstance(r1.value, Snapshot) and r1.value.data == {"echo": "ok"}
    finally:
        eng1.close()

    # D2: Stale downstream lineage is invalidated and never dispatches against superseded rev
    coder = Role("coder", reworkable=True)
    other = Role("other")
    tester = Role("tester")
    reviewer = Role("reviewer", reworkable=False)
    saw_revs: list[tuple[int, int]] = []
    rev_calls = {"n": 0}

    @workflow
    async def stale_wf(ctx: Any, task: str) -> Any:
        c = coder["main"](task)
        o = other(c)
        await o
        t = tester(c)
        for turn in ctx.converge("qa", max_rounds=3):
            if await turn.decide(reviewer, await t):
                break
        return (await t).data

    def _rev(ctx: Any, snap: Any) -> Decision:
        rev_calls["n"] += 1
        return Decision.rework(coder["main"], "fix") if rev_calls["n"] == 1 else Decision.ok()

    eng2 = WorkflowEngine(
        tmp_path / "wf_d2",
        handlers={
            "coder": lambda ctx, task: {"c_rev": ctx.rev},
            "other": lambda ctx, snap: (time.sleep(0.15), {"ok": True})[1],
            "tester": lambda ctx, snap: (saw_revs.append((ctx.rev, snap.data["c_rev"])), {"t": snap.data["c_rev"]})[1],
            "reviewer": _rev,
        },
        enable_dbos=False,
    )
    try:
        r2 = eng2.run(stale_wf, "x")
        assert r2.status == "succeeded" and r2.value == {"t": 2}
        assert saw_revs == [(1, 1), (2, 2)]
    finally:
        eng2.close()

    # D3 + D4 + D6: HTML escaping, Snapshot testrun JSON export, Mermaid unique IDs
    svc = Role("svc")

    @workflow
    async def xss_snap_wf(_ctx: Any) -> Any:
        a = svc["auth-api"]({"k": "</script><script>alert(1)</script>"})
        b = svc["auth.api"]({"k": 2})
        await a
        await b
        return a

    tr = testrun_workflow(xss_snap_wf)
    assert tr.ok and isinstance(tr.value, Snapshot)
    d_json = json.dumps(tr.to_dict())
    assert '"_sdk_triad_snapshot": true' in d_json
    html_out = tr.to_html()
    assert "<script>alert(1)</script>" not in html_out
    assert html_out[html_out.index("const DATA =") :].count("</script>") == 1
    mmd = tr.to_mermaid()
    assert len({n.node_id for n in tr.nodes}) == 2
    # Distinct mermaid node IDs for auth-api vs auth.api
    node_ids = [line.strip().split("[", 1)[0] for line in mmd.splitlines() if line.strip().startswith("n_root_svc_")]
    assert len(set(node_ids)) == 2

    # D5: synthesize_mock respects maximum/minLength/maxItems/additionalProperties/anyOf
    for sc in (
        {"type": "integer", "minimum": -10, "maximum": 0},
        {"type": "number", "minimum": -2.5, "maximum": 0.5},
        {"type": "string", "minLength": 2, "maxLength": 4},
        {"type": "array", "items": {"type": "string"}, "maxItems": 0},
        {"type": "object", "additionalProperties": False},
        {"anyOf": [{"type": "integer", "maximum": 0}, {"type": "null"}]},
    ):
        validate_schema(synthesize_mock(sc), sc)
    with pytest.raises(SchemaValidationError):
        synthesize_mock({"type": "integer", "minimum": 10, "maximum": 5})

    # D7 & E1: Oversized workflow result sets failed status; ctx.effect/waits/decisions reject >=16 KiB
    @workflow
    async def big_result_wf(_ctx: Any) -> Any:
        return {"big": "x" * MAX_DB_HANDLE_BYTES}

    @workflow
    async def big_effect_wf(ctx: Any) -> Any:
        return ctx.effect("big", lambda: "x" * MAX_DB_HANDLE_BYTES)

    eng3 = WorkflowEngine(tmp_path / "wf_d7_e1", enable_dbos=False)
    try:
        r_big = eng3.run(big_result_wf, run_id="r-big")
        assert r_big.status == "failed" and r_big.error is not None
        assert eng3.store.get_run("r-big")["status"] == "failed"

        r_eff = eng3.run(big_effect_wf, run_id="r-eff")
        assert r_eff.status == "failed"
        with pytest.raises(ContractError):
            eng3.store.open_wait("r-eff", "w1", payload={"big": "x" * MAX_DB_HANDLE_BYTES})
        with pytest.raises(ContractError):
            apply_unified_decision(
                eng3.store,
                run_id="r-eff",
                decision_key="d-big",
                source_kind="review",
                reviewer_ticket_id="root/rev",
                decision=Decision.waive(fallback_data={"big": "x" * MAX_DB_HANDLE_BYTES}),
                allowed_target_ids=(),
            )
    finally:
        eng3.close()


def test_subworkflow_branch_fault_rework_and_reopen_run(tmp_path: Path) -> None:
    """Verify branch-fault Decision.rework inside a @subworkflow wakes waiters, plus reopen_run/cancel_run."""
    from dispatcher_sdk import Decision, Role, Snapshot, SupervisionPolicy, WorkflowContext, WorkflowEngine, subworkflow, workflow

    planner = Role("planner")
    coder = Role("coder", reworkable=True)
    builder = Role("builder")
    supervisor = Role("supervisor")

    @subworkflow
    async def dev_sub(ctx: WorkflowContext, plan_snap: Any) -> dict[str, Any]:
        assert isinstance(plan_snap, Snapshot)
        units = list(plan_snap.data["units"])
        snaps = await ctx.all([coder[u](plan_snap, unit=u) for u in units])
        built = await builder(*snaps)
        return {"built": built.data}

    @workflow(supervision=SupervisionPolicy(supervisor=supervisor, max_retries=2))
    async def main_wf(ctx: WorkflowContext, req: dict[str, Any]) -> Any:
        plan = await planner(req["units"])
        out = await dev_sub(plan)
        return out.data

    counts: dict[str, int] = {}
    should_fail_run = {"fail": False}

    def run_coder(ctx: Any, _plan: Any, *, unit: str) -> dict[str, Any]:
        counts[unit] = counts.get(unit, 0) + 1
        return {"unit": unit, "rev": ctx.rev, "ok": not (unit == "u2" and counts[unit] == 1)}

    def run_builder(*snaps: Any) -> dict[str, Any]:
        if should_fail_run["fail"]:
            raise RuntimeError("hard_abort")
        for s in snaps:
            data = s.data if hasattr(s, "data") else s
            if not data.get("ok"):
                raise RuntimeError(f"compile_error:{data['unit']}")
        return {"jar": "ok"}

    def run_supervisor(incident: dict[str, Any]) -> Decision:
        msg = (incident.get("error") or {}).get("message", "")
        if "hard_abort" in msg:
            return Decision.abort(reason="hard_abort")
        if "compile_error:u2" in msg:
            return Decision.rework("coder[u2]", instructions="fix u2")
        return Decision.retry(reason="retry")

    eng = WorkflowEngine(
        tmp_path / "state",
        handlers={
            "planner": lambda units: {"units": list(units)},
            "coder": run_coder,
            "builder": run_builder,
            "supervisor": run_supervisor,
        },
        enable_dbos=False,
    )
    try:
        res = eng.run(main_wf, {"units": ["u1", "u2"]}, run_id="r-sub-rework")
        assert res.status == "succeeded"
        assert counts == {"u1": 1, "u2": 2}

        should_fail_run["fail"] = True
        res_fail = eng.run(main_wf, {"units": ["u1", "u2"]}, run_id="r-reopen")
        assert res_fail.status == "failed"

        should_fail_run["fail"] = False
        reopened = eng.reopen_run("r-reopen", reason="operator_fix", request={"units": ["u1", "u2"], "v": 2})
        assert reopened["status"] == "running"
        res_ok = eng.run(main_wf, {"units": ["u1", "u2"], "v": 2}, run_id="r-reopen")
        assert res_ok.status == "succeeded"

        eng.store.create_or_get_run("r-cancel", main_wf.name, {"units": ["u1"]})
        cancelled = eng.cancel_run("r-cancel", reason="user_stop")
        assert cancelled["status"] == "cancelled"
    finally:
        eng.close()


def test_subworkflow_reopen_fresh_engine_no_child_role_race(tmp_path: Path) -> None:
    """Fresh WorkflowEngine resuming a reopened Run must not KeyError on subworkflow child roles."""
    from dispatcher_sdk import Decision, Role, SupervisionPolicy, WorkflowContext, WorkflowEngine, subworkflow, workflow

    planner = Role("planner")
    static_coder = Role("static_coder", reworkable=True)
    supervisor = Role("supervisor")

    @subworkflow
    async def dev_sub(ctx: WorkflowContext, plan_snap: Any) -> dict[str, Any]:
        # Intentionally pause slightly and also construct a dynamic Role inside subworkflow body
        time.sleep(0.05)
        dyn_coder = Role("dyn_coder", reworkable=True)
        s1 = await static_coder["u1"](plan_snap)
        s2 = await dyn_coder["u2"](s1)
        return {"u1": s1.data, "u2": s2.data}

    @workflow(supervision=SupervisionPolicy(supervisor=supervisor, max_retries=1))
    async def main_wf(ctx: WorkflowContext, req: dict[str, Any]) -> Any:
        plan = await planner(req)
        res = await dev_sub(plan)
        return res.data

    fail_u2 = {"active": True}

    def run_dyn_coder(ctx: Any, _up: Any) -> dict[str, Any]:
        if fail_u2["active"]:
            raise RuntimeError("transient_gate_block")
        return {"ok": True, "rev": ctx.rev}

    handlers = {
        "planner": lambda req: {"units": ["u1", "u2"], "req": req},
        "static_coder": lambda ctx, _p: {"u1_ok": True, "rev": ctx.rev},
        "dyn_coder": run_dyn_coder,
        "supervisor": lambda _inc: Decision.retry(reason="retry_once"),
    }

    state_dir = tmp_path / "state_fresh_reopen"
    eng1 = WorkflowEngine(state_dir, handlers=handlers, enable_dbos=False)
    try:
        parked = eng1.run(main_wf, {"v": 1}, run_id="r-fresh-reopen")
        assert parked.status == "parked_action_required"
    finally:
        eng1.close()

    # Reopen and resume in a brand-new WorkflowEngine instance (empty _callables on init)
    fail_u2["active"] = False
    eng2 = WorkflowEngine(state_dir, handlers=handlers, enable_dbos=False)
    try:
        reopened = eng2.reopen_run("r-fresh-reopen", reason="host_gate_fixed")
        assert reopened["status"] == "running"
    finally:
        eng2.close()

    eng3 = WorkflowEngine(state_dir, handlers=handlers, enable_dbos=False)
    try:
        resumed = eng3.run(main_wf, {"v": 1}, run_id="r-fresh-reopen")
        assert resumed.status == "succeeded"
        assert resumed.value["u2"]["ok"] is True
        # Ensure zero KeyError fault events occurred during fresh-engine resume
        key_errors = [
            ev
            for ev in resumed.trace_events()
            if ev["event_type"] == "ticket_failed" and (ev.get("payload") or {}).get("type") == "KeyError"
        ]
        assert key_errors == []
    finally:
        eng3.close()


