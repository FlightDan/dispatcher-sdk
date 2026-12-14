"""Regression tests for bugs identified and fixed during 0.9.0.dev1 deep skeptical review."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import threading
import time
from typing import Any

import pytest

from _platform_support import executable_python_script

from dispatcher_sdk import (
    AgentApp,
    ApplicationSpec,
    ArtifactDecl,
    Decision,
    ModelTurnResponse,
    Role,
    Snapshot,
    StepContext,
    SupervisionPolicy,
    ToolCallRequest,
    WorkflowEngine,
    step,
    subworkflow,
    testrun_workflow,
    workflow,
)
from dispatcher_sdk.adapters import CallableAgentAdapter, OpenCodeAdapter
from dispatcher_sdk.agents.bash_harness import _build_tool_specs
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents.host_services import HostToolGateway, ScopedKnowledge


class _NullKnowledge:
    def read(self, scope: str, key: str) -> Any:
        return None

    def write(self, scope: str, key: str, value: Any) -> None:
        return None

    def list(self, scope: str) -> list[str]:
        return []


def test_subworkflow_supervisor_retry_invalidates_downstream_without_deadlock(tmp_path: Path) -> None:
    flaky = Role("flaky", reworkable=True)
    down = Role("down", reworkable=True)
    calls: dict[str, int] = {"flaky": 0, "down": 0}

    @subworkflow
    async def inner_sub(ctx: Any, seed: str) -> dict[str, Any]:
        t1 = flaky(seed)
        t2 = down(t1)
        return (await t2).data

    def _flaky(ctx: StepContext, seed: str) -> dict[str, Any]:
        calls["flaky"] += 1
        if calls["flaky"] == 1:
            raise RuntimeError("transient flaky failure")
        return {"seed": seed, "flaky_attempt": calls["flaky"], "rev": ctx.rev}

    def _down(ctx: StepContext, up: Snapshot[Any]) -> dict[str, Any]:
        calls["down"] += 1
        return {"up_attempt": up.data["flaky_attempt"], "down_rev": ctx.rev}

    def _sup(inc: dict[str, Any]) -> Decision:
        return Decision.retry("retry inside subworkflow")

    @workflow(supervision=SupervisionPolicy(supervisor=_sup, max_retries=2))
    async def top_wf(ctx: Any) -> dict[str, Any]:
        return (await inner_sub("x")).data

    eng = WorkflowEngine(tmp_path / "st_sub_retry", handlers={"flaky": _flaky, "down": _down}, enable_dbos=False)
    try:
        res = eng.run(top_wf, run_id="wf-sub-retry", raise_on_park=True)
        assert res.status == "succeeded"
        assert res.value == {"up_attempt": 2, "down_rev": 2}
        assert calls == {"flaky": 2, "down": 1}
    finally:
        eng.close()


def test_agent_app_wait_release_and_parallel_keyed_session_isolation(tmp_path: Path) -> None:
    # 1) Decision.wait -> release_wait must not hit stale AgentApp request_id dedup
    worker = Role("worker", reworkable=True)
    calls = {"n": 0}

    def _w_exec(req: Any, port: Any) -> dict[str, Any]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("needs external token")
        return {"ok": True, "calls": calls["n"]}

    def _sup(inc: dict[str, Any]) -> Decision:
        return Decision.wait("ext_gate", reason="wait before retry")

    @workflow(supervision=SupervisionPolicy(supervisor=_sup))
    async def wait_wf(_ctx: Any) -> dict[str, Any]:
        return (await worker("go")).data

    spec1 = ApplicationSpec({"worker": {"runtime": {"name": "callable"}}})
    app1 = AgentApp(spec1, state_dir=tmp_path / "st_wait", adapters={"callable": CallableAgentAdapter(_w_exec)})
    eng1 = WorkflowEngine(tmp_path / "st_wait", agent_app=app1, enable_dbos=False)
    try:
        r1 = eng1.run(wait_wf, run_id="rw-wait")
        assert r1.status == "waiting"
        assert calls["n"] == 1
        assert eng1.release_wait("rw-wait", "ext_gate", payload={"token": "ready"}) is True
        r2 = eng1.run(wait_wf, run_id="rw-wait", raise_on_park=True)
        assert r2.status == "succeeded" and r2.value == {"ok": True, "calls": 2}

        calls["n"] = 0
        rw1 = eng1.run(wait_wf, run_id="rw-reopen-wait")
        assert rw1.status == "waiting"
        eng1.reopen_run("rw-reopen-wait", reason="retry_from_waiting")
        rw2 = eng1.run(wait_wf, run_id="rw-reopen-wait", raise_on_park=True)
        assert rw2.status == "succeeded" and rw2.value == {"ok": True, "calls": 2}
    finally:
        eng1.close()
        app1.close()

    # 2) Parallel Role[key] shards with default session spec must get distinct sessions and run concurrently
    coder = Role("coder", reworkable=True, session_mode="keyed")
    rev = Role("reviewer")
    barrier = threading.Barrier(3, timeout=5.0)
    seen_sessions: dict[str, list[str | None]] = {}
    lock = threading.Lock()
    rework_done = {"v": False}

    def _shard_exec(req: Any, port: Any) -> dict[str, Any]:
        unit = str(req.input["unit"])
        if unit != "s1" or len(seen_sessions.get("s1", [])) == 0:
            if len(seen_sessions.get(unit, [])) == 0:
                # Only barriers on round 1 prove all 3 run concurrently without session_guard serialization
                barrier.wait()
        with lock:
            seen_sessions.setdefault(unit, []).append(req.session_id)
        return {"unit": unit, "rev": len(seen_sessions[unit]), "sess": req.session_id}

    def _rev_exec(req: Any, port: Any) -> dict[str, Any]:
        if not rework_done["v"]:
            rework_done["v"] = True
            return Decision.rework("coder[s1]", "polish s1").to_dict()
        return Decision.ok("all shards pass").to_dict()

    @workflow
    async def parallel_wf(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("qa", max_rounds=3):
            snaps = await ctx.all([coder[u](unit=u) for u in ("s0", "s1", "s2")])
            if await turn.decide(rev, snaps):
                return {"shards": [s.data for s in snaps]}
        raise AssertionError("unreachable")

    spec2b = ApplicationSpec(
        {
            "coder": {"runtime": {"name": "c_shard"}},
            "reviewer": {"runtime": {"name": "c_rev"}},
        }
    )
    app2b = AgentApp(
        spec2b,
        state_dir=tmp_path / "st_par2",
        adapters={
            "c_shard": CallableAgentAdapter(_shard_exec),
            "c_rev": CallableAgentAdapter(_rev_exec),
        },
    )
    eng2 = WorkflowEngine(tmp_path / "st_par2", agent_app=app2b, max_workers=4, enable_dbos=False)
    try:
        rp = eng2.run(parallel_wf, run_id="wf-par-sess", raise_on_park=True)
        assert rp.status == "succeeded"
        first_round_sessions = [seen_sessions[u][0] for u in ("s0", "s1", "s2")]
        assert len(set(first_round_sessions)) == 3
        assert len(seen_sessions["s1"]) == 2
        assert seen_sessions["s1"][0] == seen_sessions["s1"][1]
    finally:
        eng2.close()
        app2b.close()


def test_multigate_converge_duplicate_reviewer_and_frozen_subworkflow(tmp_path: Path) -> None:
    c1 = Role("coder", reworkable=True)
    g1 = Role("gate_style")
    g2 = Role("gate_qa")
    counts = {"c1": 0, "g1": 0, "step": 0, "g2": 0, "sub": 0}

    @step
    def build_step(ctx: StepContext, s: Snapshot[Any]) -> dict[str, Any]:
        counts["step"] += 1
        return {"built_rev": s.data["rev"]}

    @step
    def publish_step(ctx: StepContext, s: Snapshot[Any]) -> dict[str, Any]:
        return {"pub_rev": s.data.get("rev") or s.data.get("child")}

    @workflow
    async def wf_frozen_multigate(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("acc", max_rounds=4, freeze_on_converge=True):
            s = await c1()
            await turn.decide(g1, s)
            rep = await build_step(s)
            if await turn.decide(g2, rep):
                break
        pub = await publish_step(s)
        return {"rev": pub.data["pub_rev"], "counts": dict(counts)}

    @workflow
    async def wf_unfrozen_max2(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("acc", max_rounds=2, freeze_on_converge=False):
            s = await c1()
            await turn.decide(g1, s)
            if await turn.decide(g2, s):
                return {"rev": s.data["rev"], "round": turn.round}
        raise AssertionError("unreachable")

    @workflow
    async def wf_dup_reviewer(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("acc", max_rounds=3):
            s = await c1()
            await turn.decide(g1, s)
            if await turn.decide(g1, s, pass_num=2):
                return {"rev": s.data["rev"]}
        raise AssertionError("unreachable")

    @subworkflow
    async def frozen_child(ctx: Any, s: Snapshot[Any]) -> dict[str, Any]:
        counts["sub"] += 1
        return {"child": s.data["rev"]}

    @workflow
    async def wf_frozen_sub(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("acc", max_rounds=3, freeze_on_converge=True):
            s = await c1()
            sub_res = await frozen_child(s)
            if await turn.decide(g2, sub_res):
                break
        pub = await publish_step(sub_res)
        return {"child": pub.data["pub_rev"], "sub_calls": counts["sub"]}

    def _c1(ctx: StepContext) -> dict[str, Any]:
        counts["c1"] += 1
        return {"rev": ctx.rev}

    def _g1(ctx: StepContext, *args: Any, **kwargs: Any) -> Decision:
        counts["g1"] += 1
        return Decision.ok("style ok")

    def _g2(ctx: StepContext, snap: Snapshot[Any]) -> Decision:
        counts["g2"] += 1
        if counts["g2"] == 1:
            return Decision.rework(c1, "must rebuild")
        return Decision.ok("qa ok")

    eng = WorkflowEngine(
        tmp_path / "st_mg",
        handlers={"coder": _c1, "gate_style": _g1, "gate_qa": _g2},
        enable_dbos=False,
    )
    try:
        r1 = eng.run(wf_frozen_multigate, run_id="r-mg1", raise_on_park=True)
        assert r1.status == "succeeded" and r1.value["rev"] == 2
        assert r1.value["counts"] == {"c1": 2, "g1": 2, "step": 2, "g2": 2, "sub": 0}
        assert counts == {"c1": 2, "g1": 2, "step": 2, "g2": 2, "sub": 0}

        for k in counts:
            counts[k] = 0
        r2 = eng.run(wf_unfrozen_max2, run_id="r-mg2", raise_on_park=True)
        assert r2.status == "succeeded" and r2.value == {"rev": 2, "round": 2}
        assert counts["g1"] == 2 and counts["g2"] == 2

        # Duplicate unkeyed reviewer called twice in one converge turn
        dup_calls = {"n": 0}

        def _dup_g1(ctx: StepContext, s: Snapshot[Any], pass_num: int = 1) -> Decision:
            dup_calls["n"] += 1
            if pass_num == 2 and s.data["rev"] == 1:
                return Decision.rework(c1, "second pass rejected v1")
            return Decision.ok("ok")

        eng_dup = WorkflowEngine(tmp_path / "st_dup", handlers={"coder": _c1, "gate_style": _dup_g1}, enable_dbos=False)
        try:
            rd = eng_dup.run(wf_dup_reviewer, run_id="r-dup", raise_on_park=True)
            assert rd.status == "succeeded" and rd.value == {"rev": 2}
            assert dup_calls["n"] == 4
        finally:
            eng_dup.close()

        # Frozen replay reuses settled subworkflow without re-running
        for k in counts:
            counts[k] = 0
        rs = eng.run(wf_frozen_sub, run_id="r-sub-f", raise_on_park=True)
        assert rs.status == "succeeded" and rs.value == {"child": 2, "sub_calls": 2}
    finally:
        eng.close()


def test_opencode_adapter_local_serve_with_workflow_engine(tmp_path: Path) -> None:
    mock_bin = tmp_path / "mock_opencode.py"
    mock_bin.write_text(
        f"""#!{sys.executable}
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def do_POST(self):
        ln = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(ln).decode("utf-8"))
        out = {{"ok": True, "model": body["model"], "session_id": body.get("session_id")}}
        raw = json.dumps({{"output": out, "session_id": body.get("session_id") or "oc-sess-1"}}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
print(f"Listening on http://127.0.0.1:{{srv.server_address[1]}}", flush=True)
srv.serve_forever()
""",
        encoding="utf-8",
    )
    mock_bin = executable_python_script(mock_bin)

    coder = Role("coder", agent_config={"runtime": {"model": "openai/fake"}})

    @workflow
    async def oc_wf(_ctx: Any) -> dict[str, Any]:
        return (await coder("hello opencode")).data

    eng = WorkflowEngine(
        tmp_path / "st_oc",
        adapter=OpenCodeAdapter(executable=str(mock_bin)),
        enable_dbos=False,
    )
    try:
        res = eng.run(oc_wf, run_id="wf-oc-1", raise_on_park=True)
        assert res.status == "succeeded"
        assert res.value["ok"] is True and res.value["model"] == "openai/fake"
    finally:
        eng.close()


def test_submit_decision_tool_fields_validation_and_bash_harness_wait(tmp_path: Path) -> None:
    ft = FileTools(tmp_path, {"mode": "tools", "read": ["."], "write": ["."]})
    gw = HostToolGateway(
        invocation_id="inv-1",
        agent="rev",
        run_id="r1",
        file_tools=ft,
        scoped_knowledge=ScopedKnowledge(_NullKnowledge(), {"read": [], "write": []}, lambda: True),
        declared_artifacts={},
        on_publish_artifact=lambda n, v: {},
    )
    try:
        bad_act = gw.call_tool("submit_decision", {"action": "bogus"})
        assert bad_act["isError"] is True
        bad_wait = gw.call_tool("submit_decision", {"action": "wait"})
        assert bad_wait["isError"] is True
        ok_wait = gw.call_tool("submit_decision", {"action": "wait", "wait_key": "gate-1", "reason": "hold"})
        assert ok_wait["isError"] is False and ok_wait["decision"]["wait_key"] == "gate-1"
        ok_waive = gw.call_tool(
            "submit_decision",
            {
                "action": "waive",
                "target": "c1",
                "fallback_data": {"partial": True},
                "progress_metric": 0.42,
                "data": {"note": "accepted"},
                "report": {"k": 1},
            },
        )
        assert ok_waive["isError"] is False
        assert ok_waive["decision"]["fallback_data"] == {"partial": True}
        assert ok_waive["decision"]["progress_metric"] == 0.42
        assert ok_waive["decision"]["data"] == {"note": "accepted"}
        assert ok_waive["decision"]["report"] == {"k": 1}
    finally:
        gw.close()

    # Verify bash tool schema exposes full decision parameters
    from dispatcher_sdk.agents.ports import RuntimeRequest

    dummy_req = RuntimeRequest(
        invocation_id="i1",
        agent="rev",
        config={},
        prompt="",
        input="x",
        workspace=tmp_path,
        state_dir=tmp_path,
        session_id="s1",
        deadline=time.time() + 10.0,
        metadata={"decision_context": {"decision_key": "dk"}},
    )
    specs = {s["name"]: s for s in _build_tool_specs(dummy_req)}
    props = specs["submit_decision"]["parameters"]["properties"]
    for field_name in ("wait_key", "fallback_data", "report", "progress_metric", "data"):
        assert field_name in props

    # End-to-end BashHarnessAdapter submitting Decision.wait then Decision.ok
    turn_state = {"calls": 0}

    class _DecModelClient:
        def complete_turn(self, messages: Any, tools: Any, *, model: str, **kw: Any) -> ModelTurnResponse:
            if messages and messages[-1].get("role") == "tool":
                return ModelTurnResponse(text="done")
            turn_state["calls"] += 1
            if turn_state["calls"] == 1:
                return ModelTurnResponse(
                    tool_calls=[ToolCallRequest("tc1", "submit_decision", {"action": "wait", "wait_key": "ext"})]
                )
            return ModelTurnResponse(
                tool_calls=[ToolCallRequest("tc2", "submit_decision", {"action": "ok", "data": {"score": 99}})]
            )

    coder = Role("coder", reworkable=True)
    rev = Role("reviewer")

    @workflow
    async def bash_dec_wf(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("g", max_rounds=3):
            s = await coder("x")
            if await turn.decide(rev, s):
                return {"done": s.data}
        raise AssertionError("unreachable")

    spec = ApplicationSpec(
        {
            "coder": {"runtime": {"name": "c_fn"}},
            "reviewer": {"runtime": {"name": "bash", "model": "openai/fake"}},
        }
    )
    app = AgentApp(
        spec,
        state_dir=tmp_path / "st_bash_dec",
        model_client=_DecModelClient(),
        adapters={"c_fn": CallableAgentAdapter(lambda r, p: {"code": "ok"})},
    )
    eng = WorkflowEngine(tmp_path / "st_bash_dec", agent_app=app, enable_dbos=False)
    try:
        r1 = eng.run(bash_dec_wf, run_id="wf-bdec")
        assert r1.status == "waiting"
        assert eng.release_wait("wf-bdec", "ext") is True
        r2 = eng.run(bash_dec_wf, run_id="wf-bdec", raise_on_park=True)
        assert r2.status == "succeeded" and r2.value == {"done": {"code": "ok"}}
    finally:
        eng.close()
        app.close()


def test_testrun_circuit_breaker_dead_agent_and_non_git_artifacts() -> None:
    c = Role(
        "coder",
        reworkable=True,
        produces_git_commit=True,
        writable_paths=["src/**"],
        declared_artifacts={"rep": ArtifactDecl(name="rep", path="out/rep.md", include_in_git=False)},
    )
    rev = Role("reviewer")
    unused = Role("unused")

    @step
    def check_shards(ctx: StepContext, snaps: list[Snapshot[Any]]) -> dict[str, Any]:
        commits = [s.git_commit for s in snaps if s.git_commit is not None]
        assert len(commits) == 2
        for cm in commits:
            assert cm.changed_files()
        mres = ctx.git.merge_commits(None, [cm.head_sha for cm in commits], raise_on_conflict=True)
        assert mres.merged_commit is not None and len(mres.merged_commit.changed_files()) >= 2
        return {"merged_count": len(mres.merged_commit.changed_files())}

    @workflow
    async def wf_tight_breaker(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("g", max_rounds_per_target=1, max_stagnant_rounds=1):
            snaps = await ctx.all([c["s0"](), c["s1"]()])
            merged = await check_shards(snaps)
            if await turn.decide(rev, snaps):
                return merged.data
        raise AssertionError("unreachable")

    tr_ok = testrun_workflow(wf_tight_breaker)
    assert tr_ok.ok is True and tr_ok.status == "succeeded", tr_ok.errors
    assert tr_ok.value["merged_count"] >= 2

    @workflow
    async def wf_unawaited(_ctx: Any) -> dict[str, Any]:
        _orphan = unused("never awaited")
        return {"ok": True}

    tr_dead = testrun_workflow(wf_unawaited)
    assert tr_dead.ok is False
    assert any(d.code == "dead_agent" and d.role == "unused" for d in tr_dead.diagnostics)


def test_reopen_reset_frozen_nested_subworkflow_and_supervisor_failure(tmp_path: Path) -> None:
    coder = Role("coder", reworkable=True)
    rev = Role("reviewer")
    state = {"c_calls": 0, "r_calls": 0}

    @workflow
    async def wf_frozen(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("acc", max_rounds=3, freeze_on_converge=True):
            s = await coder()
            if await turn.decide(rev, s):
                return s.data
        raise AssertionError("unreachable")

    eng = WorkflowEngine(
        tmp_path / "st_rf",
        handlers={
            "coder": lambda ctx: (state.__setitem__("c_calls", state["c_calls"] + 1), {"c": state["c_calls"]})[1],
            "reviewer": lambda ctx, s: (state.__setitem__("r_calls", state["r_calls"] + 1), Decision.ok("ok"))[1],
        },
        enable_dbos=False,
    )
    try:
        r1 = eng.run(wf_frozen, run_id="wf-rf", raise_on_park=True)
        assert r1.value == {"c": 1} and state == {"c_calls": 1, "r_calls": 1}
        eng.reopen_run("wf-rf", reset_stage="coder")
        r2 = eng.run(wf_frozen, run_id="wf-rf", raise_on_park=True)
        assert r2.value == {"c": 2} and state == {"c_calls": 2, "r_calls": 2}
    finally:
        eng.close()

    # Nested dynamic @subworkflow inside @subworkflow
    @subworkflow
    async def inner_dyn(_ctx: Any, v: int) -> dict[str, Any]:
        return {"v": (await coder(v)).data["v"]}

    @subworkflow
    async def outer_dyn(_ctx: Any, v: int) -> dict[str, Any]:
        return (await inner_dyn(v)).data

    @workflow
    async def top_dyn(_ctx: Any) -> dict[str, Any]:
        return (await outer_dyn(7)).data

    eng_dyn = WorkflowEngine(tmp_path / "st_dyn", handlers={"coder": lambda ctx, v: {"v": v * 2}}, enable_dbos=False)
    try:
        rd = eng_dyn.run(top_dyn, run_id="wf-dyn", raise_on_park=True)
        assert rd.status == "succeeded" and rd.value == {"v": 14}
    finally:
        eng_dyn.close()

    # Supervisor crash must mark ticket & run failed instead of leaving 'supervising'
    @workflow(supervision=SupervisionPolicy(supervisor=lambda inc: (_ for _ in ()).throw(RuntimeError("sup boom"))))
    async def sup_crash_wf(_ctx: Any) -> Any:
        return (await coder()).data

    eng_sc = WorkflowEngine(
        tmp_path / "st_sc",
        handlers={"coder": lambda ctx: (_ for _ in ()).throw(RuntimeError("task boom"))},
        enable_dbos=False,
    )
    try:
        with pytest.raises(RuntimeError, match="sup boom"):
            eng_sc.run(sup_crash_wf, run_id="wf-sc")
        assert eng_sc.store.get_run("wf-sc")["status"] == "failed"
        assert eng_sc.store.get_ticket("wf-sc", "root/coder")["state"] == "failed"
    finally:
        eng_sc.close()

    # AgentApp + DirtyWorkspaceError propagates dirty_paths/error_type to branch supervisor incident
    guarded_coder = Role("coder", produces_git_commit=True, writable_paths=["src/**"], reworkable=True)
    incidents: list[dict[str, Any]] = []
    dirty_once = {"done": False}

    def _dirty_or_clean(req: Any, port: Any) -> dict[str, Any]:
        if not dirty_once["done"]:
            dirty_once["done"] = True
            p = req.workspace / "secrets" / "leak.txt"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("oops", encoding="utf-8")
            return {"bad": True}
        src = req.workspace / "src" / "good.py"
        src.parent.mkdir(parents=True, exist_ok=True)
        src.write_text("ok = True\n", encoding="utf-8")
        return {"good": True}

    def _sup_dirty(inc: dict[str, Any]) -> Decision:
        incidents.append(inc)
        return Decision.retry("write only under src/**")

    @workflow(supervision=SupervisionPolicy(supervisor=_sup_dirty, max_retries=1))
    async def dirty_wf(_ctx: Any) -> dict[str, Any]:
        return (await guarded_coder()).data

    spec_d = ApplicationSpec({"coder": {"runtime": {"name": "callable"}}})
    app_d = AgentApp(spec_d, state_dir=tmp_path / "st_dirty", adapters={"callable": CallableAgentAdapter(_dirty_or_clean)})
    eng_d = WorkflowEngine(tmp_path / "st_dirty", agent_app=app_d, enable_dbos=False)
    try:
        r_d = eng_d.run(dirty_wf, run_id="wf-dirty", raise_on_park=True)
        assert r_d.status == "succeeded" and r_d.value == {"good": True}
        assert len(incidents) == 1
        assert incidents[0]["error"].get("error_type") == "DirtyWorkspaceError"
        assert "secrets/leak.txt" in incidents[0]["dirty_paths"]
    finally:
        eng_d.close()
        app_d.close()


def test_user_declared_counters_inline_faults_and_reset_decision_payload_refresh(
    tmp_path: Path,
) -> None:
    from dispatcher_sdk import DurableCounter, DurableVar, TicketFaultError

    coder = Role("coder", reworkable=True)
    reviewer = Role("reviewer")
    state = {"coder_calls": 0, "step_calls": 0, "rev_calls": 0, "approve_on": 99}

    @step
    def check_step(ctx: StepContext, val: Any) -> dict[str, Any]:
        del ctx
        state["step_calls"] += 1
        if state["step_calls"] <= 2:
            raise RuntimeError(f"step boom {state['step_calls']}")
        return {"checked": val.data["c"]}

    def sup_handler(inc: dict[str, Any]) -> Decision:
        del inc
        return Decision.rework(coder, instructions="fix step failure")

    def coder_handler(ctx: StepContext) -> dict[str, Any]:
        del ctx
        state["coder_calls"] += 1
        return {"c": state["coder_calls"]}

    def reviewer_handler(ctx: StepContext, chk: Any) -> Decision:
        del ctx
        state["rev_calls"] += 1
        if state["rev_calls"] < state["approve_on"]:
            return Decision.rework(coder, instructions=f"review rework {state['rev_calls']}")
        return Decision.ok(f"approved {chk.data['checked']}")

    # 1. Verify unchecked faulted Snapshot.data fails fast with TicketFaultError
    @workflow(supervision=SupervisionPolicy(supervisor=sup_handler, max_retries=2))
    async def unchecked_fault_wf(ctx: Any) -> dict[str, Any]:
        for turn in ctx.converge("unchecked", inline_faults=True):
            _ = turn
            c = await coder()
            chk = await check_step(c)
            return {"bad": chk.data["checked"]}
        raise AssertionError("unreachable")

    eng_u = WorkflowEngine(
        tmp_path / "st_unchecked",
        handlers={"coder": coder_handler, "check_step": check_step},
        enable_dbos=False,
    )
    try:
        r_u = eng_u.run(unchecked_fault_wf, run_id="wf-unchecked", raise_on_park=False)
        assert r_u.status == "failed"
        assert r_u.error is not None and "step boom 1" in r_u.error["message"]
    finally:
        eng_u.close()

    # 2. Reset counters & verify full user-declared counter separation + park + reopen
    state.update(coder_calls=0, step_calls=0, rev_calls=0, approve_on=99)

    @workflow(supervision=SupervisionPolicy(supervisor=sup_handler, max_retries=2))
    async def dev_wf(ctx: Any) -> dict[str, Any]:
        fault_count: DurableCounter = ctx.counter("fault_count", reset_on_reopen=True)
        review_count: DurableCounter = ctx.counter("review_count", reset_on_reopen=True)
        total_events: DurableCounter = ctx.counter("total_events", reset_on_reopen=False)
        target_counts: DurableVar[dict[str, int]] = ctx.var("target_counts", {}, reset_on_reopen=True)

        for turn in ctx.converge("dev", inline_faults=True):
            c = await coder()
            assert c.ok and c.fault is None
            chk = await check_step(c)
            if not chk.ok:
                assert isinstance(chk.fault, TicketFaultError)
                fault_count += 1
                total_events += 1
                await turn.dispatch_fault(chk.fault)
                continue

            verdict = await turn.review(reviewer, chk)
            if verdict.action == "rework":
                review_count += 1
                total_events += 1
                counts = dict(target_counts.get())
                for tid in verdict.target_ticket_ids:
                    counts[tid] = counts.get(tid, 0) + 1
                target_counts.set(counts)
                if max(counts.values(), default=0) >= 2:
                    await turn.park(
                        "user cap exceeded: max_review_per_target=2",
                        decision=verdict,
                        report={"fault_count": int(fault_count), "target_rework_counts": counts},
                    )
            if await turn.apply(verdict):
                return {
                    "checked": chk.data["checked"],
                    "fault_count": int(fault_count),
                    "review_count": int(review_count),
                    "total_events": int(total_events),
                    "target_counts": target_counts.get(),
                }
        raise AssertionError("unreachable")

    eng = WorkflowEngine(
        tmp_path / "st_sup_counts",
        handlers={"coder": coder_handler, "check_step": check_step, "reviewer": reviewer_handler},
        enable_dbos=False,
    )
    try:
        parked = eng.run(dev_wf, run_id="wf-sup-counts", raise_on_park=False)
        assert parked.status == "parked_action_required"
        assert state["step_calls"] == 4
        assert state["rev_calls"] == 2
        # 2 step-fault reworks + 2 review reworks (second parked)
        assert parked.parked_report is not None
        assert parked.parked_report["fault_count"] == 2
        assert parked.parked_report["target_rework_counts"] == {"root/converge:dev/coder": 2}
        found_f0, val_f0 = eng.store.get_effect("wf-sup-counts", "__state__:e0:root:fault_count")
        found_r0, val_r0 = eng.store.get_effect("wf-sup-counts", "__state__:e0:root:review_count")
        found_tot, val_tot = eng.store.get_effect("wf-sup-counts", "__state__:global:root:total_events")
        assert (found_f0, val_f0) == (True, 2)
        assert (found_r0, val_r0) == (True, 2)
        assert (found_tot, val_tot) == (True, 4)

        state["approve_on"] = 3
        eng.reopen_run("wf-sup-counts", reason="reopen with fresh epoch counters", reset_stage="reviewer")
        resumed = eng.run(dev_wf, run_id="wf-sup-counts", raise_on_park=True)
        assert resumed.status == "succeeded"
        # Epoch 1 reset per-epoch counters while global counter preserved total across epochs
        assert resumed.value == {
            "checked": 4,
            "fault_count": 0,
            "review_count": 0,
            "total_events": 4,
            "target_counts": {},
        }
        rev_ticket = eng.store.get_ticket("wf-sup-counts", "root/converge:dev/reviewer")
        assert rev_ticket is not None
        assert rev_ticket["payload"]["_sdk_decision_context"]["decision_key"] == "root/converge:dev:r4:reviewer"
    finally:
        eng.close()

    # 3. Verify register_or_invalidate_ticket refreshes pending payload_json on matching input_digest
    eng_p = WorkflowEngine(tmp_path / "st_payload_refresh", handlers={}, enable_dbos=False)
    try:
        eng_p.store.create_or_get_run("wf-pr", "demo", {})
        row1, st1 = eng_p.store.register_or_invalidate_ticket(
            run_id="wf-pr", ticket_id="root/rev", scope_path="root", role="rev",
            instance_key=None, kind="decision", reworkable=False, owner_loop_key=None,
            input_digest="same-digest", input_lineage=[], payload={"v": 1, "_sdk_decision_context": {"max_rounds": 3}},
        )
        assert st1 == "created" and row1["payload"]["_sdk_decision_context"]["max_rounds"] == 3
        row2, st2 = eng_p.store.register_or_invalidate_ticket(
            run_id="wf-pr", ticket_id="root/rev", scope_path="root", role="rev",
            instance_key=None, kind="decision", reworkable=False, owner_loop_key=None,
            input_digest="same-digest", input_lineage=[], payload={"v": 2, "_sdk_decision_context": {"max_rounds": 9}},
        )
        assert st2 == "pending" and row2["payload"]["_sdk_decision_context"]["max_rounds"] == 9
    finally:
        eng_p.close()


def test_openai_usage_extracts_cache_and_reasoning_without_double_counting(tmp_path: Path) -> None:
    """OpenAI streaming & non-streaming responses extract prompt cache and reasoning breakdown cleanly."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import threading

    from dispatcher_sdk.agents.app import AgentApp
    from dispatcher_sdk.agents.model_client import StdlibSSEClient, _extract_openai_usage
    from dispatcher_sdk.core.budget import BudgetSpec

    # 1. Pure usage reconciliation across OpenAI inclusive, DeepSeek, and Anthropic-bridged proxy formats
    assert _extract_openai_usage({
        "prompt_tokens": 1000,
        "completion_tokens": 200,
        "total_tokens": 1200,
        "prompt_tokens_details": {"cached_tokens": 800, "cache_write_tokens": 50},
        "completion_tokens_details": {"reasoning_tokens": 140},
    }) == (150, 200, 50, 800, 140)
    assert _extract_openai_usage({
        "prompt_tokens": 1000,
        "completion_tokens": 100,
        "total_tokens": 1100,
        "prompt_cache_hit_tokens": 750,
        "prompt_cache_miss_tokens": 250,
        "completion_tokens_details": {"reasoning_tokens": 60},
    }) == (250, 100, 0, 750, 60)
    assert _extract_openai_usage({
        "prompt_tokens": 200,
        "completion_tokens": 50,
        "total_tokens": 1150,
        "prompt_tokens_details": {"cached_tokens": 800, "cached_creation_tokens": 100},
        "completion_tokens_details": {"reasoning_tokens": 30},
    }) == (200, 50, 100, 800, 30)
    # Placeholder zero miss_tokens must not zero out uncached input when prompt_tokens > 0
    assert _extract_openai_usage({
        "prompt_tokens": 500,
        "completion_tokens": 25,
        "total_tokens": 525,
        "prompt_cache_miss_tokens": 0,
        "prompt_cache_hit_tokens": 0,
    }) == (500, 25, 0, 0, 0)

    # 2. Live HTTP OpenAI SSE + non-SSE + BudgetLedger ancestor rollup via BashHarnessAdapter
    mode = {"stream": True}

    class _UsageHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or "0")
            if length:
                self.rfile.read(length)
            if mode["stream"]:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                chunks = [
                    {"choices": [{"index": 0, "delta": {"role": "assistant", "content": "done"}, "finish_reason": "stop"}]},
                    {
                        "choices": [],
                        "usage": {
                            "prompt_tokens": 1000,
                            "completion_tokens": 120,
                            "total_tokens": 1120,
                            "prompt_tokens_details": {"cached_tokens": 750, "cache_write_tokens": 50, "cached_creation_tokens": 0},
                            "completion_tokens_details": {"reasoning_tokens": 80},
                        },
                    },
                ]
                for ch in chunks:
                    self.wfile.write(f"data: {json.dumps(ch)}\n\n".encode("utf-8"))
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            else:
                body = json.dumps({
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                    "usage": {
                        "prompt_tokens": 400,
                        "completion_tokens": 60,
                        "total_tokens": 460,
                        "prompt_tokens_details": {"cached_tokens": 300},
                        "completion_tokens_details": {"reasoning_tokens": 45},
                    },
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _UsageHandler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        client = StdlibSSEClient(base_url=f"http://127.0.0.1:{port}/v1", api_key="k")
        # Streaming check
        resp_sse = client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/mock-m")
        assert resp_sse.input_tokens == 200
        assert resp_sse.cache_creation_input_tokens == 50
        assert resp_sse.cache_read_input_tokens == 750
        assert resp_sse.output_tokens == 120
        assert resp_sse.reasoning_tokens == 80
        assert ModelTurnResponse.from_dict(resp_sse.to_dict()).reasoning_tokens == 80

        # Non-streaming check
        mode["stream"] = False
        resp_json = client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/mock-m")
        assert (resp_json.input_tokens, resp_json.cache_read_input_tokens, resp_json.output_tokens, resp_json.reasoning_tokens) == (100, 300, 60, 45)

        # End-to-end BashHarnessAdapter -> BudgetLedger rollup (zero double-counting!)
        mode["stream"] = True
        ws = tmp_path / "ws"
        ws.mkdir()
        spec = ApplicationSpec({"worker": {"runtime": {"name": "bash", "model": "openai/mock-m"}, "session": {"mode": "new"}}})
        app = AgentApp(spec, state_dir=tmp_path / "state", model_client=client, workspace_roots=[ws], start_triggers=False)
        try:
            app.budget.initialize_scope(
                scope_id="run:run-usage-1",
                root_run_id="run-usage-1",
                configured=BudgetSpec(seconds=60.0, agent_calls=8, model_turns=16, tokens=5000),
            )
            call = app.invoke(
                "worker",
                {"task": "check"},
                workspace=ws,
                root_run_id="run-usage-1",
                parent_budget_scope_id="run:run-usage-1",
                timeout=15.0,
            )
            call.wait(timeout=15.0)
            snap = app.budget.snapshot("run:run-usage-1")
            used = snap["used"]
            assert used["tokens"] == 1120
            assert used["input_tokens"] == 200
            assert used["cache_creation_input_tokens"] == 50
            assert used["cache_read_input_tokens"] == 750
            assert used["output_tokens"] == 120
            assert used["reasoning_tokens"] == 80
        finally:
            app.close()
    finally:
        server.shutdown()
        server.server_close()


def test_subworkflow_inline_faults_wakes_and_retries_without_deadlock(tmp_path):
    from dispatcher_sdk.workflows import Role, WorkflowEngine, step, subworkflow, workflow

    role_adapt = Role("adapt", reworkable=False)

    @step(name="validate")
    def step_validate(ctx, *, cand, attempt):
        if attempt == 2:
            raise RuntimeError("transient validate fault on attempt 2")
        return {"status": "passed", "attempt": attempt, "cand": cand.data}

    @subworkflow(name="prep_pipeline")
    async def subwf_prep(ctx, *, max_attempts=3):
        last_err = None
        for attempt in range(1, max_attempts + 1):
            with ctx.inline_faults(True):
                cand = await role_adapt[f"a{attempt}"](attempt=attempt)
            if not cand.ok:
                last_err = cand.fault.error.get("message")
                continue
            with ctx.inline_faults(True):
                val = await step_validate(cand=cand, attempt=attempt)
            if not val.ok:
                last_err = val.fault.error.get("message")
                continue
            return val.data
        await ctx.park(f"exhausted after {max_attempts}: {last_err}", report={"last_err": last_err})

    @workflow(name="root_wf")
    async def root_wf(ctx, req):
        return (await subwf_prep(max_attempts=int(req["max_attempts"]))).data

    calls = []

    def handle_adapt(ctx, *, attempt):
        calls.append(attempt)
        if attempt == 1:
            raise RuntimeError("transient adapt fault on attempt 1")
        return {"ok_from": attempt}

    engine = WorkflowEngine(state_dir=tmp_path / "sdk", handlers={"adapt": handle_adapt}, enable_dbos=False)
    try:
        res = engine.run(root_wf, {"max_attempts": 3}, run_id="r-subwf-inline-ok")
        assert res.status == "succeeded"
        assert res.value == {"status": "passed", "attempt": 3, "cand": {"ok_from": 3}}
        assert calls == [1, 2, 3]

        calls.clear()
        res_park = engine.run(root_wf, {"max_attempts": 2}, run_id="r-subwf-inline-park")
        assert res_park.status == "parked_action_required"
        assert calls == [1, 2]
        assert "transient validate fault" in str((engine.store.get_run("r-subwf-inline-park").get("parked_report") or {}).get("last_err"))
    finally:
        engine.close()


def test_reopen_and_recover_preserve_consumed_inline_faulted_tickets(tmp_path):
    from dispatcher_sdk import BudgetSpec
    from dispatcher_sdk.workflows import Role, WorkflowEngine, step, subworkflow, workflow

    role_adapt = Role("adapt", reworkable=False)
    calls = []
    phase = {"adapt_ok": False, "lock_fail": True}

    @step(name="lock")
    def step_lock(ctx, *, cand):
        calls.append("lock")
        if phase["lock_fail"]:
            raise RuntimeError("transient lock failure")
        return {"locked": cand.data}

    @subworkflow(name="epoch_prep")
    async def subwf_epoch_prep(ctx):
        for epoch in range(0, ctx.reopen_epoch + 1):
            for attempt in range(1, 4):
                with ctx.inline_faults(True):
                    cand = await role_adapt[f"e{epoch}_a{attempt}"](epoch=epoch, attempt=attempt)
                if not cand.ok:
                    continue
                return (await step_lock(cand=cand)).data
            if epoch == ctx.reopen_epoch:
                await ctx.park(f"epoch {epoch} exhausted", report={"epoch": epoch})
        raise RuntimeError("unreachable")

    @workflow(name="epoch_wf")
    async def epoch_wf(ctx):
        return (await subwf_epoch_prep()).data

    def handle_adapt(ctx, *, epoch, attempt):
        calls.append(f"e{epoch}_a{attempt}")
        if not phase["adapt_ok"] and not (epoch == 0 and attempt == 3 and phase.get("allow_e0_a3")):
            raise RuntimeError("model 503")
        return {"epoch": epoch, "attempt": attempt}

    engine = WorkflowEngine(state_dir=tmp_path / "sdk", handlers={"adapt": handle_adapt}, enable_dbos=False)
    try:
        # Case A: Park after 3 inline faults, reopen(reset_stage=None), only e1_a1 runs
        engine.configure_run_budget("r-reopen", BudgetSpec(agent_calls=4))
        phase.update(adapt_ok=False, lock_fail=False, allow_e0_a3=False)
        r1 = engine.run(epoch_wf, run_id="r-reopen", raise_on_park=False)
        assert r1.status == "parked_action_required"
        assert calls == ["e0_a1", "e0_a2", "e0_a3"]
        calls.clear()
        engine.reopen_run("r-reopen", reason="fixed", reset_stage=None, release_waits=True)
        phase["adapt_ok"] = True
        r2 = engine.run(epoch_wf, run_id="r-reopen", raise_on_park=False)
        assert r2.status == "succeeded"
        assert calls == ["e1_a1", "lock"]
        assert engine.budget.snapshot(engine.run_budget_scope_id("r-reopen"))["used"]["agent_calls"] == 4

        # Case B: e0_a1, e0_a2 fault inline, e0_a3 succeeds, lock fails -> recover_failed_run only reruns lock
        calls.clear()
        phase.update(adapt_ok=False, lock_fail=True, allow_e0_a3=True)
        engine.configure_run_budget("r-recover", BudgetSpec(agent_calls=3))
        f1 = engine.run(epoch_wf, run_id="r-recover", raise_on_park=False)
        assert f1.status == "failed"
        assert calls == ["e0_a1", "e0_a2", "e0_a3", "lock"]
        calls.clear()
        cur = engine.store.get_run("r-recover")
        rec = engine.recover_failed_run(
            "r-recover", reason="watchdog", expected_epoch=engine.store.get_reopen_epoch("r-recover"), expected_revision=cur["revision"]
        )
        assert rec["status"] == "running"
        phase["lock_fail"] = False
        f2 = engine.run(epoch_wf, run_id="r-recover", raise_on_park=False)
        assert f2.status == "succeeded"
        assert calls == ["lock"]
        assert engine.budget.snapshot(engine.run_budget_scope_id("r-recover"))["used"]["agent_calls"] == 3
    finally:
        engine.close()


def test_supervisor_budget_error_via_agent_app_records_budget_failure_without_escaping(tmp_path):
    from dispatcher_sdk import AgentApp, ApplicationSpec, BudgetSpec
    from dispatcher_sdk.adapters.callable import CallableAgentAdapter
    from dispatcher_sdk.workflows import Role, SupervisionPolicy, WorkflowEngine, step, workflow
    from dispatcher_sdk.workflows._rework_targets import collect_reachable_rework_targets, resolve_rework_target
    from dispatcher_sdk.workflows.contracts import InvalidReworkTargetError

    @step(name="boom_step")
    def boom_step(ctx):
        raise RuntimeError("step exploded")

    sup_role = Role("supervisor", reworkable=False)

    @workflow(supervision=SupervisionPolicy(supervisor=sup_role, max_retries=1))
    async def sup_wf(ctx):
        return (await boom_step()).data

    spec = ApplicationSpec.from_mapping({
        "schema_version": 1,
        "agents": {"supervisor": {"runtime": {"name": "callable"}, "reworkable": False}},
    })

    def sup_adapter(req, hp):
        hp.charge_turn(tokens=1300, input_tokens=1300, output_tokens=0)
        return {"action": "abort", "reason": "unreachable"}

    with AgentApp(spec, state_dir=tmp_path / "app", adapters={"callable": CallableAgentAdapter(sup_adapter)}) as app:
        eng = WorkflowEngine(tmp_path / "app", agent_app=app, enable_dbos=False)
        try:
            eng.configure_run_budget("r-sup-budget", BudgetSpec(tokens=1000))
            res = eng.run(sup_wf, run_id="r-sup-budget", raise_on_park=False)
            assert res.status == "failed"
            assert res.error is not None
            assert res.error.get("error_type") == "BudgetError"
            assert "tokens budget exceeded" in str(res.error.get("message") or "")
            assert eng.budget.snapshot(eng.run_budget_scope_id("r-sup-budget"))["used"]["tokens"] == 1300

            # Also check invalidated rework target exclusion
            eng.store.create_or_get_run("r-inv", "demo", {})
            eng.store.register_or_invalidate_ticket(
                run_id="r-inv", ticket_id="root/coder[u1]", scope_path="root", role="coder",
                instance_key="u1", kind="role", reworkable=True, owner_loop_key=None,
                input_digest="d1", input_lineage=[], payload={},
            )
            eng.store.register_or_invalidate_ticket(
                run_id="r-inv", ticket_id="root/coder[u2]", scope_path="root", role="coder",
                instance_key="u2", kind="role", reworkable=True, owner_loop_key=None,
                input_digest="d2", input_lineage=[], payload={},
            )
            eng.store.set_ticket_state("r-inv", "root/coder[u2]", "invalidated")
            by_id = {t["ticket_id"]: t for t in eng.store.list_tickets("r-inv")}
            reachable = collect_reachable_rework_targets(by_id, by_id.keys())
            assert set(reachable) == {"root/coder[u1]"}
            with pytest.raises(InvalidReworkTargetError):
                resolve_rework_target("root/coder[u2]", tickets_by_id=by_id, allowed_target_ids=by_id.keys())
        finally:
            eng.close()


def test_reopen_upstream_stage_invalidates_downstream_subworkflow_children_and_loops(tmp_path):
    plan_role = Role("plan", reworkable=True)
    child_role = Role("child", reworkable=True)
    rev_role = Role("rev")
    verify_role = Role("verify", reworkable=True)

    counts = {"plan": 0, "child": 0, "rev": 0, "verify": 0}
    state = {"fail_rev": True, "fail_verify": True, "plan_same": False}

    @subworkflow
    async def dev_sub(ctx, plan_snap: Snapshot):
        seed = plan_snap.data["plan_ver"]
        c = None
        for turn in ctx.converge("unit_loop", max_rounds=3):
            c = await child_role(seed)
            await turn.decide(rev_role, c)
        return {"code": c.data["code"]}

    @workflow
    async def top_wf(ctx):
        p = await plan_role("start")
        d = await dev_sub(p)
        v = await verify_role(d)
        return v.data

    def _plan(ctx: StepContext, _x: str):
        counts["plan"] += 1
        return {"plan_ver": "v1" if state["plan_same"] else f"v{counts['plan']}"}

    def _child(ctx: StepContext, seed: str):
        counts["child"] += 1
        return {"code": f"code-{seed}-c{counts['child']}"}

    def _rev(ctx: StepContext, _c: Snapshot):
        counts["rev"] += 1
        if state["fail_rev"]:
            raise RuntimeError("reviewer crashed inside subworkflow")
        return Decision.ok("looks good")

    def _verify(ctx: StepContext, d: Snapshot):
        counts["verify"] += 1
        if state["fail_verify"]:
            raise RuntimeError(f"verify failed on {d.data}")
        return {"verified": d.data}

    eng = WorkflowEngine(
        tmp_path / "st_upstream_subwf",
        handlers={"plan": _plan, "child": _child, "rev": _rev, "verify": _verify},
        enable_dbos=False,
    )
    try:
        # 1) Child inside dev_sub fails -> reopen(reset_stage='plan') must clear failed child without deadlock.
        r1 = eng.run(top_wf, run_id="r-up-sub", raise_on_park=False)
        assert r1.status == "failed"
        eng.reopen_run("r-up-sub", reset_stage="plan", reason="replan after inner failure")
        state["fail_rev"] = False
        r2 = eng.run(top_wf, run_id="r-up-sub", raise_on_park=False)
        assert r2.status == "failed"  # now fails at downstream verify after dev_sub converges
        assert counts == {"plan": 2, "child": 2, "rev": 2, "verify": 1}

        # 2) After dev_sub converged, reopen(reset_stage='plan') must also invalidate dev_sub children & loop.
        state["plan_same"] = True
        state["fail_verify"] = False
        eng.reopen_run("r-up-sub", reset_stage="plan", reason="replan after converged subworkflow")
        r3 = eng.run(top_wf, run_id="r-up-sub", raise_on_park=True)
        assert r3.status == "succeeded"
        assert counts == {"plan": 3, "child": 3, "rev": 3, "verify": 2}
    finally:
        eng.close()
