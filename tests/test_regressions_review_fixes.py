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
