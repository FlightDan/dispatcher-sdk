from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from typing import Any

import pytest

from _platform_support import assert_process_exited

from dispatcher_sdk import (
    AgentApp,
    ArtifactDecl,
    BuildCacheMount,
    CircuitBreakerTrippedError,
    ContractError,
    Decision,
    DirtyWorkspaceError,
    HeadlessCLIAdapter,
    ModelTurnResponse,
    Role,
    Snapshot,
    StepContext,
    StepTimeoutError,
    SupervisionPolicy,
    ToolCallRequest,
    TriadBoundaryError,
    UndeclaredArtifactError,
    WorkflowEngine,
    WorkflowExecutionError,
    step,
    subworkflow,
    testrun_workflow as dryrun_workflow,
    workflow,
)
from dispatcher_sdk.adapters import CallableAgentAdapter as CallableAdapter


@step(
    isolate_process=True,
    timeout_seconds=5.0,
    declared_artifacts={"iso_report": ArtifactDecl(name="iso_report", path="out/iso.json", kind="json")},
)
def isolated_build_step(ctx: StepContext, label: str) -> dict[str, Any]:
    out_file = ctx.workspace / "out" / "iso.json"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(json.dumps({"pid": os.getpid(), "label": label}), encoding="utf-8")
    ctx.publish_artifact("iso_report", {"label": label, "pid": os.getpid()})
    return {"child_pid": os.getpid(), "label": label}


@step(isolate_process=True, timeout_seconds=1.8)
def isolated_hanging_step(ctx: StepContext, pid_file: str) -> dict[str, Any]:
    # Spawn detached grandchild process that ignores default cwd, then spin forever
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
    )
    Path(pid_file).write_text(str(proc.pid), encoding="ascii")
    while True:
        time.sleep(0.05)


@step(isolate_process=True, timeout_seconds=5.0)
async def isolated_async_step(ctx: StepContext, val: int) -> dict[str, Any]:
    return {"pid": os.getpid(), "val": val}


@step(isolate_process=True, timeout_seconds=5.0)
def isolated_typed_error_step(ctx: StepContext) -> dict[str, Any]:
    raise DirtyWorkspaceError("bad file", dirty_paths=["x.txt"])


def test_hyperbox_9shard_selective_rework_cache_hits_and_single_db(tmp_path: Path) -> None:
    shards = [f"s{i}" for i in range(9)]
    architect = Role("architect", produces_git_commit=True, reworkable=True)
    coder = Role(
        "coder",
        produces_git_commit=True,
        requires_git_commit=True,
        writable_paths=["src/**", "meta/*"],
        reworkable=True,
        session_mode="keyed",
        declared_artifacts={"patch_note": ArtifactDecl(name="patch_note", path="meta/note.txt", kind="text")},
    )
    reviewer = Role("reviewer", reworkable=False)

    @step(declared_artifacts={"build_log": ArtifactDecl(name="build_log", path="out/build.log", kind="text")}, requires_git_commit=True)
    def build_all(ctx: StepContext, shard_snaps: list[Snapshot[Any]]) -> dict[str, Any]:
        # Verify upstream merged tree contains files from all 9 shards
        present = sorted(p for p in (ctx.workspace / "src").glob("*.py")) if (ctx.workspace / "src").exists() else []
        ctx.publish_artifact("build_log", f"compiled {len(present)} shards")
        return {"files": [p.name for p in present], "count": len(shard_snaps)}

    @workflow
    async def hyperbox_wf(ctx: Any, req: dict[str, Any]) -> dict[str, Any]:
        arch = await architect(req)
        shard_tickets = [coder[k](arch, shard=k) for k in shards]
        for turn in ctx.converge("integration", max_rounds=4):
            snaps = await ctx.all(shard_tickets)
            built = await build_all(snaps)
            if await turn.decide(reviewer, built, snaps=snaps):
                break
        final_snaps = await ctx.all(shard_tickets)
        return {
            "count": len(final_snaps),
            "sessions": {s.instance_key: s.session_id for s in final_snaps},
            "built": built.data,
        }

    call_counts: dict[str, int] = {k: 0 for k in shards}
    coder_sessions: dict[str, list[str | None]] = {k: [] for k in shards}
    rev_rounds = {"count": 0}

    def h_arch(ctx: StepContext, req: dict[str, Any]) -> dict[str, Any]:
        (ctx.workspace / "README.md").write_text("# base\n", encoding="utf-8")
        return {"spec": req.get("name", "box")}

    def h_coder(ctx: StepContext, arch: Snapshot[Any], *, shard: str) -> dict[str, Any]:
        call_counts[shard] += 1
        coder_sessions[shard].append(ctx.session_id)
        (ctx.workspace / "src").mkdir(parents=True, exist_ok=True)
        rev_tag = "fixed" if ctx.rework_feedback else "v1"
        (ctx.workspace / "src" / f"{shard}.py").write_text(f"VAL = '{rev_tag}'\n", encoding="utf-8")
        (ctx.workspace / "meta").mkdir(parents=True, exist_ok=True)
        (ctx.workspace / "meta" / "note.txt").write_text(f"{shard}:{rev_tag}\n", encoding="utf-8")
        return {"shard": shard, "rev_tag": rev_tag}

    def h_rev(ctx: StepContext, built: Snapshot[Any], *, snaps: list[Snapshot[Any]]) -> Decision:
        rev_rounds["count"] += 1
        if rev_rounds["count"] == 1:
            return Decision.rework(coder["s4"], instructions="fix bug in shard s4")
        return Decision.ok("all 9 shards clean")

    state_dir = tmp_path / "state"
    engine = WorkflowEngine(
        state_dir,
        handlers={"architect": h_arch, "coder": h_coder, "reviewer": h_rev},
        max_workers=6,
    )
    try:
        wf_run = engine.run(hyperbox_wf, {"name": "hyperbox"}, raise_on_park=True)
        assert wf_run.status == "succeeded"
        assert call_counts["s4"] == 2
        for k in shards:
            if k != "s4":
                assert call_counts[k] == 1, f"untouched shard {k} should use cached snapshot"
        assert coder_sessions["s4"][0] is not None
        assert coder_sessions["s4"][0] == coder_sessions["s4"][1]
        assert len(wf_run.value["built"]["files"]) == 9

        trace_types = [e["event_type"] for e in wf_run.trace_events()]
        assert "rework_triggered" in trace_types
        assert trace_types.count("ticket_cache_hit") >= 8

        sqlite_files = sorted(p.name for p in state_dir.rglob("*.sqlite3"))
        assert sqlite_files == ["state.sqlite3"]
    finally:
        engine.close()


def test_subworkflow_cross_loop_reopen_wait_and_circuit_breaker(tmp_path: Path) -> None:
    maker = Role("maker", reworkable=True, session_mode="keyed")
    inner_rev = Role("inner_rev", reworkable=False)
    outer_rev = Role("outer_rev", reworkable=False)

    @subworkflow
    async def inner_flow(ctx: Any, seed: str) -> Snapshot[Any]:
        t = maker["m1"](seed)
        for turn in ctx.converge("inner", max_rounds=4):
            s = await t
            if await turn.decide(inner_rev, s):
                break
        return await t

    @workflow
    async def outer_flow(ctx: Any, seed: str) -> dict[str, Any]:
        sub_t = inner_flow(seed)
        for turn in ctx.converge("outer", max_rounds=4):
            sub_s = await sub_t
            if await turn.decide(outer_rev, sub_s):
                break
        return {"final": (await sub_t).data}

    outer_calls = {"n": 0}
    wait_calls = {"n": 0}

    def h_maker(ctx: StepContext, seed: str) -> dict[str, Any]:
        return {"seed": seed, "rev": ctx.rev, "fb": (ctx.rework_feedback or {}).get("instructions")}

    def h_inner(ctx: StepContext, s: Snapshot[Any]) -> Decision:
        return Decision.ok("inner ok")

    def h_outer(ctx: StepContext, sub_s: Snapshot[Any]) -> Decision:
        outer_calls["n"] += 1
        if outer_calls["n"] == 1:
            return Decision.rework(maker["m1"], instructions="cross-boundary rework into subworkflow")
        wait_calls["n"] += 1
        if wait_calls["n"] == 1:
            return Decision.wait("human_signoff", reason="await external approval")
        return Decision.ok("approved")

    eng = WorkflowEngine(
        tmp_path / "wf_wait",
        handlers={"maker": h_maker, "inner_rev": h_inner, "outer_rev": h_outer},
    )
    try:
        r1 = eng.run(outer_flow, "alpha", run_id="run-cross")
        assert r1.status == "waiting"
        assert eng.release_wait("run-cross", "human_signoff", payload={"by": "qa"}) is True
        r2 = eng.run(outer_flow, "alpha", run_id="run-cross", raise_on_park=True)
        assert r2.status == "succeeded"
        assert r2.value["final"]["rev"] == 2
        assert "cross-boundary rework" in r2.value["final"]["fb"]
    finally:
        eng.close()

    # Circuit breaker bound test
    worker = Role("worker", reworkable=True)
    critic = Role("critic", reworkable=False)

    @workflow
    async def breaker_wf(ctx: Any) -> dict[str, Any]:
        t = worker("x")
        for turn in ctx.converge("loop", max_rounds=2):
            s = await t
            if await turn.decide(critic, s):
                break
        return (await t).data

    eng2 = WorkflowEngine(
        tmp_path / "wf_breaker",
        handlers={
            "worker": lambda ctx, x: {"x": x, "rev": ctx.rev},
            "critic": lambda ctx, s: Decision.rework(worker, instructions="never good enough"),
        },
    )
    try:
        parked = eng2.run(breaker_wf, run_id="run-trip")
        assert parked.status == "parked_action_required"
        with pytest.raises(CircuitBreakerTrippedError):
            parked.unwrap()
    finally:
        eng2.close()


def test_triad_boundaries_build_cache_supervision_and_agent_app_integration(tmp_path: Path) -> None:
    cache_src = tmp_path / "gradle_cache"
    cache_src.mkdir()
    (cache_src / "cached.bin").write_text("cached-deps", encoding="utf-8")

    builder = Role(
        "builder",
        produces_git_commit=False,
        writable_paths=["dist/*"],
        declared_artifacts={"bundle": ArtifactDecl(name="bundle", path="dist/app.txt", kind="text")},
        cache_mounts=[BuildCacheMount(source_dir=cache_src, target_rel=".cache", read_only=True)],
    )

    @workflow
    async def dirty_wf(ctx: Any) -> Any:
        return await builder()

    def bad_handler(ctx: StepContext) -> dict[str, Any]:
        assert (ctx.workspace / ".cache" / "cached.bin").read_text(encoding="utf-8") == "cached-deps"
        (ctx.workspace / "forbidden.txt").write_text("escape", encoding="utf-8")
        (ctx.workspace / "dist").mkdir(exist_ok=True)
        (ctx.workspace / "dist" / "app.txt").write_text("ok", encoding="utf-8")
        return {"done": True}

    eng = WorkflowEngine(tmp_path / "dirty_ws", handlers={"builder": bad_handler})
    try:
        res = eng.run(dirty_wf)
        assert res.status == "failed"
        assert res.error and "DirtyWorkspaceError" in res.error["type"]
    finally:
        eng.close()

    # Triad boundary errors on Snapshot / Ticket
    snap = Snapshot(ticket_id="t1", rev=1, role="r", data={"ok": 1}, declared_artifact_names=["a"])
    with pytest.raises(TriadBoundaryError):
        _ = snap.workspace
    with pytest.raises(UndeclaredArtifactError):
        _ = snap.artifacts["nope"]

    # SupervisionPolicy branch fault recovery & max_retries escalation
    flaky = Role("flaky", reworkable=True)
    steady = Role("steady", reworkable=False)

    def sup_fn(incident: dict[str, Any]) -> Decision:
        return Decision.retry(instructions="recovered")

    @workflow(supervision=SupervisionPolicy(supervisor=sup_fn, max_retries=1))
    async def sup_wf(ctx: Any) -> dict[str, Any]:
        t1 = flaky()
        t2 = steady()
        s1, s2 = await ctx.all([t1, t2])
        return {"flaky": s1.data, "steady": s2.data}

    flaky_calls = {"n": 0}

    def h_flaky(ctx: StepContext) -> dict[str, Any]:
        flaky_calls["n"] += 1
        if flaky_calls["n"] == 1:
            raise RuntimeError("transient glitch")
        return {"attempt_ok": True, "fb": (ctx.rework_feedback or {}).get("instructions")}

    eng_sup = WorkflowEngine(
        tmp_path / "sup_ws",
        handlers={"flaky": h_flaky, "steady": lambda ctx: {"ok": 1}},
    )
    try:
        ok_run = eng_sup.run(sup_wf, raise_on_park=True)
        assert ok_run.value["flaky"]["attempt_ok"] is True
        assert ok_run.value["steady"]["ok"] == 1
    finally:
        eng_sup.close()

    # Integration with AgentApp preserving session resume_from across rework
    seen_sessions: list[str | None] = []

    def agent_callable(req: Any, port: Any) -> dict[str, Any]:
        seen_sessions.append(req.session_id)
        out = req.workspace / "dist" / "out.txt"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text("built", encoding="utf-8")
        return {"seen": req.input.get("_sdk_rework_feedback", {}).get("instructions", "init")}

    app = AgentApp(
        {
            "schema_version": 1,
            "agents": {
                "dev": {"runtime": {"name": "callable"}},
                "qa": {"runtime": {"name": "callable"}},
            },
        },
        state_dir=tmp_path / "app_wf_state",
        adapters={"callable": CallableAdapter(agent_callable)},
    )
    try:
        dev = Role("dev", declared_artifacts={"out": ArtifactDecl(name="out", path="dist/out.txt")}, reworkable=True, session_mode="keyed")
        qa = Role("qa", reworkable=False)
        qa_calls = {"n": 0}

        def qa_cb(req: Any, port: Any) -> dict[str, Any]:
            qa_calls["n"] += 1
            if qa_calls["n"] == 1:
                return Decision.rework(dev["d1"], instructions="polish dist/out.txt").to_dict()
            return Decision.ok().to_dict()

        app._adapters["callable"] = CallableAdapter(
            lambda req, port: qa_cb(req, port) if req.agent == "qa" else agent_callable(req, port)
        )

        @workflow
        async def app_backed_wf(ctx: Any) -> dict[str, Any]:
            t = dev["d1"](task="build")
            for turn in ctx.converge("rev", max_rounds=3):
                s = await t
                if await turn.decide(qa, s):
                    break
            return (await t).data

        wf_eng = WorkflowEngine(tmp_path / "app_wf_state", agent_app=app)
        try:
            wf_out = wf_eng.run(app_backed_wf, raise_on_park=True)
            assert wf_out.value["seen"] == "polish dist/out.txt"
            assert len(seen_sessions) == 2 and seen_sessions[0] == seen_sessions[1]
        finally:
            wf_eng.close()
    finally:
        app.close()


def test_ctx_exec_and_isolated_step_hard_timeout_reaping(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-secret-must-strip")

    @step(timeout_seconds=5.0)
    def safe_exec_step(ctx: StepContext) -> dict[str, Any]:
        # 1. Verify secret env var stripped
        r1 = ctx.exec(
            [sys.executable, "-c", "import os; print(os.environ.get('OPENAI_API_KEY', 'STRIPPED'))"],
            cwd=".",
        )
        # 2. Verify check=False preserves non-zero returncode
        r2 = ctx.exec([sys.executable, "-c", "import sys; sys.exit(7)"], check=False)
        # 3. Verify escaping cwd fails TriadBoundaryError
        escaped = False
        try:
            ctx.exec([sys.executable, "-c", "print(1)"], cwd="../outside")
        except TriadBoundaryError:
            escaped = True
        return {"env_seen": r1.stdout.strip(), "rc": r2.returncode, "escaped_blocked": escaped}

    @step
    def timeout_exec_step(ctx: StepContext, pid_file: str) -> None:
        cmd = [
            sys.executable,
            "-c",
            (
                "import pathlib, subprocess, sys, time; "
                "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True); "
                f"pathlib.Path({pid_file!r}).write_text(str(p.pid), encoding='ascii'); "
                "time.sleep(60)"
            ),
        ]
        ctx.exec(cmd, timeout=0.35)

    @workflow
    async def exec_ok_wf(ctx: Any) -> dict[str, Any]:
        s_ok = await safe_exec_step()
        s_iso = await isolated_build_step("hello-iso")
        return {
            "exec": s_ok.data,
            "iso": s_iso.data,
            "parent_pid": os.getpid(),
            "iso_art": s_iso.artifacts["iso_report"].read_json(),
        }

    eng = WorkflowEngine(tmp_path / "exec_ok")
    try:
        res = eng.run(exec_ok_wf, raise_on_park=True)
        assert res.value["exec"]["env_seen"] == "STRIPPED"
        assert res.value["exec"]["rc"] == 7
        assert res.value["exec"]["escaped_blocked"] is True
        assert res.value["iso"]["child_pid"] != os.getpid()
        assert res.value["iso_art"]["label"] == "hello-iso"
    finally:
        eng.close()

    # Test ctx.exec timeout kills & reaps detached grandchild
    pid_exec = tmp_path / "grandchild_exec.pid"

    @workflow
    async def exec_hang_wf(ctx: Any) -> Any:
        return await timeout_exec_step(str(pid_exec))

    eng_to = WorkflowEngine(tmp_path / "exec_to")
    try:
        res_to = eng_to.run(exec_hang_wf)
        assert res_to.status == "failed"
        assert res_to.error and "StepTimeoutError" in res_to.error["type"]
        if pid_exec.is_file():
            gpid = int(pid_exec.read_text(encoding="ascii").strip())
            time.sleep(0.05)
            assert_process_exited(gpid)
    finally:
        eng_to.close()

    # Test @step(isolate_process=True, timeout_seconds=1.8) kills & reaps busy-loop child + grandchild
    pid_iso = tmp_path / "grandchild_iso.pid"

    @workflow
    async def iso_hang_wf(ctx: Any) -> Any:
        return await isolated_hanging_step(str(pid_iso))

    eng_iso_to = WorkflowEngine(tmp_path / "iso_to")
    try:
        res_iso_to = eng_iso_to.run(iso_hang_wf)
        assert res_iso_to.status == "failed"
        assert res_iso_to.error and "StepTimeoutError" in res_iso_to.error["type"]
        gpid = int(pid_iso.read_text(encoding="ascii").strip())
        time.sleep(0.05)
        assert_process_exited(gpid)
    finally:
        eng_iso_to.close()


def test_testrun_defect_detection_rendering_and_cli(tmp_path: Path, capsys: Any) -> None:
    writer = Role("writer", declared_artifacts={"doc": ArtifactDecl(name="doc", path="doc.txt")}, reworkable=True, session_mode="keyed")
    ephemeral_coder = Role("ephemeral_coder", reworkable=True, session_mode="new")
    critic = Role("critic", reworkable=False)
    consumer = Role("consumer", consumed_artifacts={"missing_art": "in.txt"})
    unused = Role("unused")

    @workflow(roles=[writer, critic, unused])
    async def broken_wf(ctx: Any) -> dict[str, Any]:
        w = writer["w1"]()
        e = ephemeral_coder()
        for turn in ctx.converge("rev", max_rounds=3):
            ws = await w
            if await turn.decide(critic, ws):
                break
        # ephemeral_coder inside another loop tests lost_session_continuity
        for turn in ctx.converge("bad_sess", max_rounds=2):
            es = await e
            if await turn.decide(critic, es):
                break
        # Unreachable empty_rework_targets reviewer (takes literal string, no upstream reworkable ticket)
        for turn in ctx.converge("empty_tgt", max_rounds=2):
            if await turn.decide(critic, "static"):
                break
        await consumer()
        return {"ok": True}

    res_bad = dryrun_workflow(broken_wf)
    codes = {d.code for d in res_bad.diagnostics}
    assert "dead_agent" in codes
    assert "empty_rework_targets" in codes
    assert "lost_session_continuity" in codes
    assert "broken_handoff" in codes
    assert res_bad.ok is False

    # Clean workflow testrun + CLI execution
    wf_file = tmp_path / "sample_wf.py"
    wf_file.write_text(
        """
from dispatcher_sdk import Role, ArtifactDecl, workflow

planner = Role("planner", declared_artifacts={"plan": ArtifactDecl(name="plan", path="plan.md")}, reworkable=True, session_mode="keyed")
reviewer = Role("reviewer", reworkable=False)

@workflow
async def clean_pipeline(ctx, req):
    p = planner["main"](req)
    for turn in ctx.converge("check", max_rounds=3):
        snap = await p
        if await turn.decide(reviewer, snap):
            break
    return {"plan": (await p).data}
""",
        encoding="utf-8",
    )

    from dispatcher_sdk.agents.cli import main as cli_main

    mmd_out = tmp_path / "graph.mmd"
    html_out = tmp_path / "graph.html"
    rc = cli_main(
        [
            "testrun",
            f"{wf_file}:clean_pipeline",
            "--input",
            '{"task": "demo"}',
            "--mermaid",
            str(mmd_out),
            "--html",
            str(html_out),
            "--json",
        ]
    )
    assert rc == 0
    captured = json.loads(capsys.readouterr().out)
    assert captured["ok"] is True
    assert captured["rework_count"] == 1
    assert "flowchart LR" in mmd_out.read_text(encoding="utf-8")
    assert "svg" in html_out.read_text(encoding="utf-8").lower()


def test_workflow_engine_headless_cli_tool_endpoint_and_bash_artifact_publish(tmp_path: Path) -> None:
    # 1. DirectWorkflowHostPort exposes HTTP tool endpoint to HeadlessCLIAdapter
    cli = HeadlessCLIAdapter(
        executable=sys.executable,
        args_template=("-c", "import os; print(os.environ.get('DISPATCHER_TOOL_ENDPOINT', 'NONE'))"),
    )
    r_cli = Role("cli_role")

    @workflow
    async def cli_wf(_ctx: Any) -> Any:
        return (await r_cli("go")).data

    eng_cli = WorkflowEngine(tmp_path / "st_cli", adapter=cli)
    try:
        res_cli = eng_cli.run(cli_wf, raise_on_park=True)
        assert str(res_cli.value).startswith("http://127.0.0.1:")
    finally:
        eng_cli.close()

    # 2. AgentApp + BashHarnessAdapter artifact_publish + Role.session_mode="new" across rework
    class _ArtClient:
        def complete_turn(
            self,
            messages: list[dict[str, Any]],
            tools: list[dict[str, Any]],
            *,
            model: str,
            reasoning: Any = None,
            timeout_seconds: float | None = None,
        ) -> ModelTurnResponse:
            if any(m.get("role") == "tool" for m in messages):
                return ModelTurnResponse(text="published")
            return ModelTurnResponse(
                tool_calls=[
                    ToolCallRequest(
                        id="t1",
                        name="artifact_publish",
                        arguments={"name": "rep", "value": "hello-art"},
                    )
                ]
            )

    rev_calls = {"n": 0}
    w_role = Role(
        "w",
        declared_artifacts={"rep": ArtifactDecl("rep", "out/rep.txt", required=True)},
        reworkable=True,
        session_mode="new",
    )
    r_role = Role("r", reworkable=False)

    def rev_fn(_req: Any, _port: Any) -> dict[str, Any]:
        rev_calls["n"] += 1
        return Decision.rework(w_role, "again").to_dict() if rev_calls["n"] == 1 else Decision.ok().to_dict()

    seen_sess: list[str | None] = []
    app = AgentApp(
        {
            "schema_version": 1,
            "agents": {
                "w": {"runtime": {"name": "bash", "model": "openai/gpt-5"}},
                "r": {"runtime": {"name": "callable"}},
            },
        },
        state_dir=tmp_path / "st_art",
        model_client=_ArtClient(),
        adapters={"callable": CallableAdapter(rev_fn)},
    )

    @workflow
    async def art_wf(ctx: Any) -> dict[str, Any]:
        t = w_role()
        for turn in ctx.converge("c", max_rounds=3):
            s = await t
            seen_sess.append(s.session_id)
            if await turn.decide(r_role, s):
                break
        final = await t
        return {"art": final.artifacts["rep"].read_text()}

    eng_art = WorkflowEngine(tmp_path / "st_art", agent_app=app)
    try:
        res_art = eng_art.run(art_wf, raise_on_park=True)
        assert res_art.value["art"] == "hello-art"
        unique_sess = list(dict.fromkeys(seen_sess))
        assert len(unique_sess) == 2 and all(s and ":new:" in s for s in unique_sess)
    finally:
        eng_art.close()
        app.close()

    # 3. Adapter failure cleans up workspace without masking error via UnboundLocalError: cache_rels
    def boom_fn(_req: Any, _port: Any) -> str:
        raise RuntimeError("boom-in-adapter")

    boom_role = Role("boom_worker")

    @workflow
    async def boom_wf(_ctx: Any) -> Any:
        return (await boom_role("go")).data

    eng_boom = WorkflowEngine(tmp_path / "st_boom", adapter=CallableAdapter(boom_fn))
    try:
        res_boom = eng_boom.run(boom_wf)
        assert res_boom.status == "failed"
        assert res_boom.error is not None
        assert "boom-in-adapter" in res_boom.error["message"]
        assert "UnboundLocalError" not in res_boom.error["message"]
    finally:
        eng_boom.close()


def test_isolated_async_step_typed_error_and_deadline_preemption(tmp_path: Path) -> None:
    @workflow
    async def iso_async_wf(_ctx: Any) -> Any:
        return (await isolated_async_step(7)).data

    @workflow
    async def iso_err_wf(_ctx: Any) -> Any:
        return (await isolated_typed_error_step()).data

    eng = WorkflowEngine(tmp_path / "st_iso_extra")
    try:
        r_ok = eng.run(iso_async_wf, raise_on_park=True)
        assert r_ok.value["val"] == 7 and r_ok.value["pid"] != os.getpid()

        r_err = eng.run(iso_err_wf)
        assert r_err.status == "failed"
        assert r_err.error is not None and r_err.error["type"] == "DirtyWorkspaceError"
    finally:
        eng.close()

    @step
    def hang_exec_step(ctx: StepContext) -> dict[str, Any]:
        ctx.exec([sys.executable, "-c", "import time; time.sleep(6)"], timeout=20.0)
        return {"ok": True}

    @workflow(
        supervision=SupervisionPolicy(
            supervisor=lambda _inc: {"action": "abort", "reason": "deadline"},
            deadline=time.time() + 0.35,
        )
    )
    async def deadline_wf(_ctx: Any) -> Any:
        return (await hang_exec_step()).data

    eng_dl = WorkflowEngine(tmp_path / "st_dl")
    t0 = time.monotonic()
    try:
        r_dl = eng_dl.run(deadline_wf)
        dt = time.monotonic() - t0
        assert r_dl.status == "failed"
        assert r_dl.error is not None and r_dl.error["type"] == "DeadlineExceeded"
        assert dt < 2.5
    finally:
        eng_dl.close()


def test_workflow_deadline_preemption_agent_app_cache_mounts_and_standalone_acl(tmp_path: Path) -> None:
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.error import URLError
    from urllib.request import Request, urlopen

    # 1. Deadline preemption of an AgentApp-backed BashHarness workflow role
    pid_file = tmp_path / "wf_app_grandchild.pid"

    class _SleepToolClient:
        def complete_turn(self, messages: Any, tools: Any, *, model: str, reasoning: Any = None, timeout_seconds: Any = None) -> ModelTurnResponse:
            if any(m.get("role") == "tool" for m in messages):
                return ModelTurnResponse(text="done")
            cmd = (
                f"{sys.executable} -c \"import pathlib, subprocess, sys, time; "
                "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True); "
                f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid), encoding='ascii'); time.sleep(60)\""
            )
            return ModelTurnResponse(tool_calls=[ToolCallRequest(id="t1", name="bash", arguments={"command": cmd})])

    app = AgentApp(
        {
            "schema_version": 1,
            "agents": {
                "bash_worker": {"runtime": {"name": "bash", "model": "openai/gpt-5"}, "tools": {"shell": True}},
            },
        },
        state_dir=tmp_path / "st_app_dl",
        model_client=_SleepToolClient(),
    )
    try:
        worker_role = Role("bash_worker")
        eng_app_dl = WorkflowEngine(tmp_path / "st_app_dl", agent_app=app)
        t0 = time.monotonic()
        try:
            @workflow(supervision=SupervisionPolicy(supervisor=lambda _i: Decision.retry(), deadline=time.time() + 2.5))
            async def app_deadline_wf(_ctx: Any) -> Any:
                return (await worker_role("hang")).data

            r_app = eng_app_dl.run(app_deadline_wf)
            dt = time.monotonic() - t0
            assert r_app.status == "failed"
            assert r_app.error is not None and r_app.error["type"] == "DeadlineExceeded"
            assert dt < 8.0
            invs = app.list_invocations(agent="bash_worker")
            assert len(invs) == 1
            assert invs[0]["state"] in ("cancelled", "failed")
            assert pid_file.is_file(), "bash_worker should have spawned detached subprocess before deadline"
            gpid = int(pid_file.read_text(encoding="ascii").strip())
            time.sleep(0.05)
            assert_process_exited(gpid)
        finally:
            eng_app_dl.close()
    finally:
        app.close()

    # 2. _ephemeral_adapter cache_mounts cleanup preserves shared cache on adapter failure
    # 3. DirectWorkflowHostPort fails closed on agent_call/agent_send/agent_wait and cleans up open_llm_proxy
    cache_src = tmp_path / "shared_cache_rw"
    cache_src.mkdir()
    (cache_src / "seed.bin").write_bytes(b"SEED")

    class _EchoUp(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            ln = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(ln)
            body = json.dumps({"auth": self.headers.get("Authorization")}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    up_srv = ThreadingHTTPServer(("127.0.0.1", 0), _EchoUp)
    t_up = threading.Thread(target=up_srv.serve_forever, daemon=True)
    t_up.start()
    opened_ep: list[str] = []

    try:
        def _standalone_fail_and_proxy(req: Any, port: Any) -> Any:
            if req.agent == "acl_check":
                r_call = port.call_tool("agent_call", {"agent": "other", "input": "x"})
                r_send = port.call_tool("agent_send", {"agent": "other", "input": "x"})
                r_wait = port.call_tool("agent_wait", {"invocation_id": "inv-1"})
                assert r_call["isError"] is True and "unavailable" in r_call["error"]
                assert r_send["isError"] is True and "unavailable" in r_send["error"]
                assert r_wait["isError"] is True and "unavailable" in r_wait["error"]
                ep = port.open_llm_proxy(f"http://127.0.0.1:{up_srv.server_port}", api_key="DIRECT_SECRET")
                opened_ep.append(ep)
                assert port.proxy_endpoint == ep
                assert port.proxy_token
                with urlopen(
                    Request(
                        f"{ep}/v1/chat/completions",
                        data=b"{}",
                        headers={"Content-Type": "application/json", "Authorization": f"Bearer {port.proxy_token}"},
                        method="POST",
                    ),
                    timeout=5.0,
                ) as resp:
                    doc = json.loads(resp.read().decode("utf-8"))
                assert doc["auth"] == "Bearer DIRECT_SECRET"
                assert port.turns_charged == 1
                return {"checked": True}

            assert (req.workspace / ".cache" / "seed.bin").read_bytes() == b"SEED"
            (req.workspace / ".cache" / "kept.bin").write_bytes(b"KEPT")
            raise RuntimeError("cached_adapter_failed")

        acl_role = Role("acl_check")
        cached_role = Role(
            "cached_role",
            cache_mounts=[BuildCacheMount(source_dir=cache_src, target_rel=".cache", read_only=False)],
        )

        @workflow
        async def acl_wf(_ctx: Any) -> Any:
            return (await acl_role()).data

        @workflow
        async def cached_fail_wf(_ctx: Any) -> Any:
            return (await cached_role()).data

        eng_sa = WorkflowEngine(tmp_path / "st_standalone", adapter=CallableAdapter(_standalone_fail_and_proxy))
        try:
            r_acl = eng_sa.run(acl_wf, raise_on_park=True)
            assert r_acl.value == {"checked": True}
            assert len(opened_ep) == 1
            with pytest.raises((URLError, OSError)):
                urlopen(Request(f"{opened_ep[0]}/v1/chat/completions", data=b"{}", method="POST"), timeout=1.0)

            r_cf = eng_sa.run(cached_fail_wf)
            assert r_cf.status == "failed"
            assert (cache_src / "seed.bin").read_bytes() == b"SEED"
            assert (cache_src / "kept.bin").read_bytes() == b"KEPT"
        finally:
            eng_sa.close()
    finally:
        up_srv.shutdown()
        up_srv.server_close()


def test_db_16kib_handle_limit_and_large_cas_artifact_offload(tmp_path: Path) -> None:
    import sqlite3

    @step
    def huge_db_payload_step(_ctx: StepContext) -> dict[str, Any]:
        return {"blob": "x" * 17_000}

    @step(declared_artifacts={"report": ArtifactDecl(name="report", path="out/report.bin", kind="bytes")})
    def offloaded_cas_step(ctx: StepContext) -> dict[str, Any]:
        handle = ctx.publish_artifact("report", b"y" * 65_536)
        assert handle.size_bytes == 65_536
        return {"summary": "offloaded", "size_bytes": handle.size_bytes}

    @workflow
    async def bad_huge_wf(_ctx: Any) -> Any:
        return (await huge_db_payload_step()).data

    @workflow
    async def cas_offload_wf(_ctx: Any) -> Snapshot[Any]:
        return await offloaded_cas_step()

    state_dir = tmp_path / "db_limit_state"
    eng = WorkflowEngine(state_dir)
    try:
        bad_run = eng.run(bad_huge_wf)
        assert bad_run.status == "failed"
        assert bad_run.error is not None
        assert bad_run.error["type"] == ContractError.__name__
        assert "16 KiB" in bad_run.error["message"]

        ok_run = eng.run(cas_offload_wf, raise_on_park=True)
        assert ok_run.status == "succeeded"
        snap = ok_run.value
        assert isinstance(snap, Snapshot)
        assert snap.data == {"summary": "offloaded", "size_bytes": 65_536}
        assert len(snap.artifacts["report"].read_bytes()) == 65_536

        sqlite_files = sorted(p.name for p in state_dir.glob("*.sqlite3"))
        assert sqlite_files == ["state.sqlite3"]
        con = sqlite3.connect(state_dir / "state.sqlite3")
        try:
            row = con.execute(
                "SELECT length(data_json), length(artifacts_json) FROM wf_snapshots WHERE run_id = ?",
                (ok_run.run_id,),
            ).fetchone()
            assert row is not None
            assert int(row[0]) < 16_384 and int(row[1]) < 16_384
        finally:
            con.close()
    finally:
        eng.close()
