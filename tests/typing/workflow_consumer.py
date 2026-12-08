from __future__ import annotations

from pathlib import Path
from typing import Any

from dispatcher_sdk import (
    ArtifactDecl,
    ArtifactHandle,
    BuildCacheMount,
    CircuitBreakerPolicy,
    ConvergeTurn,
    Decision,
    ExecResult,
    GitCommitRef,
    Role,
    Snapshot,
    StepContext,
    SupervisionPolicy,
    TestrunResult,
    Ticket,
    WorkflowContext,
    WorkflowEngine,
    WorkflowRun,
    roles_from_spec,
    step,
    subworkflow,
    testrun_workflow,
    workflow,
)

architect = Role("architect", produces_git_commit=True, reworkable=True)
coder = Role("coder", produces_git_commit=True, requires_git_commit=True, reworkable=True, session_mode="keyed")
reviewer = Role("reviewer", reworkable=False)


@step(
    declared_artifacts={"log": ArtifactDecl(name="log", path="build.log", kind="text")},
    timeout_seconds=30.0,
    isolate_process=True,
    cache_mounts=[BuildCacheMount(source_dir=Path("/tmp/cache"), target_rel=".cache", read_only=True)],
)
def run_build(ctx: StepContext, snap: Snapshot[dict[str, Any]]) -> dict[str, Any]:
    res: ExecResult = ctx.exec(["echo", "ok"], timeout=5.0)
    handle: ArtifactHandle = ctx.publish_artifact("log", res.stdout)
    return {"sha": snap.git_commit.head_sha if snap.git_commit else None, "digest": handle.sha256}


@subworkflow
async def inner_sub(ctx: WorkflowContext, seed: Snapshot[dict[str, Any]]) -> Snapshot[dict[str, Any]]:
    t: Ticket[dict[str, Any]] = coder["unit"](seed)
    return await t


def decide_fn(turn: ConvergeTurn, built: Ticket[Any]) -> Decision:
    _ = (turn, built)
    return Decision.ok("clean")


@workflow(supervision=SupervisionPolicy(supervisor=reviewer, max_retries=1))
async def main_workflow(ctx: WorkflowContext, req: dict[str, Any]) -> dict[str, Any]:
    arch_t: Ticket[dict[str, Any]] = architect(req)
    arch_s: Snapshot[dict[str, Any]] = await arch_t
    sub_t: Ticket[dict[str, Any]] = inner_sub(arch_s)
    for turn in ctx.converge("main", max_rounds=3):
        sub_s: Snapshot[dict[str, Any]] = await sub_t
        built_t: Ticket[dict[str, Any]] = run_build(sub_s)
        built_s: Snapshot[dict[str, Any]] = await built_t
        if await turn.decide(reviewer, built_s):
            break
    gc: GitCommitRef | None = arch_s.git_commit
    return {"sha": gc.head_sha if gc else None}


def check_runtime_surface(state_dir: Path) -> None:
    _breaker = CircuitBreakerPolicy(max_rounds=3, max_stagnant_rounds=2)
    roles = roles_from_spec({"schema_version": 1, "agents": {"coder": {}}})
    assert "coder" in roles
    tr: TestrunResult = testrun_workflow(main_workflow, {"task": "check"})
    _mmd: str = tr.to_mermaid()
    _html: str = tr.to_html()
    eng = WorkflowEngine(state_dir)
    run_res: WorkflowRun = eng.run(main_workflow, {"task": "run"})
    _val: Any = run_res.unwrap()
    eng.close()
