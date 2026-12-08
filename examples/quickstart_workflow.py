"""Quickstart example demonstrating @workflow, Role[key], @step(timeout_seconds, isolate_process), ctx.exec, and testrun."""

from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile
from typing import Any

from dispatcher_sdk import (
    ArtifactDecl,
    Decision,
    Role,
    Snapshot,
    StepContext,
    WorkflowEngine,
    step,
    testrun_workflow,
    workflow,
)

coder = Role(
    "coder",
    produces_git_commit=True,
    declared_artifacts={"patch_note": ArtifactDecl(name="patch_note", path="note.txt", kind="text")},
    reworkable=True,
    session_mode="keyed",
)
reviewer = Role("reviewer", reworkable=False)


@step(timeout_seconds=10.0, isolate_process=True)
def verify_in_child(ctx: StepContext, snap: Snapshot[Any]) -> dict[str, Any]:
    res = ctx.exec([sys.executable, "-c", "print('verified-in-subprocess')"], timeout=5.0)
    return {"child_pid": os.getpid(), "stdout": res.stdout.strip(), "sha": snap.git_commit.head_sha if snap.git_commit else None}


@workflow
async def demo_pipeline(ctx: Any, task: str) -> dict[str, Any]:
    t = coder["main"](task)
    for turn in ctx.converge("qa", max_rounds=3):
        s = await t
        if await turn.decide(reviewer, s):
            break
    checked = await verify_in_child(await t)
    return {"code": (await t).data, "check": checked.data}


def main() -> None:
    dry = testrun_workflow(demo_pipeline, "add feature")
    print(f"testrun ok={dry.ok} nodes={len(dry.nodes)} reworks={dry.rework_count}")

    with tempfile.TemporaryDirectory() as tmp:
        calls = {"n": 0}

        def h_coder(ctx: StepContext, task: str) -> dict[str, Any]:
            (ctx.workspace / "app.py").write_text(f"TASK = {task!r}\nREV = {ctx.rev}\n", encoding="utf-8")
            (ctx.workspace / "note.txt").write_text(f"rev {ctx.rev}\n", encoding="utf-8")
            return {"rev": ctx.rev, "session": ctx.session_id}

        def h_reviewer(ctx: StepContext, snap: Snapshot[Any]) -> Decision:
            calls["n"] += 1
            return Decision.rework(coder["main"], instructions="add rev 2 polish") if calls["n"] == 1 else Decision.ok()

        eng = WorkflowEngine(Path(tmp) / "state", handlers={"coder": h_coder, "reviewer": h_reviewer})
        try:
            res = eng.run(demo_pipeline, "hello-world", raise_on_park=True)
            print("live run result:", res.value)
        finally:
            eng.close()


if __name__ == "__main__":
    main()
