from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

from dispatcher_sdk import Role, WorkflowContext, WorkflowEngine, subworkflow, workflow


def test_in_flight_wait_does_not_spin_replay_or_bloat_cache_hit_trace(tmp_path: Path) -> None:
    """Long-running in-flight tickets must not trigger repeated _drive_replay / ticket_cache_hit spam."""
    r1 = Role("r1")
    r2 = Role("r2")
    r3 = Role("r3")
    slow = Role("slow")

    replay_calls = 0

    @workflow
    async def wf(ctx: WorkflowContext, req: dict[str, Any]) -> dict[str, Any]:
        nonlocal replay_calls
        replay_calls += 1
        s1 = await r1(req)
        s2 = await r2(s1)
        s3 = await r3(s2)
        s4 = await slow(s3)
        return {"final": s4.data}

    def slow_handler(_up: Any) -> dict[str, Any]:
        time.sleep(0.85)
        return {"done": True}

    eng = WorkflowEngine(
        tmp_path / "state",
        handlers={
            "r1": lambda req: {"step": 1, "req": req},
            "r2": lambda _u: {"step": 2},
            "r3": lambda _u: {"step": 3},
            "slow": slow_handler,
        },
        enable_dbos=False,
    )
    try:
        run = eng.run(wf, {"v": 1}, run_id="r-no-spin")
        assert run.status == "succeeded"
        assert run.value == {"final": {"done": True}}
        cache_hits = [ev for ev in run.trace_events() if ev["event_type"] == "ticket_cache_hit"]
        # 4 sequential roles -> at most 5 replays (0+1+2+3+4 = 10 cache hits total).
        # Before the fix, 0.85s wait at 0.25s poll caused 3+ extra replays * 3 settled tickets = 9+ spurious cache hits.
        assert replay_calls <= 6, f"unexpected spin replays: {replay_calls}"
        assert len(cache_hits) <= 10, f"spurious ticket_cache_hit bloat: {len(cache_hits)}"
    finally:
        eng.close()


def test_in_flight_subworkflow_does_not_spin_replay_root(tmp_path: Path) -> None:
    """Long-running child inside @subworkflow must not spin-replay root settled tickets."""
    prep1 = Role("prep1")
    prep2 = Role("prep2")
    worker = Role("worker")

    @subworkflow
    async def child_wf(ctx: WorkflowContext, up: Any) -> dict[str, Any]:
        w = await worker["unit-a"](up)
        return {"worker": w.data}

    @workflow
    async def parent_wf(ctx: WorkflowContext, req: dict[str, Any]) -> dict[str, Any]:
        p1 = await prep1(req)
        p2 = await prep2(p1)
        sub = await child_wf(p2)
        return {"sub": sub.data}

    eng = WorkflowEngine(
        tmp_path / "state_sub",
        handlers={
            "prep1": lambda req: {"p": 1, "req": req},
            "prep2": lambda _u: {"p": 2},
            "worker": lambda _u: (time.sleep(0.85) or {"ok": True}),
        },
        enable_dbos=False,
    )
    try:
        run = eng.run(parent_wf, {"v": 1}, run_id="r-sub-no-spin")
        assert run.status == "succeeded"
        assert run.value == {"sub": {"worker": {"ok": True}}}
        root_hits = [
            ev
            for ev in run.trace_events()
            if ev["event_type"] == "ticket_cache_hit" and str(ev.get("ticket_id", "")).startswith("root/prep")
        ]
        assert len(root_hits) <= 10, f"root prep tickets spammed during subworkflow wait: {len(root_hits)}"
    finally:
        eng.close()


def test_release_wait_unblocks_waiting_ticket_while_sibling_in_flight(tmp_path: Path) -> None:
    """Releasing a wait while a sibling ticket is in flight must still wake and dispatch the waiting ticket."""
    from dispatcher_sdk import Decision, SupervisionPolicy

    slow = Role("slow")
    gated = Role("gated")
    sup = Role("sup")
    attempts = {"gated": 0}
    released = threading.Event()

    @workflow(supervision=SupervisionPolicy(supervisor=sup, max_retries=2))
    async def wf(ctx: WorkflowContext) -> dict[str, Any]:
        t1 = slow()
        t2 = gated()
        s1, s2 = await ctx.all([t1, t2])
        return {"slow": s1.data, "gated": s2.data}

    def run_gated() -> dict[str, Any]:
        attempts["gated"] += 1
        if attempts["gated"] == 1:
            raise RuntimeError("need_gate")
        return {"gated_ok": True}

    def run_slow() -> dict[str, Any]:
        released.wait(timeout=3.0)
        time.sleep(0.15)
        return {"slow_ok": True}

    eng = WorkflowEngine(
        tmp_path / "state_wait",
        handlers={
            "slow": run_slow,
            "gated": run_gated,
            "sup": lambda _inc: Decision.wait("ext-gate", reason="wait_external"),
        },
        enable_dbos=False,
    )
    try:
        def releaser() -> None:
            deadline = time.time() + 3.0
            while time.time() < deadline:
                if eng.store.list_open_waits("r-wait-sibling"):
                    eng.release_wait("r-wait-sibling", "ext-gate", payload={"go": True})
                    released.set()
                    return
                time.sleep(0.03)

        t = threading.Thread(target=releaser, daemon=True)
        t.start()
        run = eng.run(wf, run_id="r-wait-sibling")
        t.join(timeout=3.0)
        assert run.status == "succeeded"
        assert run.value == {"slow": {"slow_ok": True}, "gated": {"gated_ok": True}}
    finally:
        eng.close()
