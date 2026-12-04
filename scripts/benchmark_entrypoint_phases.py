#!/usr/bin/env python3
"""Measure segmented execution latencies across Orchestrator and AgentApp workflows.

Reports per-phase timings (submit/invoke, first step, handoff + second step,
caller result readback, total) and SQLite WAL/file stats for local non-LLM
two-step workflows so startup, handoff, and durability costs can be isolated.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import platform
import statistics
import sys
import tempfile
import threading
import time
from typing import Any

import dispatcher_sdk
from dispatcher_sdk.agents import AgentApp, ApplicationSpec, RuntimeResult
from dispatcher_sdk.durability import Durability, validate_durability
from dispatcher_sdk.execution_kernel import ExecutionCommandV2, Kernel, RetryPolicy
from dispatcher_sdk.orchestrator import Orchestrator


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * pct))))
    return ordered[idx]


def _summarize(samples: list[dict[str, Any]]) -> dict[str, Any]:
    phase_keys = (
        "submit_or_invoke_ms",
        "first_step_ms",
        "handoff_and_second_step_ms",
        "caller_result_read_ms",
        "total_ms",
    )
    summary: dict[str, Any] = {}
    for key in phase_keys:
        vals = [float(s[key]) for s in samples]
        summary[key] = {
            "p50": round(_percentile(vals, 0.50), 3),
            "p95": round(_percentile(vals, 0.95), 3),
            "mean": round(statistics.fmean(vals), 3),
            "min": round(min(vals), 3),
            "max": round(max(vals), 3),
        }
    return summary


def _storage_sizes(directory: Path) -> dict[str, int]:
    db_bytes = 0
    wal_bytes = 0
    for path in directory.glob("*.sqlite3*"):
        if not path.is_file():
            continue
        size = path.stat().st_size
        if path.name.endswith("-wal"):
            wal_bytes += size
        elif path.name.endswith(".sqlite3"):
            db_bytes += size
    return {"db_bytes": db_bytes, "wal_bytes": wal_bytes}


def _total_connection_changes(*connections: Any) -> int:
    total = 0
    for conn in connections:
        if conn is not None:
            total += int(getattr(conn, "total_changes", 0))
    return total


def _benchmark_orchestrator_two_task(
    iterations: int, warmup: int, durability: Durability
) -> dict[str, Any]:
    def step_a(payload: dict[str, Any], _context: Any) -> dict[str, Any]:
        entered = time.perf_counter()
        res = {"step": "a", "value": payload["n"] + 1}
        exited = time.perf_counter()
        return {**res, "entered_at": entered, "exited_at": exited}

    def step_b(payload: dict[str, Any], _context: Any) -> dict[str, Any]:
        entered = time.perf_counter()
        res = {"step": "b", "value": payload["prev"] * 2}
        exited = time.perf_counter()
        return {**res, "entered_at": entered, "exited_at": exited}

    step_a.__execution_kernel_revision__ = "bench-orch-step-a-v1"
    step_b.__execution_kernel_revision__ = "bench-orch-step-b-v1"

    def make_cmd(runtime: Any, execution_id: str, handler: str, payload: dict[str, Any], run_id: str) -> dict[str, Any]:
        return ExecutionCommandV2(
            execution_id=execution_id,
            idempotency_key=f"idem-{execution_id}",
            registry_revision=runtime.registry_revision,
            correlation_id=run_id,
            causation_id=None,
            handler_id=handler,
            handler_contract_version=1,
            retry_policy=RetryPolicy(max_attempts=1),
            timeout_seconds=15,
            payload=payload,
        ).to_dict()

    with tempfile.TemporaryDirectory(prefix="bench-orch-phases-") as tmpdir:
        db_dir = Path(tmpdir)
        db_path = db_dir / "orchestrator.sqlite3"
        init_t0 = time.perf_counter()
        with Kernel.open_sqlite(
            db_path,
            {"step_a": step_a, "step_b": step_b},
            isolation_mode="thread",
            durability=durability,
        ) as runtime:
            sdk = Orchestrator(db_path, runtime.kernel, runtime=runtime, durability=durability)
            init_ms = (time.perf_counter() - init_t0) * 1000.0
            try:
                samples: list[dict[str, Any]] = []
                total_runs = warmup + iterations
                for idx in range(total_runs):
                    run_id = f"bench-run-{idx}"
                    before_changes = _total_connection_changes(
                        runtime.kernel._connection,
                        getattr(sdk._pool, "_writer_conn", None),
                    )
                    t_start = time.perf_counter()
                    sdk.create_run(run_id, command_id=f"create-{idx}")
                    sdk.apply_operations(
                        run_id,
                        command_id=f"add-a-{idx}",
                        expected_revision=0,
                        operations=[
                            {
                                "kind": "add_task",
                                "task_id": "step_a",
                                "command": make_cmd(runtime, f"exec-a-{idx}", "step_a", {"run_id": run_id, "n": idx}, run_id),
                            },
                            {"kind": "dispatch", "task_id": "step_a"},
                        ],
                    )
                    sdk.flush()
                    t_submit_done = time.perf_counter()

                    snap_a = runtime.run_once(execution_id=f"exec-a-{idx}")
                    sdk.sync()
                    t_step1_synced = time.perf_counter()
                    if snap_a is None or snap_a.state != "succeeded" or snap_a.result is None:
                        raise RuntimeError(f"step_a failed: {snap_a!r}")

                    state_mid = sdk.get_run(run_id)
                    sdk.apply_operations(
                        run_id,
                        command_id=f"add-b-{idx}",
                        expected_revision=state_mid["revision"],
                        operations=[
                            {
                                "kind": "add_task",
                                "task_id": "step_b",
                                "dependencies": ["step_a"],
                                "command": make_cmd(
                                    runtime,
                                    f"exec-b-{idx}",
                                    "step_b",
                                    {"run_id": run_id, "prev": snap_a.result.value["value"]},
                                    run_id,
                                ),
                            },
                            {"kind": "dispatch", "task_id": "step_b"},
                        ],
                    )
                    sdk.flush()
                    snap_b = runtime.run_once(execution_id=f"exec-b-{idx}")
                    sdk.sync()
                    t_step2_synced = time.perf_counter()
                    if snap_b is None or snap_b.state != "succeeded" or snap_b.result is None:
                        raise RuntimeError(f"step_b failed: {snap_b!r}")

                    state_pre_finish = sdk.get_run(run_id)
                    sdk.apply_operations(
                        run_id,
                        command_id=f"finish-{idx}",
                        expected_revision=state_pre_finish["revision"],
                        operations=[{"kind": "finish", "state": "succeeded"}],
                    )
                    final_state = sdk.get_run(run_id)
                    t_end = time.perf_counter()
                    if final_state["state"] != "succeeded":
                        raise RuntimeError(f"run did not finish cleanly: {final_state!r}")

                    after_changes = _total_connection_changes(
                        runtime.kernel._connection,
                        getattr(sdk._pool, "_writer_conn", None),
                    )
                    step_a_exit = float(snap_a.result.value["exited_at"])
                    step_b_exit = float(snap_b.result.value["exited_at"])
                    if idx >= warmup:
                        samples.append(
                            {
                                "iteration": idx - warmup,
                                "submit_or_invoke_ms": round((t_submit_done - t_start) * 1000.0, 3),
                                "first_step_ms": round((step_a_exit - t_submit_done) * 1000.0, 3),
                                "handoff_and_second_step_ms": round((step_b_exit - step_a_exit) * 1000.0, 3),
                                "caller_result_read_ms": round((t_end - step_b_exit) * 1000.0, 3),
                                "total_ms": round((t_end - t_start) * 1000.0, 3),
                                "sync_step1_overhead_ms": round((t_step1_synced - step_a_exit) * 1000.0, 3),
                                "sync_step2_overhead_ms": round((t_step2_synced - step_b_exit) * 1000.0, 3),
                                "sqlite_total_changes_delta": after_changes - before_changes,
                            }
                        )
                sizes = _storage_sizes(db_dir)
                return {
                    "workload": "orchestrator_two_task",
                    "durability": durability,
                    "startup_ms": round(init_ms, 3),
                    "warmup": warmup,
                    "iterations": iterations,
                    "storage_bytes": sizes,
                    "summary_ms": _summarize(samples),
                    "samples": samples,
                }
            finally:
                sdk.close()


def _benchmark_agent_two_role(iterations: int, warmup: int) -> dict[str, Any]:
    timings: dict[str, dict[str, float]] = {}
    lock = threading.Lock()

    class SyntheticTwoRoleAdapter:
        def capabilities(self) -> dict[str, Any]:
            return {"synthetic": True}

        def execute(self, request: Any, context: Any) -> RuntimeResult:
            entered = time.perf_counter()
            context.charge_turn()
            session = f"bench-session:{request.invocation_id}"
            context.bind_session(session)
            if isinstance(request.input, dict):
                raw_tag = request.input.get("tag")
                if raw_tag is None and isinstance(request.input.get("plan"), dict):
                    raw_tag = request.input["plan"].get("tag")
                key = str(raw_tag or "")
            else:
                key = str(request.input)
            with lock:
                bucket = timings.setdefault(key, {})
                bucket[f"{request.agent}_enter"] = entered
            exited = time.perf_counter()
            with lock:
                bucket[f"{request.agent}_exit"] = exited
            if request.agent == "planner":
                return RuntimeResult({"tag": key, "plan": "ready"}, session)
            return RuntimeResult(f"done:{key}", session)

    spec = ApplicationSpec(
        {
            "planner": {"trigger": {"mode": "call"}},
            "writer": {"inputs": {"plan": {"ref": "planner.output"}}},
        },
        defaults={
            "runtime": {"model": "synthetic/model"},
            "budget": {"seconds": 60, "agent_calls": 8, "model_turns": 8},
        },
    )

    with tempfile.TemporaryDirectory(prefix="bench-agent-phases-") as tmpdir:
        state_dir = Path(tmpdir) / "state"
        init_t0 = time.perf_counter()
        with AgentApp(spec, state_dir=state_dir, adapter=SyntheticTwoRoleAdapter()) as app:
            app.start()
            init_ms = (time.perf_counter() - init_t0) * 1000.0
            samples: list[dict[str, Any]] = []
            total_runs = warmup + iterations
            for idx in range(total_runs):
                tag = f"iter-{idx}"
                with lock:
                    timings[tag] = {}
                before_changes = _total_connection_changes(
                    app.runtime.kernel._connection,
                    getattr(app.orchestrator._pool, "_writer_conn", None),
                    getattr(app.store._pool, "_writer_conn", None),
                )
                t_start = time.perf_counter()
                root = app.planner(tag, request_id=f"bench-agent-{idx}")
                t_submitted = time.perf_counter()
                root.run.wait(timeout=30)
                t_end = time.perf_counter()
                run_snap = root.run.snapshot
                if run_snap.get("state") != "succeeded":
                    raise RuntimeError(f"agent run failed: {run_snap!r}")
                invs = {inv.snapshot["agent"]: inv.snapshot["state"] for inv in root.run.invocations}
                if invs != {"planner": "succeeded", "writer": "succeeded"}:
                    raise RuntimeError(f"unexpected invocation states: {invs!r}")

                after_changes = _total_connection_changes(
                    app.runtime.kernel._connection,
                    getattr(app.orchestrator._pool, "_writer_conn", None),
                    getattr(app.store._pool, "_writer_conn", None),
                )
                with lock:
                    marks = dict(timings[tag])
                if idx >= warmup:
                    samples.append(
                        {
                            "iteration": idx - warmup,
                            "submit_or_invoke_ms": round((t_submitted - t_start) * 1000.0, 3),
                            "first_step_ms": round((marks["planner_exit"] - t_submitted) * 1000.0, 3),
                            "handoff_and_second_step_ms": round((marks["writer_exit"] - marks["planner_exit"]) * 1000.0, 3),
                            "caller_result_read_ms": round((t_end - marks["writer_exit"]) * 1000.0, 3),
                            "total_ms": round((t_end - t_start) * 1000.0, 3),
                            "planner_dispatch_wait_ms": round((marks["planner_enter"] - t_submitted) * 1000.0, 3),
                            "writer_dispatch_wait_ms": round((marks["writer_enter"] - marks["planner_exit"]) * 1000.0, 3),
                            "sqlite_total_changes_delta": after_changes - before_changes,
                        }
                    )
            sizes = _storage_sizes(state_dir)
            return {
                "workload": "agent_two_role",
                "durability": "default(full)",
                "startup_ms": round(init_ms, 3),
                "warmup": warmup,
                "iterations": iterations,
                "storage_bytes": sizes,
                "summary_ms": _summarize(samples),
                "samples": samples,
            }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Measure segmented Orchestrator and AgentApp workflow phase latencies."
    )
    parser.add_argument("--iterations", type=int, default=5, help="Timed warm iterations per workload.")
    parser.add_argument("--warmup", type=int, default=1, help="Warmup iterations before timing.")
    parser.add_argument(
        "--durability",
        choices=("full", "tiered", "normal"),
        default="tiered",
        help="Durability profile for the Orchestrator two-task workload.",
    )
    parser.add_argument("--json-out", default=None, help="Optional file path to write the JSON benchmark report.")
    args = parser.parse_args(argv)
    if args.iterations < 1:
        parser.error("--iterations must be >= 1")
    if args.warmup < 0:
        parser.error("--warmup must be >= 0")
    durability = validate_durability(args.durability)

    from dispatcher_sdk import _version

    report = {
        "sdk_version": _version.SOURCE_VERSION,
        "python_version": platform.python_version(),
        "platform": sys.platform,
        "workloads": {
            "orchestrator_two_task": _benchmark_orchestrator_two_task(
                args.iterations, args.warmup, durability
            ),
            "agent_two_role": _benchmark_agent_two_role(args.iterations, args.warmup),
        },
    }
    encoded = json.dumps(report, indent=2) + "\n"
    if args.json_out is not None:
        out_path = Path(args.json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(encoded, encoding="utf-8")
    sys.stdout.write(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
