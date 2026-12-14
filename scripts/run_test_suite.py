#!/usr/bin/env python3
"""Unified verification entry point for dispatcher-sdk.

Every pytest step writes JUnit XML and a full log under the artifacts directory. Skipped
cases are reported separately and make the run INCOMPLETE unless --allow-skips is given,
so a missing PostgreSQL never turns into a silent pass.

Exit codes: 0 all steps passed; 1 a step failed or timed out; 2 a required backend is
unavailable; 3 no failures but some cases were skipped or audit coverage is incomplete.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
import datetime as _dt
import json
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import threading
import time
from typing import Callable, Sequence
import xml.etree.ElementTree as ET

REPO_ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = REPO_ROOT / "tests"
TRACE_MAP = TESTS_DIR / "audit_trace_e50a856.json"

AUDIT_FILES = (
    "tests/test_control_recovery.py",
    "tests/test_concurrency_e50a856.py",
    "tests/test_regressions_concurrency_4511307.py",
)
PG_FILES = ("tests/test_pg_and_dual_backend_concurrency.py",)
FAULT_FILES = ("tests/test_fault_injection_matrix.py", "tests/test_fault_injection_and_backends.py")
STATEFUL_FILES = ("tests/test_stateful_invariants.py",)
QUICK_FILES = (
    "tests/test_control_recovery.py",
    "tests/test_concurrency_e50a856.py",
    "tests/test_pg_and_dual_backend_concurrency.py",
    "tests/test_fault_injection_matrix.py",
    "tests/test_stateful_invariants.py",
)
STRESS_FILES = (*QUICK_FILES, "tests/test_regressions_concurrency_4511307.py")

SUITE_DESCRIPTIONS: dict[str, str] = {
    "lint": "cleanroom invariants, mypy, compileall, git diff --check",
    "report": "exactly the 9 cases cited by CONCURRENCY_AUDIT_e50a856.md (reproduce the report)",
    "audit": "F01-F15 targeted regressions + control recovery + 4511307 regressions",
    "pg": "real PostgreSQL + dual-backend row-lock, mailbox and budget tests (PG required)",
    "fault": "subprocess crash points, loopback HTTP faults, process reaping, SQLITE_BUSY",
    "stateful": "seeded randomized stateful checking of invariants I1-I5 on both backends",
    "trace": "run every mapped case, then check F01-F15 / I1-I5 / report coverage matrix",
    "stress": "repeat concurrency suites with shuffled order and fresh stateful seeds (flake hunt)",
    "smoke": "quickstart examples, dispatcher-agents testrun CLI, wheel build",
    "quick": "lint + concurrency/PG/fault/stateful matrix + findings coverage check (default)",
    "full": "lint + entire pytest tree + smoke + full coverage check",
}


@dataclass
class Counts:
    passed: int = 0
    failed: int = 0
    errors: int = 0
    skipped: int = 0

    @property
    def total(self) -> int:
        return self.passed + self.failed + self.errors + self.skipped


@dataclass
class Step:
    name: str
    command: list[str] | None = None
    junit: Path | None = None
    check: Callable[[], tuple[str, str]] | None = None
    env: dict[str, str] = field(default_factory=dict)


@dataclass
class StepResult:
    name: str
    status: str
    command: list[str] | None
    returncode: int | None
    duration_seconds: float
    counts: Counts | None = None
    skipped_cases: list[str] = field(default_factory=list)
    failed_cases: list[str] = field(default_factory=list)
    log: str | None = None
    junit: str | None = None
    detail: str = ""
    env: dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------- JUnit parsing
_RANK = {"passed": 0, "skipped": 1, "failed": 2, "error": 3}


def _nodeid(classname: str, name: str) -> str:
    parts = classname.split(".")
    for cut in range(len(parts), 0, -1):
        if (REPO_ROOT / Path(*parts[:cut])).with_suffix(".py").is_file():
            return "::".join(["/".join(parts[:cut]) + ".py", *parts[cut:], name])
    return f"{classname}::{name}"


def parse_junit(path: Path) -> dict[str, str]:
    outcomes: dict[str, str] = {}
    if not path.is_file():
        return outcomes
    for case in ET.parse(path).getroot().iter("testcase"):
        tags = {child.tag for child in case}
        outcome = "error" if "error" in tags else "failed" if "failure" in tags else (
            "skipped" if "skipped" in tags else "passed")
        node = _nodeid(case.get("classname", ""), case.get("name", ""))
        if _RANK[outcome] >= _RANK.get(outcomes.get(node, "passed"), 0):
            outcomes[node] = outcome
    return outcomes


def merge_outcomes(paths: Sequence[Path]) -> dict[str, list[str]]:
    merged: dict[str, list[str]] = {}
    for path in paths:
        for node, outcome in parse_junit(path).items():
            merged.setdefault(node, []).append(outcome)
    return merged


def _count(outcomes: dict[str, str]) -> Counts:
    c = Counts()
    for o in outcomes.values():
        if o == "passed":
            c.passed += 1
        elif o == "skipped":
            c.skipped += 1
        elif o == "failed":
            c.failed += 1
        else:
            c.errors += 1
    return c


# ---------------------------------------------------------------- coverage matrix
def evaluate_trace(junits: Sequence[Path], out_dir: Path, *, require_report: bool) -> tuple[str, str]:
    spec = json.loads(TRACE_MAP.read_text(encoding="utf-8"))
    merged = merge_outcomes(junits)

    def verdict(node: str) -> str:
        seen = merged.get(node)
        if not seen:
            return "not_run"
        if any(o in ("failed", "error") for o in seen):
            return "failed"
        return "passed" if all(o == "passed" for o in seen) else "skipped"

    lines = [f"# Audit coverage matrix ({spec['baseline'][:7]})", "",
             "| Finding | Sev | Invariants | Status | Cases passed | Gaps |", "|---|---|---|---|---|---|"]
    findings: dict[str, dict[str, object]] = {}
    covered_by_inv: dict[str, list[str]] = {i: [] for i in spec["invariants"]["ids"]}
    problems: list[str] = []
    any_failed = False
    current_platform = "nt" if os.name == "nt" else "posix"
    for fid, f in spec["findings"].items():
        applicable = current_platform in f.get("platforms", ["posix", "nt"])
        states = {node: verdict(node) for node in f["tests"]}
        ok = sum(1 for s in states.values() if s == "passed")
        if not applicable:
            status = "n/a"
        elif ok == len(states):
            status = "covered"
            for inv in f["invariants"]:
                covered_by_inv[inv].append(fid)
        elif any(s == "failed" for s in states.values()):
            status = "FAILED"
            any_failed = True
        else:
            status = "partial" if ok else "uncovered"
        if status not in ("covered", "n/a"):
            problems.append(f"{fid}:{status}")
        gaps = ", ".join(f"`{n.split('::', 1)[1]}`={s}" for n, s in states.items() if s != "passed") or "-"
        findings[fid] = {"status": status, "cases": states}
        lines.append(f"| {fid} | {f['severity']} | {','.join(f['invariants'])} | {status} | {ok}/{len(states)} | {gaps} |")

    prefix = spec["invariants"]["stateful_prefix"]
    lines += ["", "| Invariant | Stateful model check | Findings fully covered |", "|---|---|---|"]
    inv_report: dict[str, dict[str, object]] = {}
    stateful_nodes = {n: v for n, v in merged.items() if n.startswith(prefix)}
    backend_state: dict[str, str] = {}
    for backend in spec["invariants"]["stateful_backends"]:
        runs = [o for n, v in stateful_nodes.items() if n[len(prefix):].startswith(backend + "-") for o in v]
        backend_state[backend] = ("failed" if any(o in ("failed", "error") for o in runs) else
                                  f"{runs.count('passed')} passed" if runs and "passed" in runs else
                                  "skipped" if runs else "not_run")
    stateful_ok = all(s.endswith("passed") for s in backend_state.values())
    any_failed = any_failed or "failed" in backend_state.values()
    if not stateful_ok:
        problems.append("stateful:" + ",".join(f"{b}={s}" for b, s in backend_state.items()))
    for inv, fids in covered_by_inv.items():
        inv_report[inv] = {"stateful": backend_state, "findings": fids}
        lines.append(f"| {inv} | {'; '.join(f'{b}: {s}' for b, s in backend_state.items())} | {', '.join(fids) or '-'} |")

    report_states = {node: verdict(node) for node in spec["report_cases"]}
    lines += ["", "| Case cited by the audit report | Status |", "|---|---|"]
    lines += [f"| `{n}` | {s} |" for n, s in report_states.items()]
    any_failed = any_failed or (require_report and "failed" in report_states.values())
    if require_report and any(s != "passed" for s in report_states.values()):
        problems.append("report_cases:" + ",".join(n.split("::", 1)[1] for n, s in report_states.items() if s != "passed"))

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "trace_matrix.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out_dir / "trace_matrix.json").write_text(json.dumps(
        {"findings": findings, "invariants": inv_report, "report_cases": report_states, "problems": problems},
        indent=2) + "\n", encoding="utf-8")
    print("\n".join(lines), flush=True)
    if any_failed:
        return "FAIL", "; ".join(problems)
    return ("INCOMPLETE", "; ".join(problems)) if problems else ("PASS", "all mapped cases passed")


def evaluate_stress(
    junits: Sequence[Path],
    iteration_envs: Sequence[dict[str, object]],
    out_dir: Path,
    *,
    allow_skips: bool = False,
) -> tuple[str, str]:
    merged = merge_outcomes(junits)
    n_iters = len(junits)
    min_repeat = min(2, max(1, n_iters))
    flaky = {n: v for n, v in merged.items() if "passed" in v and any(o in ("failed", "error") for o in v)}
    broken = {
        n: v
        for n, v in merged.items()
        if len(v) >= min_repeat and all(o in ("failed", "error") for o in v)
    }
    seed_failures = {
        n: v
        for n, v in merged.items()
        if 0 < len(v) < min_repeat and any(o in ("failed", "error") for o in v)
    }
    skipped = {n: v for n, v in merged.items() if "skipped" in v}
    report = {
        "iterations": n_iters,
        "iteration_envs": list(iteration_envs),
        "distinct_cases": len(merged),
        "flaky": flaky,
        "always_failing": broken,
        "seed_failures": seed_failures,
        "skipped": skipped,
    }
    (out_dir / "stress_summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for label, group in (("FLAKY", flaky), ("ALWAYS FAILING", broken), ("SEED FAILURE", seed_failures)):
        for node, seen in group.items():
            print(f"  {label}: {node} -> {seen}", flush=True)
    if flaky or broken or seed_failures:
        return (
            "FAIL",
            f"{len(flaky)} flaky, {len(broken)} always failing, {len(seed_failures)} seed failure(s) "
            f"across {n_iters} iterations",
        )
    if skipped and not allow_skips:
        return "INCOMPLETE", f"{len(skipped)} distinct case(s) skipped across {n_iters} iterations"
    return "PASS", f"{len(merged)} distinct cases stable across {n_iters} iterations"


# ---------------------------------------------------------------- step construction
def _probe_postgres() -> tuple[bool, str]:
    sys.path.insert(0, str(TESTS_DIR))
    sys.path.insert(0, str(REPO_ROOT / "src"))
    try:
        from _concurrency_harness import EphemeralPostgresCluster
    except Exception as exc:  # pragma: no cover - environment dependent
        return False, f"failed to import _concurrency_harness: {exc}"
    cluster = EphemeralPostgresCluster()
    try:
        url = cluster.ensure_started()
        return (True, "available") if url else (False, str(cluster.unavailable_reason))
    finally:
        cluster.stop()


def _parse_seeds(raw: str | None, rng: random.Random) -> str | None:
    if not raw:
        return None
    if raw.startswith("random:"):
        return ",".join(str(rng.randrange(1, 2**31)) for _ in range(int(raw.split(":", 1)[1])))
    return raw


def _merge_pytest_args(base_args: Sequence[str], extra_args: Sequence[str]) -> list[str]:
    """Combine duplicate `-k` / `-m` expressions with `and` instead of letting later flags overwrite earlier ones."""
    combined_exprs: dict[str, list[str]] = {"-k": [], "-m": []}
    kept: list[str] = []
    tokens = [*base_args, *extra_args]
    idx = 0
    while idx < len(tokens):
        tok = tokens[idx]
        if tok in combined_exprs and idx + 1 < len(tokens):
            combined_exprs[tok].append(tokens[idx + 1])
            idx += 2
            continue
        matched_prefix = False
        for flag in ("-k=", "-m="):
            if tok.startswith(flag):
                combined_exprs[flag[:2]].append(tok[len(flag) :])
                idx += 1
                matched_prefix = True
                break
        if matched_prefix:
            continue
        kept.append(tok)
        idx += 1

    for flag in ("-m", "-k"):
        exprs = [e.strip() for e in combined_exprs[flag] if e.strip()]
        if len(exprs) == 1:
            kept.extend([flag, exprs[0]])
        elif len(exprs) > 1:
            kept.extend([flag, " and ".join(f"({e})" for e in exprs)])
    return kept


class Planner:
    def __init__(self, args: argparse.Namespace, out_dir: Path, extra: list[str]) -> None:
        self.args = args
        self.out_dir = out_dir
        self.extra = extra
        self.py = sys.executable
        self.junits: list[Path] = []

    def pytest(self, name: str, targets: Sequence[str], env: dict[str, str] | None = None) -> Step:
        junit = self.out_dir / f"{name}.xml"
        self.junits.append(junit)
        cmd = [self.py, "-m", "pytest", "-rfEs", f"--junitxml={junit}"]
        if self.args.hang_dump > 0:
            cmd += ["-o", f"faulthandler_timeout={self.args.hang_dump}"]
        return Step(name, cmd + _merge_pytest_args(targets, self.extra), junit=junit, env=env or {})

    def lint(self) -> list[Step]:
        steps = [
            Step("cleanroom-lint", [self.py, "scripts/lint_cleanroom_invariants.py"]),
            Step("mypy", [self.py, "-m", "mypy", "--python-version", "3.10", "--ignore-missing-imports",
                          "src/dispatcher_sdk", "tests/typing"]),
            Step("compileall", [self.py, "-m", "compileall", "-q", "src", "tests", "scripts", "examples"]),
        ]
        if (REPO_ROOT / ".git").exists():
            steps.append(Step("git-diff-check", ["git", "diff", "--check"]))
        return steps

    def smoke(self) -> list[Step]:
        return [
            Step("quickstart-workflow", [self.py, "examples/quickstart_workflow.py"]),
            Step("quickstart-agents", [self.py, "examples/quickstart_agents.py"]),
            Step("testrun-cli", [self.py, "-m", "dispatcher_sdk.agents", "testrun",
                                 "examples/quickstart_workflow.py:demo_pipeline", "--json"]),
            Step("wheel-build", [self.py, "-m", "pip", "wheel", "--no-deps", "--no-build-isolation", "-q",
                                 ".", "-w", str(self.out_dir / "dist")]),
        ]

    def trace_check(self, require_report: bool) -> Step:
        junits = list(self.junits)
        return Step("coverage-matrix",
                    check=lambda: evaluate_trace(junits, self.out_dir, require_report=require_report))

    def build(self, suite: str) -> list[Step]:
        spec = json.loads(TRACE_MAP.read_text(encoding="utf-8"))
        if suite == "lint":
            return self.lint()
        if suite == "report":
            return [self.pytest("pytest-report", spec["report_cases"])]
        if suite == "audit":
            return [self.pytest("pytest-audit", AUDIT_FILES)]
        if suite == "pg":
            return [self.pytest("pytest-pg-dual", PG_FILES),
                    self.pytest("pytest-pg-audit", ["tests/test_concurrency_e50a856.py", "-m", "postgresql"])]
        if suite == "fault":
            return [self.pytest("pytest-fault", FAULT_FILES)]
        if suite == "stateful":
            return [self.pytest("pytest-stateful", STATEFUL_FILES)]
        if suite == "trace":
            nodes = sorted({n for f in spec["findings"].values() for n in f["tests"]} | set(spec["report_cases"]))
            return [self.pytest("pytest-trace", [*nodes, *STATEFUL_FILES]), self.trace_check(True)]
        if suite == "stress":
            steps = []
            iter_envs: list[dict[str, object]] = []
            base = self.args.shuffle_seed if self.args.shuffle_seed is not None else random.randrange(1, 2**31)
            for i in range(self.args.repeat):
                rng = random.Random(base + i)
                step_name = f"pytest-stress-{i + 1:02d}"
                env = {"DISPATCHER_TEST_SHUFFLE_SEED": str(base + i),
                       "DISPATCHER_STATEFUL_SEEDS": _parse_seeds(self.args.stateful_seeds or "random:4", rng) or "",
                       "DISPATCHER_STATEFUL_STEPS": str(self.args.stateful_steps or 120)}
                iter_envs.append({"step": step_name, "env": dict(env)})
                steps.append(self.pytest(step_name, STRESS_FILES, env))
            junits = list(self.junits)
            allow_skips = bool(self.args.allow_skips)
            steps.append(
                Step(
                    "stress-aggregate",
                    check=lambda: evaluate_stress(junits, iter_envs, self.out_dir, allow_skips=allow_skips),
                )
            )
            return steps
        if suite == "smoke":
            return self.smoke()
        if suite == "quick":
            return [*self.lint(), self.pytest("pytest-quick", QUICK_FILES), self.trace_check(False)]
        if suite == "full":
            return [*self.lint(), self.pytest("pytest-full", ["tests"]), *self.smoke(), self.trace_check(True)]
        raise ValueError(f"unknown suite {suite!r}")


# ---------------------------------------------------------------- execution
def _run_command(step: Step, env: dict[str, str], log_path: Path, timeout: float | None) -> tuple[int | None, bool]:
    assert step.command is not None
    with log_path.open("w", encoding="utf-8", errors="replace") as log:
        log.write("$ " + " ".join(step.command) + "\n")
        proc = subprocess.Popen(step.command, cwd=REPO_ROOT, env={**env, **step.env}, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, errors="replace",
                                start_new_session=os.name != "nt")

        def pump() -> None:
            assert proc.stdout is not None
            for line in proc.stdout:
                sys.stdout.write(line)
                log.write(line)
            sys.stdout.flush()

        reader = threading.Thread(target=pump, daemon=True)
        reader.start()
        timed_out = False
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            _terminate_tree(proc)
        reader.join(timeout=10)
        if timed_out:
            log.write(f"\n[run_test_suite] step exceeded {timeout}s; process tree terminated\n")
        return proc.returncode, timed_out


def _terminate_tree(proc: subprocess.Popen[str]) -> None:
    for sig, grace in ((signal.SIGTERM, 15.0), (getattr(signal, "SIGKILL", signal.SIGTERM), 5.0)):
        try:
            if os.name != "nt":
                os.killpg(proc.pid, sig)
            else:
                proc.send_signal(sig)
        except ProcessLookupError:
            return
        try:
            proc.wait(timeout=grace)
            return
        except subprocess.TimeoutExpired:
            continue


def execute(step: Step, env: dict[str, str], out_dir: Path, args: argparse.Namespace) -> StepResult:
    start = time.monotonic()
    if step.check is not None:
        status, detail = step.check()
        return StepResult(step.name, status, None, None, round(time.monotonic() - start, 2), detail=detail)
    log_path = out_dir / f"{step.name}.log"
    rc, timed_out = _run_command(step, env, log_path, args.timeout)
    result = StepResult(step.name, "PASS", step.command, rc, round(time.monotonic() - start, 2),
                        log=str(log_path.relative_to(REPO_ROOT)) if log_path.is_relative_to(REPO_ROOT) else str(log_path),
                        env=dict(step.env))
    if step.junit is not None:
        outcomes = parse_junit(step.junit)
        result.counts = _count(outcomes)
        result.junit = str(step.junit)
        result.skipped_cases = sorted(n for n, o in outcomes.items() if o == "skipped")
        result.failed_cases = sorted(n for n, o in outcomes.items() if o in ("failed", "error"))
    if timed_out:
        result.status, result.detail = "TIMEOUT", f"exceeded {args.timeout}s"
    elif rc != 0:
        result.status = "FAIL"
        result.detail = "pytest collected no tests" if rc == 5 and step.junit else f"exit code {rc}"
    elif result.skipped_cases and not args.allow_skips:
        result.status, result.detail = "INCOMPLETE", f"{len(result.skipped_cases)} skipped case(s) are unverified"
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("suite", nargs="?", default="quick", choices=tuple(SUITE_DESCRIPTIONS))
    parser.add_argument("--list", action="store_true", help="list suites and exit")
    parser.add_argument("--backend", choices=("auto", "sqlite", "postgresql"), default="auto",
                        help="auto: run PG cases when a cluster can start (skips are reported); "
                             "sqlite: deselect PostgreSQL cases; postgresql: fail fast if PG is unavailable")
    parser.add_argument("--allow-skips", action="store_true", help="treat skipped cases as acceptable")
    parser.add_argument("--keep-going", action="store_true", help="continue after a failing step")
    parser.add_argument("--timeout", type=float, default=3600.0, help="per-step wall-clock limit in seconds")
    parser.add_argument("--hang-dump", type=int, default=300,
                        help="dump all thread stacks when one test exceeds N seconds (0 disables)")
    parser.add_argument("--shuffle-seed", type=int, default=None, help="randomize test order with this seed")
    parser.add_argument("--repeat", type=int, default=3, help="iterations for the stress suite")
    parser.add_argument("--stateful-seeds", default=None, help="comma list or random:N")
    parser.add_argument("--stateful-steps", type=int, default=None, help="transitions per stateful seed")
    parser.add_argument("--artifacts-dir", type=Path, default=None, help="default build/test-suite/<suite>-<time>")
    parser.add_argument("--json-out", type=Path, default=None, help="extra copy of the JSON summary")
    raw = list(sys.argv[1:] if argv is None else argv)
    own, extra = (raw[: raw.index("--")], raw[raw.index("--") + 1:]) if "--" in raw else (raw, [])
    args = parser.parse_args(own)

    if args.list:
        for name, desc in SUITE_DESCRIPTIONS.items():
            print(f"  {name:<9} {desc}")
        return 0

    stamp = _dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    out_dir = (args.artifacts_dir or REPO_ROOT / "build" / "test-suite" / f"{args.suite}-{stamp}").resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(REPO_ROOT / "src"), env.get("PYTHONPATH")]))
    env.setdefault("PYTHONFAULTHANDLER", "1")
    seeds = _parse_seeds(args.stateful_seeds, random.Random())
    if seeds and args.suite != "stress":
        env["DISPATCHER_STATEFUL_SEEDS"] = seeds
    if args.stateful_steps is not None and args.suite != "stress":
        env["DISPATCHER_STATEFUL_STEPS"] = str(args.stateful_steps)
    if args.shuffle_seed is not None and args.suite != "stress":
        env["DISPATCHER_TEST_SHUFFLE_SEED"] = str(args.shuffle_seed)

    if args.backend == "sqlite" and args.suite in ("pg", "trace"):
        parser.error(f"suite {args.suite!r} needs PostgreSQL and cannot run with --backend sqlite")
    if args.backend == "sqlite":
        env["DISPATCHER_DISABLE_PG"] = "1"
        env["DISPATCHER_DISABLE_DOCKER_PG"] = "1"
        env["DISPATCHER_BACKEND_FILTER"] = "sqlite"
        env.pop("DISPATCHER_TEST_POSTGRES_URL", None)
        print("NOTE: --backend sqlite deselects live PostgreSQL cases; they are NOT verified by this run.", flush=True)
    elif args.backend == "postgresql" or args.suite in ("pg", "trace"):
        ok, detail = _probe_postgres()
        if not ok:
            print(f"ERROR: PostgreSQL required but unavailable: {detail}", file=sys.stderr)
            return 2

    steps = Planner(args, out_dir, extra).build(args.suite)
    results: list[StepResult] = []
    t0 = time.monotonic()
    for step in steps:
        print(f"\n=== [{args.suite}] {step.name} ===", flush=True)
        res = execute(step, env, out_dir, args)
        results.append(res)
        counts = f" {asdict(res.counts)}" if res.counts else ""
        print(f"--- [{step.name}] {res.status} in {res.duration_seconds:.2f}s{counts} {res.detail}", flush=True)
        if res.status in ("FAIL", "TIMEOUT") and not args.keep_going and not step.name.startswith("pytest-stress"):
            break

    statuses = {r.status for r in results}
    rc = 1 if statuses & {"FAIL", "TIMEOUT"} else 3 if "INCOMPLETE" in statuses else 0
    total = round(time.monotonic() - t0, 2)
    print(f"\n=== Summary: suite={args.suite} backend={args.backend} total={total:.2f}s rc={rc} ===")
    for r in results:
        c = r.counts
        tally = f"pass={c.passed} fail={c.failed} err={c.errors} skip={c.skipped}" if c else ""
        print(f"  {r.name:<22} {r.status:<10} {r.duration_seconds:>8.2f}s  {tally} {r.detail}")
        for node in r.failed_cases:
            print(f"      failed:  {node}")
        for node in r.skipped_cases:
            print(f"      skipped: {node}")
    for skipped in steps[len(results):]:
        print(f"  {skipped.name:<22} NOT RUN")
    print(f"Artifacts: {out_dir}")

    report = {
        "suite": args.suite, "backend": args.backend, "returncode": rc, "total_duration_seconds": total,
        "python": sys.version.split()[0], "platform": sys.platform, "artifacts_dir": str(out_dir),
        "steps": [asdict(r) for r in results], "not_run": [s.name for s in steps[len(results):]],
    }
    text = json.dumps(report, indent=2) + "\n"
    (out_dir / "summary.json").write_text(text, encoding="utf-8")
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(text, encoding="utf-8")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
