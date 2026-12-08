"""Cleanroom CLI (`dispatcher-agents`) for preflight, run, inspect, resolve, permissions, and testrun."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import sys
import tempfile
import time
from typing import Any

from ..core.db import DatabaseManager, sdk_intents, sdk_invocations
from ._lifecycle import resolve_invocation_recovery
from ._termination import terminate_store_tasks
from .app import AgentApp
from .bash_harness import BashHarnessAdapter
from .preflight import PreflightError, preflight_agents
from .spec import AgentConfigurationError, ApplicationSpec


def _load_json_or_file(raw: str | None) -> Any:
    if raw is None:
        return None
    if raw.startswith("@"):
        return json.loads(Path(raw[1:]).read_text(encoding="utf-8"))
    return json.loads(raw)


def _cmd_preflight(args: argparse.Namespace) -> int:
    spec = ApplicationSpec.from_yaml(args.path)
    if args.allow_internal_calls:
        spec = spec.with_internal_calls()
    diags = preflight_agents(
        spec,
        state_dir=args.state_dir,
        database_url=args.database_url,
        base_dir=Path(args.path).resolve().parent,
        check_env=args.env,
        adapters={"bash": BashHarnessAdapter()} if args.env else None,
    )
    if args.json:
        print(json.dumps({"ok": True, "diagnostics": [d.to_dict() for d in diags]}, ensure_ascii=False, indent=2))
    else:
        print(f"Preflight passed ({len(spec.to_dict()['agents'])} agents, {len(diags)} warnings).")
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    prompt = args.prompt
    if prompt is None and not sys.stdin.isatty():
        prompt = sys.stdin.read()
    if not prompt:
        raise ValueError("a prompt argument or piped stdin input is required")

    if args.file:
        spec = ApplicationSpec.from_yaml(args.file)
        if args.allow_internal_calls:
            spec = spec.with_internal_calls()
    else:
        if not args.model:
            raise AgentConfigurationError("either --file or --model is required")
        spec = ApplicationSpec({"agent": {}}, defaults={"runtime": {"name": "bash", "model": args.model}})

    role = args.agent or next(iter(spec.to_dict()["agents"]))
    temp_dir: tempfile.TemporaryDirectory[str] | None = None
    state_dir: str | Path = args.state_dir
    if args.ephemeral:
        temp_dir = tempfile.TemporaryDirectory(prefix="dispatcher-ephemeral-")
        state_dir = temp_dir.name
    try:
        with AgentApp(
            spec,
            state_dir=state_dir,
            database_url=args.database_url,
            run_preflight_checks=not args.no_preflight,
            base_dir=Path(args.file).resolve().parent if args.file else None,
        ) as app:
            inv = app.invoke(role, prompt, request_id=args.request_id, timeout=args.timeout)
            out = inv.wait(timeout=args.timeout)
            if args.json:
                print(json.dumps({"ok": True, "invocation_id": inv.invocation_id, "output": out}, ensure_ascii=False, indent=2))
            else:
                print(out if isinstance(out, str) else json.dumps(out, ensure_ascii=False, indent=2))
            return 0
    finally:
        if temp_dir is not None:
            temp_dir.cleanup()


def _cmd_inspect(args: argparse.Namespace) -> int:
    import sqlalchemy as sa

    db = DatabaseManager(args.state_dir, database_url=args.database_url, enable_dbos=False, run_migrations=False)
    try:
        with db.connect() as conn:
            inv_stmt = sa.select(sdk_invocations).order_by(sdk_invocations.c.created_at.desc()).limit(args.limit)
            if args.agent:
                inv_stmt = inv_stmt.where(sdk_invocations.c.agent == args.agent)
            if args.invocation_id:
                inv_stmt = inv_stmt.where(sdk_invocations.c.invocation_id == args.invocation_id)
            invocations = [dict(r) for r in conn.execute(inv_stmt).mappings().all()]
            intents = [dict(r) for r in conn.execute(sa.select(sdk_intents)).mappings().all()]
        payload = {"invocations": invocations, "intents": intents}
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0
    finally:
        db.close()


def _cmd_resolve(args: argparse.Namespace) -> int:
    db = DatabaseManager(args.state_dir, database_url=args.database_url, enable_dbos=False, run_migrations=False)
    try:
        result_val = _load_json_or_file(args.result)
        receipt = resolve_invocation_recovery(
            db,
            db.target.state_dir,
            intent_key=args.intent_key,
            resolution=args.resolution,
            result=result_val,
            error=args.error,
            has_result=args.result is not None,
        )
        print(json.dumps(receipt))
        return 0
    finally:
        db.close()


def _cmd_terminate(args: argparse.Namespace) -> int:
    db = DatabaseManager(args.state_dir, database_url=args.database_url, enable_dbos=False, run_migrations=False)
    try:
        receipt = terminate_store_tasks(
            db,
            invocation_id=args.invocation_id,
            run_id=args.run_id,
            agent=args.agent,
            all_active=bool(args.all_active),
            reason=args.reason,
            wait=bool(args.wait),
            timeout=float(args.timeout),
        )
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return 0 if receipt["ok"] else 2
    finally:
        db.close()


def _cmd_testrun(args: argparse.Namespace) -> int:
    from ..workflows.testrun import load_workflow_target, testrun_workflow

    wf = load_workflow_target(args.target, workflow_name=args.workflow)
    result = testrun_workflow(
        wf,
        request=_load_json_or_file(args.input),
        expected_roles=args.expect_role,
        spec=args.spec,
        seed_fixtures=_load_json_or_file(args.fixtures),
        exercise_rework=not args.no_rework,
        mock_steps=args.mock_steps,
        state_dir=args.state_dir,
    )
    mermaid_text = result.to_mermaid()
    if args.mermaid:
        p = Path(args.mermaid)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(mermaid_text + "\n", encoding="utf-8")
    if args.html:
        hp = Path(args.html)
        hp.parent.mkdir(parents=True, exist_ok=True)
        hp.write_text(result.to_html(), encoding="utf-8")
    if args.json:
        payload = result.to_dict()
        payload["mermaid"] = mermaid_text
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        tag = "PASS" if result.ok else "FAIL"
        print(f"[{tag}] workflow={result.workflow_name} status={result.status} nodes={len(result.nodes)} reworks={result.rework_count} cache_hits={result.cache_hits} errors={len(result.errors)}")
        for diag in result.diagnostics:
            print(f"  [{diag.severity.upper()}] {diag.code} ({diag.role or '-'}): {diag.message}", file=sys.stderr if diag.severity == "error" else sys.stdout)
        if not args.mermaid and not args.html:
            print("\n" + mermaid_text)
    return 0 if result.ok else 2


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dispatcher-agents")
    commands = parser.add_subparsers(dest="command", required=True)

    for cmd_name in ("preflight", "validate"):
        p = commands.add_parser(cmd_name, help="Run side-effect-free preflight diagnostics")
        p.add_argument("path")
        p.add_argument("--state-dir")
        p.add_argument("--database-url")
        p.add_argument("--env", action="store_true")
        p.add_argument("--allow-internal-calls", action="store_true")
        p.add_argument("--json", action="store_true")

    run_p = commands.add_parser("run", help="Run a single agent invocation")
    run_p.add_argument("prompt", nargs="?")
    run_p.add_argument("-f", "--file")
    run_p.add_argument("-a", "--agent")
    run_p.add_argument("-m", "--model")
    run_p.add_argument("--state-dir", default="./.dispatcher-state")
    run_p.add_argument("--database-url")
    run_p.add_argument("--ephemeral", action="store_true")
    run_p.add_argument("--timeout", type=float, default=300.0)
    run_p.add_argument("--request-id")
    run_p.add_argument("--no-preflight", action="store_true")
    run_p.add_argument("--allow-internal-calls", action="store_true")
    run_p.add_argument("--json", action="store_true")

    insp_p = commands.add_parser("inspect", help="Inspect invocations and recovery intents")
    insp_p.add_argument("--state-dir", required=True)
    insp_p.add_argument("--database-url")
    insp_p.add_argument("--agent")
    insp_p.add_argument("--invocation-id")
    insp_p.add_argument("--limit", type=int, default=50)

    res_p = commands.add_parser("resolve", help="Explicitly resolve an indeterminate intent")
    res_p.add_argument("--state-dir", required=True)
    res_p.add_argument("--database-url")
    res_p.add_argument("--intent-key", required=True)
    res_p.add_argument("--resolution", choices=("succeeded", "failed"), required=True)
    res_p.add_argument("--result")
    res_p.add_argument("--error")

    for cmd_name in ("cancel", "terminate"):
        term_p = commands.add_parser(cmd_name, help="Force-terminate active AI invocations or workflow runs")
        term_p.add_argument("--state-dir", default="./.dispatcher-state")
        term_p.add_argument("--database-url")
        term_p.add_argument("--invocation-id")
        term_p.add_argument("--run-id")
        term_p.add_argument("--agent")
        term_p.add_argument("--all", dest="all_active", action="store_true")
        term_p.add_argument("--reason", default="force_terminated")
        term_p.add_argument("--wait", action="store_true")
        term_p.add_argument("--timeout", type=float, default=10.0)
        term_p.add_argument("--json", action="store_true")

    cfg_p = commands.add_parser("config", help="Inspect effective configuration")
    cfg_sub = cfg_p.add_subparsers(dest="inspection", required=True)
    show_p = cfg_sub.add_parser("show")
    show_p.add_argument("path")
    show_p.add_argument("--effective", action="store_true", required=True)

    tr_p = commands.add_parser("testrun", help="Dry-run a workflow with mock Triad handoffs")
    tr_p.add_argument("target")
    tr_p.add_argument("--workflow")
    tr_p.add_argument("--spec")
    tr_p.add_argument("--input")
    tr_p.add_argument("--fixtures")
    tr_p.add_argument("--expect-role", action="append", default=None)
    tr_p.add_argument("--no-rework", action="store_true")
    tr_p.add_argument("--mock-steps", action="store_true")
    tr_p.add_argument("--state-dir")
    tr_p.add_argument("--mermaid")
    tr_p.add_argument("--html")
    tr_p.add_argument("--json", action="store_true")

    args = parser.parse_args(argv)
    try:
        if args.command in ("preflight", "validate"):
            return _cmd_preflight(args)
        if args.command == "run":
            return _cmd_run(args)
        if args.command == "inspect":
            return _cmd_inspect(args)
        if args.command == "resolve":
            return _cmd_resolve(args)
        if args.command in ("cancel", "terminate"):
            return _cmd_terminate(args)
        if args.command == "config":
            print(json.dumps(ApplicationSpec.from_yaml(args.path).to_dict(), ensure_ascii=False, indent=2))
            return 0
        if args.command == "testrun":
            return _cmd_testrun(args)
        return 2
    except (PreflightError, AgentConfigurationError, LookupError, ValueError, RuntimeError, OSError) as exc:
        if getattr(args, "json", False):
            print(json.dumps({"ok": False, "code": type(exc).__name__, "error": str(exc)}, ensure_ascii=False))
        else:
            print(str(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
