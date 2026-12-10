"""Cleanroom CLI (`dispatcher-agents`) for preflight, run, inspect, resolve, permissions, and testrun."""

from __future__ import annotations

from collections.abc import Callable, Sequence
import json
from pathlib import Path
import sys
import tempfile
from typing import Any, TypeVar

import click

from ..core.db import DatabaseManager, sdk_intents, sdk_invocations
from ._lifecycle import resolve_invocation_recovery
from ._termination import terminate_store_tasks
from .app import AgentApp
from .bash_harness import BashHarnessAdapter
from .preflight import PreflightError, preflight_agents
from .spec import AgentConfigurationError, ApplicationSpec

_F = TypeVar("_F", bound=Callable[..., Any])


def _load_json_or_file(raw: str | None) -> Any:
    if raw is None:
        return None
    if raw.startswith("@"):
        return json.loads(Path(raw[1:]).read_text(encoding="utf-8"))
    return json.loads(raw)


def _db_options(*, default_state_dir: str | None = None, required_state_dir: bool = False) -> Callable[[_F], _F]:
    def _decorator(fn: _F) -> _F:
        fn = click.option("--database-url", default=None, help="Database URL override")(fn)
        fn = click.option(
            "--state-dir",
            default=default_state_dir,
            required=required_state_dir,
            help="State directory path",
        )(fn)
        return fn

    return _decorator


def _json_option(fn: _F) -> _F:
    return click.option("--json", "as_json", is_flag=True, help="Emit machine-readable JSON output")(fn)


@click.group(name="dispatcher-agents")
def cli_app() -> None:
    """Cleanroom CLI (`dispatcher-agents`) for preflight, run, inspect, resolve, terminate, and testrun."""


def _run_preflight_impl(
    path: str,
    state_dir: str | None,
    database_url: str | None,
    env: bool,
    allow_internal_calls: bool,
    as_json: bool,
) -> int:
    spec = ApplicationSpec.from_yaml(path)
    if allow_internal_calls:
        spec = spec.with_internal_calls()
    diags = preflight_agents(
        spec,
        state_dir=state_dir,
        database_url=database_url,
        base_dir=Path(path).resolve().parent,
        check_env=env,
        adapters={"bash": BashHarnessAdapter()} if env else None,
    )
    if as_json:
        print(json.dumps({"ok": True, "diagnostics": [d.to_dict() for d in diags]}, ensure_ascii=False, indent=2))
    else:
        print(f"Preflight passed ({len(spec.to_dict()['agents'])} agents, {len(diags)} warnings).")
    return 0


def _preflight_command() -> click.Command:
    @click.command(help="Run side-effect-free preflight diagnostics")
    @click.argument("path")
    @_db_options()
    @click.option("--env", is_flag=True)
    @click.option("--allow-internal-calls", is_flag=True)
    @_json_option
    def _cmd(
        path: str,
        state_dir: str | None,
        database_url: str | None,
        env: bool,
        allow_internal_calls: bool,
        as_json: bool,
    ) -> int:
        return _run_preflight_impl(path, state_dir, database_url, env, allow_internal_calls, as_json)

    return _cmd


for _preflight_name in ("preflight", "validate"):
    cli_app.add_command(_preflight_command(), name=_preflight_name)


@cli_app.command("run", help="Run a single agent invocation")
@click.argument("prompt", required=False, default=None)
@click.option("-f", "--file", default=None)
@click.option("-a", "--agent", default=None)
@click.option("-m", "--model", default=None)
@_db_options(default_state_dir="./.dispatcher-state")
@click.option("--ephemeral", is_flag=True)
@click.option("--timeout", type=float, default=300.0)
@click.option("--request-id", default=None)
@click.option("--no-preflight", is_flag=True)
@click.option("--allow-internal-calls", is_flag=True)
@_json_option
def _cmd_run(
    prompt: str | None,
    file: str | None,
    agent: str | None,
    model: str | None,
    state_dir: str,
    database_url: str | None,
    ephemeral: bool,
    timeout: float,
    request_id: str | None,
    no_preflight: bool,
    allow_internal_calls: bool,
    as_json: bool,
) -> int:
    if prompt is None and not sys.stdin.isatty():
        prompt = sys.stdin.read()
    if not prompt:
        raise ValueError("a prompt argument or piped stdin input is required")

    if file:
        spec = ApplicationSpec.from_yaml(file)
        if allow_internal_calls:
            spec = spec.with_internal_calls()
    else:
        if not model:
            raise AgentConfigurationError("either --file or --model is required")
        spec = ApplicationSpec({"agent": {}}, defaults={"runtime": {"name": "bash", "model": model}})

    role = agent or next(iter(spec.to_dict()["agents"]))
    temp_dir: tempfile.TemporaryDirectory[str] | None = None
    eff_state_dir: str | Path = state_dir
    if ephemeral:
        temp_dir = tempfile.TemporaryDirectory(prefix="dispatcher-ephemeral-")
        eff_state_dir = temp_dir.name
    try:
        with AgentApp(
            spec,
            state_dir=eff_state_dir,
            database_url=database_url,
            run_preflight_checks=not no_preflight,
            base_dir=Path(file).resolve().parent if file else None,
        ) as app:
            inv = app.invoke(role, prompt, request_id=request_id, timeout=timeout)
            out = inv.wait(timeout=timeout)
            if as_json:
                print(
                    json.dumps({"ok": True, "invocation_id": inv.invocation_id, "output": out}, ensure_ascii=False, indent=2)
                )
            else:
                print(out if isinstance(out, str) else json.dumps(out, ensure_ascii=False, indent=2))
            return 0
    finally:
        if temp_dir is not None:
            temp_dir.cleanup()


@cli_app.command("inspect", help="Inspect invocations and recovery intents")
@_db_options(required_state_dir=True)
@click.option("--agent", default=None)
@click.option("--invocation-id", default=None)
@click.option("--limit", type=int, default=50)
def _cmd_inspect(
    state_dir: str,
    database_url: str | None,
    agent: str | None,
    invocation_id: str | None,
    limit: int,
) -> int:
    import sqlalchemy as sa

    db = DatabaseManager(state_dir, database_url=database_url, enable_dbos=False, run_migrations=False)
    try:
        with db.connect() as conn:
            inv_stmt = sa.select(sdk_invocations).order_by(sdk_invocations.c.created_at.desc()).limit(limit)
            if agent:
                inv_stmt = inv_stmt.where(sdk_invocations.c.agent == agent)
            if invocation_id:
                inv_stmt = inv_stmt.where(sdk_invocations.c.invocation_id == invocation_id)
            invocations = [dict(r) for r in conn.execute(inv_stmt).mappings().all()]
            intents = [dict(r) for r in conn.execute(sa.select(sdk_intents)).mappings().all()]
        payload = {"invocations": invocations, "intents": intents}
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0
    finally:
        db.close()


@cli_app.command("resolve", help="Explicitly resolve an indeterminate intent")
@_db_options(required_state_dir=True)
@click.option("--intent-key", required=True)
@click.option("--resolution", type=click.Choice(["succeeded", "failed"]), required=True)
@click.option("--result", default=None)
@click.option("--error", default=None)
def _cmd_resolve(
    state_dir: str,
    database_url: str | None,
    intent_key: str,
    resolution: str,
    result: str | None,
    error: str | None,
) -> int:
    db = DatabaseManager(state_dir, database_url=database_url, enable_dbos=False, run_migrations=False)
    try:
        result_val = _load_json_or_file(result)
        receipt = resolve_invocation_recovery(
            db,
            db.target.state_dir,
            intent_key=intent_key,
            resolution=resolution,
            result=result_val,
            error=error,
            has_result=result is not None,
        )
        print(json.dumps(receipt))
        return 0
    finally:
        db.close()


def _terminate_impl(
    state_dir: str,
    database_url: str | None,
    invocation_id: str | None,
    run_id: str | None,
    agent: str | None,
    all_active: bool,
    reason: str,
    wait: bool,
    timeout: float,
) -> int:
    db = DatabaseManager(state_dir, database_url=database_url, enable_dbos=False, run_migrations=False)
    try:
        receipt = terminate_store_tasks(
            db,
            invocation_id=invocation_id,
            run_id=run_id,
            agent=agent,
            all_active=bool(all_active),
            reason=reason,
            wait=bool(wait),
            timeout=float(timeout),
        )
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return 0 if receipt["ok"] else 2
    finally:
        db.close()


def _terminate_command() -> click.Command:
    @click.command(help="Force-terminate active AI invocations or workflow runs")
    @_db_options(default_state_dir="./.dispatcher-state")
    @click.option("--invocation-id", default=None)
    @click.option("--run-id", default=None)
    @click.option("--agent", default=None)
    @click.option("--all", "all_active", is_flag=True)
    @click.option("--reason", default="force_terminated")
    @click.option("--wait", is_flag=True)
    @click.option("--timeout", type=float, default=10.0)
    @_json_option
    def _cmd(
        state_dir: str,
        database_url: str | None,
        invocation_id: str | None,
        run_id: str | None,
        agent: str | None,
        all_active: bool,
        reason: str,
        wait: bool,
        timeout: float,
        as_json: bool,
    ) -> int:
        _ = as_json
        return _terminate_impl(state_dir, database_url, invocation_id, run_id, agent, all_active, reason, wait, timeout)

    return _cmd


for _term_name in ("cancel", "terminate"):
    cli_app.add_command(_terminate_command(), name=_term_name)


@cli_app.group("config", help="Inspect effective configuration")
def _config_group() -> None:
    pass


@_config_group.command("show")
@click.argument("path")
@click.option("--effective", is_flag=True, required=True)
def _cmd_config_show(path: str, effective: bool) -> int:
    _ = effective
    print(json.dumps(ApplicationSpec.from_yaml(path).to_dict(), ensure_ascii=False, indent=2))
    return 0


@cli_app.command("testrun", help="Dry-run a workflow with mock Triad handoffs")
@click.argument("target")
@click.option("--workflow", default=None)
@click.option("--spec", default=None)
@click.option("--input", "input_raw", default=None)
@click.option("--fixtures", default=None)
@click.option("--expect-role", multiple=True)
@click.option("--no-rework", is_flag=True)
@click.option("--mock-steps", is_flag=True)
@click.option("--state-dir", default=None)
@click.option("--mermaid", default=None)
@click.option("--html", default=None)
@_json_option
def _cmd_testrun(
    target: str,
    workflow: str | None,
    spec: str | None,
    input_raw: str | None,
    fixtures: str | None,
    expect_role: tuple[str, ...],
    no_rework: bool,
    mock_steps: bool,
    state_dir: str | None,
    mermaid: str | None,
    html: str | None,
    as_json: bool,
) -> int:
    from ..workflows.testrun import load_workflow_target, testrun_workflow

    wf = load_workflow_target(target, workflow_name=workflow)
    result = testrun_workflow(
        wf,
        request=_load_json_or_file(input_raw),
        expected_roles=list(expect_role) or None,
        spec=spec,
        seed_fixtures=_load_json_or_file(fixtures),
        exercise_rework=not no_rework,
        mock_steps=mock_steps,
        state_dir=state_dir,
    )
    mermaid_text = result.to_mermaid()
    if mermaid:
        p = Path(mermaid)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(mermaid_text + "\n", encoding="utf-8")
    if html:
        hp = Path(html)
        hp.parent.mkdir(parents=True, exist_ok=True)
        hp.write_text(result.to_html(), encoding="utf-8")
    if as_json:
        payload = result.to_dict()
        payload["mermaid"] = mermaid_text
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        tag = "PASS" if result.ok else "FAIL"
        print(
            f"[{tag}] workflow={result.workflow_name} status={result.status} nodes={len(result.nodes)} "
            f"reworks={result.rework_count} cache_hits={result.cache_hits} errors={len(result.errors)}"
        )
        for diag in result.diagnostics:
            print(
                f"  [{diag.severity.upper()}] {diag.code} ({diag.role or '-'}): {diag.message}",
                file=sys.stderr if diag.severity == "error" else sys.stdout,
            )
        if not mermaid and not html:
            print("\n" + mermaid_text)
    return 0 if result.ok else 2


def main(argv: Sequence[str] | None = None) -> int:
    args_list = list(argv) if argv is not None else sys.argv[1:]
    want_json = "--json" in args_list
    try:
        rv = cli_app.main(args=args_list, prog_name="dispatcher-agents", standalone_mode=False)
        return int(rv) if isinstance(rv, int) else 0
    except click.exceptions.Exit as exc:
        return int(exc.exit_code)
    except click.ClickException as exc:
        if want_json:
            print(json.dumps({"ok": False, "code": type(exc).__name__, "error": exc.format_message()}, ensure_ascii=False))
        else:
            exc.show()
        return int(exc.exit_code or 2)
    except (PreflightError, AgentConfigurationError, LookupError, ValueError, RuntimeError, OSError) as exc:
        if want_json:
            print(json.dumps({"ok": False, "code": type(exc).__name__, "error": str(exc)}, ensure_ascii=False))
        else:
            print(str(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
