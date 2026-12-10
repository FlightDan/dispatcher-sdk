"""Focused tests for dependency consolidations (SQLAlchemy TypeDecorator, graphlib, croniter, click, pathspec, cloudpickle+tblib)."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import threading
import traceback
from typing import Any

import pytest
import sqlalchemy as sa

from dispatcher_sdk.adapters import CallableAgentAdapter
from dispatcher_sdk.agents import AgentApp, ApplicationSpec, cli as agents_cli
from dispatcher_sdk.agents._knowledge import KnowledgeStore
from dispatcher_sdk.agents.spec import AgentConfigurationError
from dispatcher_sdk.core.db import (
    DatabaseManager,
    sdk_intents,
    sdk_invocations,
    sdk_knowledge,
    wf_runs,
    wf_snapshots,
)
from dispatcher_sdk.core.process_guard import run_isolated_step
from dispatcher_sdk.workflows import ContractError, StepContext, WorkflowEngine, step, workflow
from dispatcher_sdk.workspace._paths import _matches_any_glob


def test_canonical_json_and_bounded_text_roundtrip_and_unwrapped_errors(tmp_path: Path) -> None:
    db = DatabaseManager(tmp_path / "st_db", enable_dbos=False)
    try:
        # 1. Nullable CanonicalJSON preserves SQL NULL on None and decodes dict/list round-trip
        with db.begin() as conn:
            conn.execute(
                sa.insert(sdk_intents).values(
                    intent_key="ik-null",
                    invocation_id="inv-1",
                    step_key="s",
                    attempt=1,
                    fence=1,
                    state="performing",
                    payload_json=None,
                    result_json={"items": [1, 2], "flag": False},
                    error_json=None,
                    created_at=1.0,
                    updated_at=1.0,
                )
            )
        with db.connect() as conn:
            row = conn.execute(sa.select(sdk_intents).where(sdk_intents.c.intent_key == "ik-null")).mappings().one()
            raw_sql = conn.execute(
                sa.text("SELECT payload_json, result_json FROM sdk_intents WHERE intent_key = 'ik-null'")
            ).one()
            assert raw_sql[0] is None
            assert isinstance(raw_sql[1], str)
            assert row["payload_json"] is None
            assert row["result_json"] == {"items": [1, 2], "flag": False}

        # 2. NOT NULL CanonicalJSON with encode_none=True stores "null" and decodes back to None
        ks = KnowledgeStore(db)
        committed = ks.commit("empty_val", None, None)
        assert committed == {"name": "empty_val", "version": 1, "value": None}
        assert ks.read("empty_val") == {"name": "empty_val", "version": 1, "value": None}
        with db.connect() as conn:
            raw_k = conn.execute(sa.text("SELECT value_json FROM sdk_knowledge WHERE name = 'empty_val'")).scalar_one()
            assert raw_k == "null"

        # 3. Handle limits unwrap directly to ValueError / ContractError (not StatementError)
        with pytest.raises(ValueError, match="16 KiB database handle limit"):
            with db.begin() as conn:
                conn.execute(
                    sa.insert(sdk_intents).values(
                        intent_key="ik-big",
                        invocation_id="inv-1",
                        step_key="s",
                        attempt=1,
                        fence=1,
                        state="performing",
                        payload_json={"blob": "x" * 17_000},
                        result_json=None,
                        error_json=None,
                        created_at=1.0,
                        updated_at=1.0,
                    )
                )

        with pytest.raises(ValueError, match="16 KiB database handle limit"):
            with db.begin() as conn:
                conn.execute(
                    sa.insert(sdk_invocations).values(
                        invocation_id="inv-big",
                        request_id="req-big",
                        run_id="run-1",
                        agent="a",
                        state="queued",
                        parent_invocation_id=None,
                        session_id=None,
                        input_json=json.dumps("x" * 17_000),
                        output_json=None,
                        artifacts_json={},
                        error_json=None,
                        metadata_json={},
                        cancel_requested=0,
                        deadline=9999.0,
                        created_at=1.0,
                        updated_at=1.0,
                    )
                )

        with pytest.raises(ContractError, match="16 KiB database handle limit"):
            with db.begin() as conn:
                conn.execute(
                    sa.insert(wf_runs).values(
                        run_id="run-big",
                        workflow_name="wf",
                        status="running",
                        request_json={"blob": "y" * 17_000},
                        revision=0,
                        created_at=1.0,
                        updated_at=1.0,
                    )
                )

        with pytest.raises(ContractError, match="16 KiB database handle limit"):
            with db.begin() as conn:
                conn.execute(
                    sa.insert(wf_snapshots).values(
                        run_id="run-1",
                        ticket_id="t-1",
                        rev=1,
                        role="r",
                        instance_key=None,
                        input_digest="d",
                        input_lineage_json=[],
                        data_json={"blob": "z" * 17_000},
                        artifacts_json={},
                        git_commit_json=None,
                        session_id=None,
                        invocation_id=None,
                        waived=0,
                        created_at=1.0,
                    )
                )
    finally:
        db.close()


def test_graphlib_cycle_detection() -> None:
    with pytest.raises(AgentConfigurationError, match="cycle involving"):
        ApplicationSpec(
            {
                "a": {"inputs": {"x": {"ref": "c.output"}}},
                "b": {"inputs": {"x": {"ref": "a.output"}}},
                "c": {"inputs": {"x": {"ref": "b.output"}}},
            }
        )

    with pytest.raises(AgentConfigurationError, match="cycle involving"):
        ApplicationSpec(
            {
                "a": {"trigger": {"mode": "state", "events": ["b.succeeded"]}},
                "b": {"trigger": {"mode": "state", "events": ["a.succeeded"]}},
            }
        )


def test_croniter_validation_and_live_schedule_trigger(tmp_path: Path) -> None:
    spec_5 = ApplicationSpec({"ticker": {"trigger": {"mode": "schedule", "cron": "*/5 * * * *"}}})
    assert spec_5.to_dict()["agents"]["ticker"]["trigger"]["cron"] == "*/5 * * * *"

    with pytest.raises(AgentConfigurationError, match="valid cron expression"):
        ApplicationSpec({"ticker": {"trigger": {"mode": "schedule", "cron": "not a cron"}}})

    with pytest.raises(AgentConfigurationError, match="valid cron expression"):
        ApplicationSpec({"ticker": {"trigger": {"mode": "schedule", "cron": "99 * * * *"}}})

    with pytest.raises(AgentConfigurationError, match="exactly one"):
        ApplicationSpec({"ticker": {"trigger": {"mode": "schedule", "interval_seconds": 5, "cron": "*/5 * * * *"}}})

    with pytest.raises(AgentConfigurationError, match="requires trigger.mode='schedule'"):
        ApplicationSpec({"ticker": {"trigger": {"mode": "inputs_ready", "cron": "* * * * *"}}})

    with pytest.raises(AgentConfigurationError, match="trigger.mode='state'"):
        ApplicationSpec(
            {
                "a": {},
                "b": {"trigger": {"mode": "state", "events": ["a.succeeded"], "cron": "* * * * *"}},
            }
        )

    seen_inputs: list[Any] = []
    fired = threading.Event()

    def _on_cron(req: Any, _host: Any) -> str:
        seen_inputs.append(req.input)
        fired.set()
        return f"tick:{req.input.get('cron')}"

    spec_live = ApplicationSpec(
        {
            "cron_worker": {
                "runtime": {"name": "c"},
                "trigger": {"mode": "schedule", "cron": "* * * * * *"},
            }
        }
    )
    with AgentApp(
        spec_live,
        state_dir=tmp_path / "cron_state",
        adapters={"c": CallableAgentAdapter(_on_cron)},
        run_preflight_checks=False,
    ):
        assert fired.wait(3.5), "croniter 6-field '* * * * * *' trigger did not fire within 3.5s"
    assert any(
        isinstance(item, dict) and item.get("trigger") == "schedule" and item.get("cron") == "* * * * * *"
        for item in seen_inputs
    )


def test_click_cli_commands_and_json_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    yaml_path = tmp_path / "app.yaml"
    yaml_path.write_text(
        "schema_version: 1\n"
        "agents:\n"
        "  worker:\n"
        "    runtime: { name: c }\n",
        encoding="utf-8",
    )

    assert agents_cli.main(["preflight", str(yaml_path), "--json"]) == 0
    preflight_doc = json.loads(capsys.readouterr().out)
    assert preflight_doc["ok"] is True

    assert agents_cli.main(["validate", str(yaml_path)]) == 0
    _ = capsys.readouterr()

    assert agents_cli.main(["config", "show", str(yaml_path), "--effective"]) == 0
    cfg_doc = json.loads(capsys.readouterr().out)
    assert "worker" in cfg_doc["agents"]

    # Missing required --effective option exits with code 2
    assert agents_cli.main(["config", "show", str(yaml_path)]) == 2
    _ = capsys.readouterr()

    # Interspersed --json after positional prompt on `run`
    monkeypatch.setattr(
        agents_cli,
        "AgentApp",
        lambda *args, **kwargs: AgentApp(
            *args,
            **kwargs,
            adapters={"c": CallableAgentAdapter(lambda req, _host: f"ECHO:{req.input}")},
        ),
    )
    assert agents_cli.main(["run", "-f", str(yaml_path), "--state-dir", str(tmp_path / "cli_st"), "hello", "--json"]) == 0
    run_doc = json.loads(capsys.readouterr().out)
    assert run_doc["ok"] is True and run_doc["output"] == "ECHO:hello"

    # Invalid configuration with --json emits JSON error and exit code 2
    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text(
        "schema_version: 1\nagents:\n  bad:\n    trigger: { mode: schedule, cron: 'invalid cron' }\n",
        encoding="utf-8",
    )
    assert agents_cli.main(["preflight", str(bad_yaml), "--json"]) == 2
    err_doc = json.loads(capsys.readouterr().out)
    assert err_doc["ok"] is False and err_doc["code"] == "AgentConfigurationError"


def test_pathspec_workspace_glob_matching() -> None:
    assert _matches_any_glob("app.log", ("*.log", "!important.log")) is True
    assert _matches_any_glob("important.log", ("*.log", "!important.log")) is False
    assert _matches_any_glob("src/main.c", ("src/*.[ch]",)) is True
    assert _matches_any_glob("src/main.h", ("src/*.[ch]",)) is True
    assert _matches_any_glob("src/main.py", ("src/*.[ch]",)) is False
    assert _matches_any_glob("docs/sub/deep/readme.md", ("docs/**/*.md",)) is True
    assert _matches_any_glob("src/[draft].txt", ("src/[draft].txt",)) is True
    assert _matches_any_glob("src/d", ("src/[draft].txt",)) is False


def test_cloudpickle_closure_and_tblib_traceback_isolation(tmp_path: Path) -> None:
    multiplier = 7

    @step(isolate_process=True)
    def mul_closure_step(_ctx: StepContext, x: int) -> int:
        return x * multiplier

    @workflow
    async def closure_wf(_ctx: Any, x: int) -> int:
        return (await mul_closure_step(x)).data

    eng = WorkflowEngine(tmp_path / "iso_closure_st")
    try:
        res = eng.run(closure_wf, 6)
        assert res.value == 42
    finally:
        eng.close()

    class LocalCustomStepError(RuntimeError):
        def __init__(self, msg: str, *, code: int) -> None:
            super().__init__(msg)
            self.code = code

    def _inner_failing_helper() -> None:
        raise LocalCustomStepError("custom failure", code=418)

    def _step_entrypoint() -> None:
        _inner_failing_helper()

    ws = tmp_path / "iso_ws"
    ws.mkdir(parents=True, exist_ok=True)
    with pytest.raises(RuntimeError) as exc_info:
        run_isolated_step(
            _step_entrypoint,
            (),
            {},
            step_meta={
                "blobs_dir": tmp_path / "blobs",
                "git_dir": tmp_path / "git",
                "workspace": ws,
                "ticket_id": "t-tb",
                "rev": 1,
                "wants_ctx": False,
            },
        )
    caught = exc_info.value
    assert type(caught).__name__ == "LocalCustomStepError"
    assert getattr(caught, "code", None) == 418
    tb_names = [frame.name for frame in traceback.extract_tb(caught.__traceback__)]
    assert "_inner_failing_helper" in tb_names


def test_pep562_lazy_exports_and_worker_cold_start_isolation(tmp_path: Path) -> None:
    import importlib

    # 1. All __all__ exports across public packages resolve cleanly and appear in dir(pkg)
    for pkg_name in (
        "dispatcher_sdk",
        "dispatcher_sdk.core",
        "dispatcher_sdk.workflows",
        "dispatcher_sdk.agents",
        "dispatcher_sdk.adapters",
        "dispatcher_sdk.workspace",
    ):
        pkg = importlib.import_module(pkg_name)
        dir_set = set(dir(pkg))
        for sym in pkg.__all__:
            assert hasattr(pkg, sym), f"{pkg_name} missing lazy export {sym!r}"
            assert sym in dir_set

    # 2. Retired/nonexistent attributes stay hidden
    top = importlib.import_module("dispatcher_sdk")
    for missing in ("Dispatcher", "Orchestrator", "execution_kernel", "nonexistent_attr"):
        assert not hasattr(top, missing)

    # 3. Submodule attribute access works lazily
    assert top.agents.spec.ApplicationSpec is top.ApplicationSpec

    # 4. Fresh subprocess imports avoid cascading dbos / sqlalchemy / yaml / click / etc.
    for expr, forbidden in (
        (
            "import dispatcher_sdk; _ = dispatcher_sdk.__version__",
            ("dbos", "sqlalchemy", "yaml", "click", "croniter", "pathspec", "cloudpickle", "tblib"),
        ),
        (
            "from dispatcher_sdk import Role, step, subworkflow, workflow, Decision",
            ("dbos", "sqlalchemy"),
        ),
        (
            "import dispatcher_sdk.core._subreaper_worker",
            ("dbos", "sqlalchemy", "yaml", "click", "croniter", "pathspec", "cloudpickle", "tblib"),
        ),
    ):
        code = (
            "import sys; "
            f"{expr}; "
            f"bad = [m for m in {forbidden!r} if any(k == m or k.startswith(m + '.') for k in sys.modules)]; "
            "assert not bad, f'unexpectedly imported: {bad}'"
        )
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, proc.stderr or proc.stdout

    # 5. Isolated @step worker subprocess executes user code without importing dbos/sqlalchemy
    @step(isolate_process=True)
    def check_worker_modules(_ctx: StepContext) -> dict[str, Any]:
        loaded = list(sys.modules)
        return {
            "has_dbos": any(k == "dbos" or k.startswith("dbos.") for k in loaded),
            "has_sqlalchemy": any(k == "sqlalchemy" or k.startswith("sqlalchemy.") for k in loaded),
        }

    @workflow
    async def check_iso_mods_wf(_ctx: Any) -> dict[str, Any]:
        return (await check_worker_modules()).data

    eng = WorkflowEngine(tmp_path / "iso_mod_check")
    try:
        out = eng.run(check_iso_mods_wf).value
        assert out == {"has_dbos": False, "has_sqlalchemy": False}
    finally:
        eng.close()
