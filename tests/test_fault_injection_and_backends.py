from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from dispatcher_sdk import (
    AgentApp,
    ApplicationSpec,
    CallableAgentAdapter,
    DatabaseManager,
    RecoveryRequiredError,
    open_agents,
    resolve_database_target,
)
from dispatcher_sdk.agents.cli import main as cli_main
from dispatcher_sdk.core.db import metadata


def test_sigkill_indeterminate_effect_parks_and_blocks_blind_retry(tmp_path: Path) -> None:
    state_dir = tmp_path / "crash_state"
    side_effect_flag = tmp_path / "external_started.txt"
    spec_file = tmp_path / "agents.yaml"
    spec_file.write_text(
        """
schema_version: 1
agents:
  deployer:
    runtime:
      name: callable
""",
        encoding="utf-8",
    )

    worker_script = tmp_path / "crash_worker.py"
    worker_script.write_text(
        f"""
import pathlib, time
from dispatcher_sdk import AgentApp
from dispatcher_sdk.adapters import CallableAgentAdapter as CallableAdapter

def deploy_fn(req, port):
    prep = port.prepare_native("external_deploy")
    port.authorize_native(prep["intent_key"])
    pathlib.Path({str(side_effect_flag)!r}).write_text(prep["intent_key"], encoding="utf-8")
    time.sleep(60)
    return {{"ok": True}}

app = AgentApp({str(spec_file)!r}, state_dir={str(state_dir)!r}, adapters={{"callable": CallableAdapter(deploy_fn)}})
inv = app.invoke("deployer", {{"env": "prod"}})
inv.wait()
""",
        encoding="utf-8",
    )

    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    proc = subprocess.Popen([sys.executable, str(worker_script)], env=env)
    try:
        deadline = time.monotonic() + 15.0
        while not side_effect_flag.is_file() and time.monotonic() < deadline:
            assert proc.poll() is None, "crash_worker exited before reaching external side effect"
            time.sleep(0.05)
        assert side_effect_flag.is_file()
        intent_key = side_effect_flag.read_text(encoding="utf-8").strip()
        proc.kill()
        proc.wait(timeout=5.0)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)

    # Remove marker before reopening so we also verify DBOS recovery NEVER blindly re-runs deploy_fn
    side_effect_flag.unlink()
    app = AgentApp(
        spec_file,
        state_dir=state_dir,
        adapters={"callable": CallableAgentAdapter(lambda req, p: (side_effect_flag.write_text("REEXECUTED"), {"ok": True})[1])},
    )
    try:
        recovered = app.reconcile_startup()
        assert intent_key in recovered["recovery_intents"]
        assert not side_effect_flag.exists(), "adapter must NOT re-execute on reopen while intent is performing/recovery_required"
        intent = app.db.get_intent(intent_key)
        assert intent is not None and intent.state == "recovery_required"

        # Blind re-entry into begin_intent with same intent_key MUST raise RecoveryRequiredError
        from dispatcher_sdk.core.machines import MonotonicFence

        with pytest.raises(RecoveryRequiredError):
            app.db.begin_intent(
                intent_key=intent_key,
                fence=MonotonicFence(intent.invocation_id, attempt=2, fence=2),
                step_key="external_deploy",
            )
    finally:
        app.close()

    # Prelaunch proof remains safely retryable (`not_launched`)
    db = DatabaseManager(tmp_path / "prelaunch_state", enable_dbos=False)
    try:
        from dispatcher_sdk.core.machines import MonotonicFence

        f1 = MonotonicFence("inv-pre", 1, 1)
        db.begin_intent(intent_key="pre-k", fence=f1, step_key="call")
        st = db.abort_intent_prelaunch("pre-k", fence=f1, prelaunch_proven=True)
        assert st == "not_launched"
        rec2 = db.begin_intent(intent_key="pre-k", fence=f1.next_attempt(), step_key="call")
        assert rec2.state == "performing"
        done = db.commit_intent("pre-k", fence=f1.next_attempt(), result={"done": True})
        assert done.state == "completed"
    finally:
        db.close()

    # Resolve CLI clears quarantined intent cleanly
    rc = cli_main(
        [
            "resolve",
            "--state-dir",
            str(state_dir),
            "--intent-key",
            intent_key,
            "--resolution",
            "succeeded",
            "--result",
            '{"external": "verified"}',
        ]
    )
    assert rc == 0


def test_single_sqlite_guarantee_and_postgresql_dialect_portability(tmp_path: Path, capsys: Any) -> None:
    pg_target = resolve_database_target(tmp_path / "pg_unused", database_url="postgres://u:secret@db.internal:5432/sdk")
    assert pg_target.backend == "postgresql"
    assert pg_target.url.startswith("postgresql://")

    # Verify every table DDL and upsert SQL compiles cleanly under PostgreSQL dialect
    pg = postgresql.dialect()
    for table in metadata.sorted_tables:
        ddl = str(sa.schema.CreateTable(table).compile(dialect=pg))
        assert table.name in ddl

    state_dir = tmp_path / "single_db"
    app = open_agents(
        state_dir=state_dir,
        adapters={"callable": CallableAgentAdapter(lambda req, p: {"ok": True})},
        worker={"runtime": {"name": "callable"}},
    )
    try:
        assert app.ask("worker", "hi") == {"ok": True}
    finally:
        app.close()

    sqlite_files = sorted(p.relative_to(state_dir).as_posix() for p in state_dir.rglob("*.sqlite3"))
    assert sqlite_files == ["state.sqlite3"]
    assert list(state_dir.rglob("*.db")) == []

    # CLI preflight, config show --effective, inspect verification
    yaml_path = tmp_path / "agents.yaml"
    yaml_path.write_text(
        """
schema_version: 1
agents:
  solo:
    runtime:
      name: callable
""",
        encoding="utf-8",
    )
    assert cli_main(["config", "show", str(yaml_path), "--effective"]) == 0
    eff = json.loads(capsys.readouterr().out)
    assert "solo" in eff["agents"]

    assert cli_main(["inspect", "--state-dir", str(state_dir)]) == 0
    insp = json.loads(capsys.readouterr().out)
    assert len(insp["invocations"]) == 1


def test_wheel_packaging_py_typed_and_cleanroom_surface(tmp_path: Path) -> None:
    import importlib
    import zipfile

    import dispatcher_sdk

    repo_root = Path(__file__).resolve().parents[1]
    assert dispatcher_sdk.__version__ == "0.9.0.dev1"
    assert not hasattr(dispatcher_sdk, "Dispatcher")
    assert not hasattr(dispatcher_sdk, "Orchestrator")
    for legacy_pkg in ("dispatcher_sdk.execution_kernel", "dispatcher_sdk.orchestrator", "dispatcher_sdk.observability"):
        with pytest.raises(ModuleNotFoundError):
            importlib.import_module(legacy_pkg)

    lint_proc = subprocess.run(
        [sys.executable, str(repo_root / "scripts" / "lint_cleanroom_invariants.py")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert lint_proc.returncode == 0, lint_proc.stderr

    wheel_dir = tmp_path / "wheelhouse"
    wheel_dir.mkdir()
    build_proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-deps",
            "--no-build-isolation",
            "--wheel-dir",
            str(wheel_dir),
            str(repo_root),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert build_proc.returncode == 0, build_proc.stderr + build_proc.stdout
    wheels = list(wheel_dir.glob("dispatcher_sdk-0.9.0.dev1-*.whl"))
    assert len(wheels) == 1
    wheel_path = wheels[0]

    with zipfile.ZipFile(wheel_path) as zf:
        names = zf.namelist()
    assert "dispatcher_sdk/py.typed" in names
    assert not any("__pycache__" in n or n.endswith(".pyc") for n in names)
    assert not any(
        n.startswith(("dispatcher_sdk/execution_kernel/", "dispatcher_sdk/orchestrator/", "dispatcher_sdk/observability/"))
        for n in names
    )

    check_code = f"""
import importlib
import dispatcher_sdk
assert {str(wheel_path)!r} in str(dispatcher_sdk.__file__), dispatcher_sdk.__file__
assert dispatcher_sdk.__version__ == "0.9.0.dev1"
assert not hasattr(dispatcher_sdk, "Dispatcher")
assert not hasattr(dispatcher_sdk, "Orchestrator")
for mod in ("dispatcher_sdk.execution_kernel", "dispatcher_sdk.orchestrator", "dispatcher_sdk.observability"):
    try:
        importlib.import_module(mod)
    except ModuleNotFoundError:
        continue
    raise AssertionError(f"legacy module {{mod!r}} unexpectedly importable")
print("WHEEL_SURFACE_OK")
"""
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    env["PYTHONPATH"] = str(wheel_path)
    sub_proc = subprocess.run(
        [sys.executable, "-c", check_code],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert sub_proc.returncode == 0, sub_proc.stderr + sub_proc.stdout
    assert "WHEEL_SURFACE_OK" in sub_proc.stdout

    import re
    import tarfile

    sdist_dir = tmp_path / "sdist"
    sdist_dir.mkdir()
    sdist_proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from setuptools import build_meta; print(build_meta.build_sdist(sys.argv[1]))",
            str(sdist_dir),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert sdist_proc.returncode == 0, sdist_proc.stderr + sdist_proc.stdout
    sdists = list(sdist_dir.glob("dispatcher_sdk-0.9.0.dev1*.tar.gz"))
    assert len(sdists) == 1
    with tarfile.open(sdists[0], "r:gz") as tf:
        members = tf.getnames()
    assert any(m.endswith("/src/dispatcher_sdk/py.typed") for m in members)
    assert any(m.endswith("/docs/PUBLIC_API.md") for m in members)
    assert any(m.endswith("/docs/AGENT_CONTROL.md") for m in members)
    assert any(m.endswith("/DocsforAgents/README.md") for m in members)
    assert any(m.endswith("/scripts/lint_cleanroom_invariants.py") for m in members)
    assert not any(
        "/execution_kernel/" in m or "/orchestrator/" in m or "/observability/" in m or "/wiki/" in m or m.endswith("/SOURCE_MANIFEST.json")
        for m in members
    )

    link_re = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")
    for md_path in (
        repo_root / "README.md",
        repo_root / "README.zh-CN.md",
        repo_root / "DocsforAgents" / "README.md",
    ):
        stripped = re.sub(r"```.*?```", "", md_path.read_text(encoding="utf-8"), flags=re.S)
        stripped = re.sub(r"`[^`]+`", "", stripped)
        for target in link_re.findall(stripped):
            if target.startswith(("http://", "https://", "#")):
                continue
            resolved = (md_path.parent / target.split("#", 1)[0]).resolve()
            assert resolved.exists(), f"broken markdown link {target!r} in {md_path}"
