"""Wave 3 tests: DX entry points, side-effect-free preflight, ACL sugar, MCP defaults, and CLI."""
from __future__ import annotations

import argparse
from contextlib import redirect_stderr, redirect_stdout
import importlib.util
import inspect
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
import stat
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import ProxyHandler, Request, build_opener

import dispatcher_sdk.agents as agents_pkg
from dispatcher_sdk.agents import (
    AgentApp,
    AgentConfigurationError,
    AgentExecutionError,
    AgentRun,
    AgentSpec,
    ApplicationSpec,
    DiagnosticItem,
    OpenCodeAdapter,
    PreflightError,
    RuntimeResult,
    run_preflight,
    upgrade_agent_store,
)
from dispatcher_sdk.agents._host_lock import acquire_host_lock
from dispatcher_sdk.agents.application import AgentExecutionError as AppExecutionError
from dispatcher_sdk.agents.cli import _execute_doctor, _execute_run, main as cli_main
from dispatcher_sdk.agents.host import AgentServer
from dispatcher_sdk.agents.opencode import OpenCodeAdapter as DirectOpenCodeAdapter

_HAS_YAML = importlib.util.find_spec("yaml") is not None


_LOOPBACK_OPENER = build_opener(ProxyHandler({}))


def _call_mcp_tool(context, tool_name: str, **arguments):
    req = Request(
        context.tool_endpoint + "/call",
        data=json.dumps({"name": tool_name, "arguments": arguments}).encode("utf-8"),
        headers={
            "Authorization": "Bearer " + context.tool_token,
            "Content-Type": "application/json",
            "Connection": "close",
        },
    )
    with _LOOPBACK_OPENER.open(req, timeout=45 if os.name == "nt" else 20) as response:
        return json.load(response)


def _require_loopback(testcase: unittest.TestCase) -> None:
    try:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
    except OSError as exc:
        testcase.skipTest(f"loopback unavailable: {exc}")


class _EchoAdapter:
    def __init__(self, *, fail: bool = False, delay: float = 0.0, gate: threading.Event | None = None, entered: threading.Event | None = None):
        self.fail = fail
        self.delay = delay
        self.gate = gate
        self.entered = entered
        self.calls: list[tuple[str, object]] = []

    def execute(self, request, context):
        self.calls.append((request.agent, request.input))
        context.bind_session("synthetic:" + request.invocation_id)
        context.charge_turn()
        if self.entered is not None:
            self.entered.set()
        if self.gate is not None:
            deadline = time.monotonic() + 15.0
            while not self.gate.is_set() and not context.cancelled() and time.monotonic() < deadline:
                self.gate.wait(0.05)
        if self.delay > 0:
            deadline = time.monotonic() + self.delay
            while not context.cancelled() and time.monotonic() < deadline:
                time.sleep(0.02)
        if self.fail:
            raise RuntimeError("synthetic adapter failure")
        return RuntimeResult(f"{request.agent}:{request.input}", "synthetic:" + request.invocation_id)


class Wave3ExportsAndPreflightTests(unittest.TestCase):
    def test_top_level_exports(self):
        self.assertIs(AgentExecutionError, AppExecutionError)
        self.assertIs(OpenCodeAdapter, DirectOpenCodeAdapter)
        self.assertTrue(issubclass(PreflightError, AgentConfigurationError))
        for symbol in (
            "AgentExecutionError",
            "OpenCodeAdapter",
            "PreflightError",
            "DiagnosticItem",
            "run_preflight",
            "upgrade_agent_store",
        ):
            self.assertIn(symbol, agents_pkg.__all__)
            self.assertTrue(hasattr(agents_pkg, symbol))

    def test_preflight_is_side_effect_free_and_collects_all_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_dir = root / "project"
            base_dir.mkdir()
            (base_dir / ".git").mkdir()
            state_dir = base_dir / ".dispatcher-state"

            spec = ApplicationSpec(
                {
                    "planner": {"prompt": "missing_prompt.md"},
                    "worker": {"soul": "../escape.md", "runtime": {"model": "openai/gpt-4o"}},
                }
            )
            with patch("dispatcher_sdk.agents.preflight.shutil.which", return_value=None):
                diagnostics = run_preflight(
                    spec,
                    state_dir=state_dir,
                    base_dir=base_dir,
                    env={},
                )

            codes = [item.code for item in diagnostics]
            self.assertIn("CFG_MODEL_MISSING", codes)
            self.assertIn("CFG_PROMPT_FILE_MISSING", codes)
            # Both missing prompt AND escaped soul are reported (not early-exit).
            self.assertEqual(codes.count("CFG_PROMPT_FILE_MISSING"), 2)
            self.assertIn("ENV_BINARY_MISSING", codes)
            self.assertIn("ENV_CREDENTIAL_MISSING", codes)

            # Side-effect-free guarantee: nothing created on disk.
            self.assertFalse(state_dir.exists())
            self.assertFalse((base_dir / ".gitignore").exists())

            err = PreflightError(diagnostics)
            text = str(err)
            self.assertIn("error[CFG_MODEL_MISSING]:", text)
            self.assertIn("--> ", text)
            self.assertIn("= help:", text)
            self.assertEqual(len(err.errors), len(diagnostics))
            self.assertIsInstance(diagnostics[0].to_dict(), dict)

    def test_preflight_credentials_base_url_local_and_provider_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "state"
            spec_openai = ApplicationSpec({"a": {"runtime": {"model": "openai/gpt-4o"}}})
            spec_anthropic = ApplicationSpec({"a": {"runtime": {"model": "anthropic/claude-sonnet-4"}}})
            spec_local = ApplicationSpec({"a": {"runtime": {"model": "local/llama3"}}})

            with patch("dispatcher_sdk.agents.preflight.shutil.which", return_value="/usr/bin/opencode"):
                # Missing both API key and base URL -> error.
                d_missing = run_preflight(spec_openai, state_dir=state_dir, env={})
                self.assertEqual([d.code for d in d_missing], ["ENV_CREDENTIAL_MISSING"])

                # Custom OPENAI_BASE_URL satisfies credential check.
                d_openai_url = run_preflight(
                    spec_openai, state_dir=state_dir, env={"OPENAI_BASE_URL": "http://127.0.0.1:8000/v1"}
                )
                self.assertEqual(d_openai_url, [])

                # Custom ANTHROPIC_BASE_URL satisfies credential check.
                d_anth_url = run_preflight(
                    spec_anthropic, state_dir=state_dir, env={"ANTHROPIC_BASE_URL": "http://127.0.0.1:9000"}
                )
                self.assertEqual(d_anth_url, [])

                # Local provider requires no credentials.
                d_local = run_preflight(spec_local, state_dir=state_dir, env={})
                self.assertEqual(d_local, [])

                # OpenCodeAdapter provider_config satisfies credential check.
                adapter = OpenCodeAdapter(
                    provider_config={"provider": {"openai": {"options": {"apiKey": "sk-test"}}}}
                )
                d_cfg = run_preflight(spec_openai, state_dir=state_dir, adapter=adapter, env={})
                self.assertEqual(d_cfg, [])

                # Unsupported platform check (pin Path to host concrete type while patching os.name).
                native_path = type(Path())
                base_dir_path = Path(tmp)
                with (
                    patch("dispatcher_sdk.agents.preflight.os.name", "java"),
                    patch("dispatcher_sdk.agents.preflight.Path", native_path),
                ):
                    d_plat = run_preflight(
                        spec_local,
                        state_dir=state_dir,
                        base_dir=base_dir_path,
                        check_state_dir=False,
                        env={},
                    )
                self.assertIn("ENV_PLATFORM_UNSUPPORTED", [d.code for d in d_plat])

    def test_preflight_state_dir_unwritable_and_locked(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            spec = ApplicationSpec({"a": {"runtime": {"model": "local/test"}}})

            # 1. Symlink state_dir (skip symlink assertion only when OS privileges disallow creation).
            real_dir = root / "real"
            real_dir.mkdir(mode=0o700)
            link_dir = root / "link"
            try:
                link_dir.symlink_to(real_dir, target_is_directory=True)
            except (OSError, NotImplementedError):
                pass
            else:
                d_link = run_preflight(spec, state_dir=link_dir, check_env=False)
                self.assertEqual([d.code for d in d_link], ["ENV_STATE_DIR_UNWRITABLE"])

            # 2. Regular file state_dir.
            file_path = root / "not_a_dir"
            file_path.write_text("x", encoding="utf-8")
            d_file = run_preflight(spec, state_dir=file_path, check_env=False)
            self.assertEqual([d.code for d in d_file], ["ENV_STATE_DIR_UNWRITABLE"])

            # 3. Group/world-writable directory (0o777).
            if os.name != "nt":
                bad_perm = root / "world_writable"
                bad_perm.mkdir()
                os.chmod(bad_perm, 0o777)
                d_perm = run_preflight(spec, state_dir=bad_perm, check_env=False)
                self.assertEqual([d.code for d in d_perm], ["ENV_STATE_DIR_UNWRITABLE"])

            # 4. Unwritable parent (mocked os.access so root tests it deterministically).
            missing_child = root / "nonexistent" / "state"
            with patch("dispatcher_sdk.agents.preflight.os.access", return_value=False):
                d_parent = run_preflight(spec, state_dir=missing_child, check_env=False)
                self.assertEqual([d.code for d in d_parent], ["ENV_STATE_DIR_UNWRITABLE"])

            # 5. Live host lock probe without creating host.lock beforehand.
            lock_dir = root / "locked_state"
            lock_dir.mkdir(mode=0o700)
            os.chmod(lock_dir, 0o700)
            self.assertEqual(run_preflight(spec, state_dir=lock_dir, check_env=False), [])
            self.assertFalse((lock_dir / "host.lock").exists())

            fd = acquire_host_lock(lock_dir)
            try:
                d_locked = run_preflight(spec, state_dir=lock_dir, check_env=False)
                self.assertEqual([d.code for d in d_locked], ["ENV_STATE_DIR_LOCKED"])
            finally:
                os.close(fd)
            self.assertEqual(run_preflight(spec, state_dir=lock_dir, check_env=False), [])

    def test_preflight_default_on_off_and_app_preflight_method(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # AgentApp() with no spec/model runs preflight by default and touches nothing.
            missing_sd = root / "never-created"
            with self.assertRaises(PreflightError) as ctx:
                AgentApp(state_dir=missing_sd, adapter=_EchoAdapter())
            self.assertIn("CFG_MODEL_MISSING", [d.code for d in ctx.exception.diagnostics])
            self.assertFalse(missing_sd.exists())

            # AgentApp(spec, ...) defaults preflight=False for backward compatibility.
            spec_no_model = ApplicationSpec({"worker": {}})
            sd_compat = root / "compat"
            with AgentApp(spec_no_model, state_dir=sd_compat, adapter=_EchoAdapter()) as app:
                # Explicit app.preflight(raise_on_error=False) does NOT self-report lock error.
                diags = app.preflight(raise_on_error=False)
                codes = [d.code for d in diags]
                self.assertIn("CFG_MODEL_MISSING", codes)
                self.assertNotIn("ENV_STATE_DIR_LOCKED", codes)
                with self.assertRaises(PreflightError):
                    app.preflight()

    @unittest.skipUnless(_HAS_YAML, "optional PyYAML not installed")
    def test_preflight_default_on_for_from_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # AgentApp.from_file runs preflight by default before touching disk.
            bad_yaml = root / "bad.yaml"
            bad_yaml.write_text("schema_version: 1\nagents:\n  worker: {}\n", encoding="utf-8")
            sd_file_fail = root / "file-fail"
            with self.assertRaises(PreflightError):
                AgentApp.from_file(bad_yaml, state_dir=sd_file_fail, adapter=_EchoAdapter())
            self.assertFalse(sd_file_fail.exists())


class Wave3PolymorphicAppAndAclSugarTests(unittest.TestCase):
    def test_polymorphic_agent_app_run_once_single_role_invoke_and_gitignore(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = root / "repo"
            repo.mkdir()
            (repo / ".git").mkdir()

            # 1. Default ./.dispatcher-state inside git repo + .gitignore idempotence + run_once + run(run_id).
            self.assertEqual(inspect.signature(AgentApp.run_once).parameters["timeout"].default, 120.0)
            old_cwd = os.getcwd()
            os.chdir(repo)
            try:
                adapter = _EchoAdapter()
                with AgentApp(model="local/test", adapter=adapter) as app:
                    self.assertTrue((repo / ".dispatcher-state").is_dir())
                    if os.name != "nt":
                        self.assertEqual(stat.S_IMODE((repo / ".dispatcher-state").stat().st_mode), 0o700)
                    gi = (repo / ".gitignore").read_text(encoding="utf-8")
                    self.assertIn(".dispatcher-state/", gi)

                    out = app.run_once("hello world")
                    self.assertEqual(out, "agent:hello world")

                    calls_before = len(adapter.calls)
                    for bad_timeout in (0, -1, float("nan"), float("inf"), True):
                        with self.assertRaises(ValueError):
                            app.run_once("should not run", timeout=bad_timeout)  # type: ignore[arg-type]
                    self.assertEqual(len(adapter.calls), calls_before)

                    inv = app.invoke("second prompt", request_id="req-2")
                    self.assertEqual(inv.wait(15), "agent:second prompt")
                    # AgentApp.run(run_id) remains untouched.
                    run_handle = app.run(inv.run.run_id)
                    self.assertIsInstance(run_handle, AgentRun)
                    self.assertEqual(run_handle.run_id, inv.run.run_id)

                # Reopening must not duplicate .gitignore line.
                with AgentApp(model="local/test", adapter=adapter):
                    pass
                lines = [ln.strip() for ln in (repo / ".gitignore").read_text(encoding="utf-8").splitlines() if ln.strip()]
                self.assertEqual(lines.count(".dispatcher-state/"), 1)

                # Symlink .gitignore must never be followed or mutated.
                sym_repo = root / "sym_repo"
                sym_repo.mkdir()
                (sym_repo / ".git").mkdir()
                outside_target = root / "outside_gitignore.txt"
                outside_target.write_text("KEEP\n", encoding="utf-8")
                try:
                    (sym_repo / ".gitignore").symlink_to(outside_target)
                except (OSError, NotImplementedError):
                    pass
                else:
                    os.chdir(sym_repo)
                    with AgentApp(model="local/test", adapter=_EchoAdapter()):
                        pass
                    self.assertEqual(outside_target.read_text(encoding="utf-8"), "KEEP\n")
            finally:
                os.chdir(old_cwd)

            # 2. Sequence of str / AgentSpec and mappings.
            with AgentApp(["planner", "worker"], model="local/test", state_dir=root / "s_seq", adapter=_EchoAdapter()) as app:
                self.assertEqual(app.run_once("planner", "p1", timeout=15), "planner:p1")
                with self.assertRaises(AgentConfigurationError):
                    app.invoke()

            with AgentApp(
                [AgentSpec("planner", can_invoke=["worker"]), "worker"],
                model="local/test",
                state_dir=root / "s_specs",
                adapter=_EchoAdapter(),
            ) as app:
                self.assertIn("planner", app.spec.agent("worker").to_dict()["access"]["invoke"])

            with AgentApp({"worker": {}}, model="local/test", state_dir=root / "s_map", adapter=_EchoAdapter()) as app:
                self.assertEqual(app.run_once("hi", timeout=15), "worker:hi")

            with AgentApp(
                {"schema_version": 1, "defaults": {}, "agents": {"worker": {}}},
                model="local/test",
                state_dir=root / "s_full",
                adapter=_EchoAdapter(),
            ) as app:
                self.assertEqual(app.run_once("hi2", timeout=15), "worker:hi2")

            # 3. Single-role invoke("worker") backward compatibility without YAML.
            prompt_dir = root / "prompts"
            prompt_dir.mkdir()
            (prompt_dir / "worker.md").write_text("Follow the system instructions.", encoding="utf-8")
            echo = _EchoAdapter()
            with AgentApp(
                {"worker": {"prompt": "worker.md"}},
                model="local/test",
                base_dir=prompt_dir,
                state_dir=root / "s_single_role",
                adapter=echo,
            ) as app:
                # Role name with no input -> invokes role "worker" with input=None.
                self.assertEqual(app.run_once("worker", timeout=15), "worker:None")
                # Prompt string not matching role name -> shorthand input to "worker".
                self.assertEqual(app.run_once("actual prompt text", timeout=15), "worker:actual prompt text")

            # 4. Invalid spec inputs.
            with self.assertRaises(AgentConfigurationError):
                AgentApp([], model="local/test", state_dir=root / "bad1", adapter=_EchoAdapter())
            with self.assertRaises(AgentConfigurationError):
                AgentApp(["a", "a"], model="local/test", state_dir=root / "bad2", adapter=_EchoAdapter())
            with self.assertRaises(AgentConfigurationError):
                AgentApp(model="", state_dir=root / "bad3", adapter=_EchoAdapter())
            with self.assertRaises(TypeError):
                AgentApp(123, state_dir=root / "bad4", adapter=_EchoAdapter())  # type: ignore[arg-type]

    @unittest.skipUnless(_HAS_YAML, "optional PyYAML not installed")
    def test_from_file_relative_prompt_and_single_role_shorthand(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prompt_dir = root / "prompts"
            prompt_dir.mkdir()
            (prompt_dir / "worker.md").write_text("Follow the system instructions.", encoding="utf-8")
            yaml_path = prompt_dir / "agents.yaml"
            yaml_path.write_text(
                "schema_version: 1\n"
                "defaults:\n"
                "  runtime:\n"
                "    model: local/test\n"
                "agents:\n"
                "  worker:\n"
                "    prompt: worker.md\n",
                encoding="utf-8",
            )
            echo = _EchoAdapter()
            with AgentApp.from_file(yaml_path, state_dir=root / "s_yaml", adapter=echo) as app:
                # Role name with no input -> invokes role "worker" with input=None.
                self.assertEqual(app.run_once("worker", timeout=15), "worker:None")
                # Prompt string not matching role name -> shorthand input to "worker".
                self.assertEqual(app.run_once("actual prompt text", timeout=15), "worker:actual prompt text")

    def test_acl_sugar_compilation_and_schema1_purity(self):
        # Default-deny remains intact.
        plain = ApplicationSpec({"planner": {}, "worker": {}})
        self.assertEqual(plain.agent("worker").to_dict()["access"]["invoke"], [])
        self.assertEqual(plain.agent("worker").to_dict()["access"]["send"], [])

        # Caller-side sugar compiles into targets and is stripped from to_dict().
        spec = ApplicationSpec(
            {
                "planner": AgentSpec("planner", can_invoke=["worker"], can_send=["*"]),
                "worker": {
                    "supervision": {
                        "enabled": True,
                        "interval_seconds": 5,
                        "metrics": ["model_turns"],
                        "diagnostic_agent": "diag",
                        "actions": ["diagnose"],
                    },
                    "can_send": ["diag"],
                },
                "diag": {},
            }
        )
        doc = spec.to_dict()
        self.assertEqual(doc["schema_version"], 1)
        for cfg in (doc["defaults"], *doc["agents"].values()):
            self.assertNotIn("can_invoke", cfg)
            self.assertNotIn("can_send", cfg)
        self.assertEqual(doc["agents"]["worker"]["access"]["invoke"], ["planner"])
        self.assertIn("planner", doc["agents"]["worker"]["access"]["send"])
        self.assertIn("planner", doc["agents"]["diag"]["access"]["send"])
        self.assertIn("worker", doc["agents"]["diag"]["access"]["send"])
        # Wildcard '*' does not self-grant planner unless explicitly requested.
        self.assertNotIn("planner", doc["agents"]["planner"]["access"]["send"])
        # Round-trip through ApplicationSpec.from_mapping succeeds cleanly (schema-1 pure).
        self.assertEqual(ApplicationSpec.from_mapping(doc).to_dict(), doc)

        # Invalid sugar rejected cleanly.
        with self.assertRaises(AgentConfigurationError):
            ApplicationSpec({"planner": AgentSpec("planner", can_invoke=["nonexistent"])})
        with self.assertRaises(AgentConfigurationError):
            AgentSpec("planner", can_invoke="worker")
        with self.assertRaises(AgentConfigurationError):
            AgentSpec("planner", can_send=[""])

        # with_internal_calls injects '*' into every role's invoke and send.
        internal = plain.with_internal_calls().to_dict()
        for role_cfg in internal["agents"].values():
            self.assertIn("*", role_cfg["access"]["invoke"])
            self.assertIn("*", role_cfg["access"]["send"])


class Wave3McpCoordinationTests(unittest.TestCase):
    def test_allow_internal_calls_optional_request_id_and_timeout_slice(self):
        _require_loopback(self)
        child_calls: list[str] = []
        slow_gate = threading.Event()
        observed: dict[str, object] = {}

        class CoordinatorAdapter:
            def execute(self, request, context):
                context.bind_session("synthetic:" + request.invocation_id)
                context.charge_turn()
                if request.agent == "planner":
                    # 1. agent_call without request_id -> deterministic auto:<hash> replay.
                    first = _call_mcp_tool(context, "agent_call", agent="worker", input="alpha")
                    second = _call_mcp_tool(context, "agent_call", agent="worker", input="alpha")
                    third = _call_mcp_tool(context, "agent_call", agent="worker", input="beta")
                    # 2. agent_send without request_id -> deterministic replay.
                    send1 = _call_mcp_tool(context, "agent_send", agent="worker", input="gamma")
                    send2 = _call_mcp_tool(context, "agent_send", agent="worker", input="gamma")
                    # 3. agent_call with short timeout_seconds slice bounds total wait + child deadline.
                    t0 = time.monotonic()
                    timed = _call_mcp_tool(
                        context,
                        "agent_call",
                        agent="worker",
                        input="slow",
                        request_id="slow-req",
                        timeout_seconds=0.8,
                    )
                    timed_elapsed = time.monotonic() - t0
                    # 4. Invalid timeout_seconds -> agent_arguments_invalid.
                    bad_to = _call_mcp_tool(
                        context,
                        "agent_call",
                        agent="worker",
                        input="x",
                        timeout_seconds=0,
                    )
                    observed.update(
                        first=first,
                        second=second,
                        third=third,
                        send1=send1,
                        send2=send2,
                        timed=timed,
                        timed_elapsed=timed_elapsed,
                        bad_to=bad_to,
                    )
                    return RuntimeResult("DONE", "synthetic:" + request.invocation_id)
                child_calls.append(str(request.input))
                if request.input == "slow":
                    # Ignore cancellation briefly so the caller's wait slice expires while child is still unwinding.
                    slow_gate.wait(25.0 if os.name == "nt" else 10.0)
                return RuntimeResult(f"w:{request.input}", "synthetic:" + request.invocation_id)

        spec = ApplicationSpec(
            {
                "planner": {"trigger": {"mode": "call"}},
                "worker": {"trigger": {"mode": "call"}},
            },
            defaults={
                "runtime": {"model": "local/test"},
                "budget": {"seconds": 90 if os.name == "nt" else 45},
            },
        )
        with tempfile.TemporaryDirectory() as tmp:
            # allow_internal_calls=True enables planner -> worker without manual access lists.
            with AgentApp(
                spec,
                state_dir=Path(tmp) / "state",
                adapter=CoordinatorAdapter(),
                allow_internal_calls=True,
            ) as app:
                try:
                    out = app.run_once("planner", "go", timeout=75 if os.name == "nt" else 30)
                    self.assertEqual(out, "DONE")
                    self.assertFalse(observed["send1"].get("isError"), observed["send1"])
                    gamma_id = json.loads(observed["send1"]["content"][0]["text"])["invocation_id"]
                    # Release slow child first so worker's problem-session slot is free for async gamma.
                    slow_gate.set()
                    self.assertEqual(
                        app.invocation(gamma_id).wait(timeout=30 if os.name == "nt" else 15),
                        "w:gamma",
                    )
                finally:
                    slow_gate.set()

        self.assertFalse(observed["first"].get("isError"), observed["first"])
        self.assertEqual(observed["first"], observed["second"])
        self.assertNotEqual(observed["first"], observed["third"])
        self.assertEqual(observed["send1"], observed["send2"])
        self.assertEqual(child_calls.count("alpha"), 1)
        self.assertEqual(child_calls.count("beta"), 1)
        self.assertEqual(child_calls.count("gamma"), 1)
        self.assertLess(observed["timed_elapsed"], 20.0 if os.name == "nt" else 5.0)
        timed_str = json.dumps(observed["timed"])
        if observed["timed"].get("isError"):
            self.assertIn("agent_wait_timeout", timed_str)
        else:
            body = json.loads(observed["timed"]["content"][0]["text"])
            self.assertIn(body["status"], {"failed", "cancelled", "recovery_required"})
        self.assertTrue(observed["bad_to"].get("isError"))
        self.assertIn("agent_arguments_invalid", json.dumps(observed["bad_to"]))


class Wave3CliTests(unittest.TestCase):
    def _run_args(self, **overrides) -> argparse.Namespace:
        defaults = {
            "prompt": "hello",
            "file": None,
            "agent": None,
            "model": "local/test",
            "state_dir": "./.dispatcher-state",
            "ephemeral": True,
            "timeout": 15.0,
            "request_id": None,
            "json": False,
            "no_preflight": False,
            "opencode": "opencode",
            "allow_internal_calls": False,
        }
        defaults.update(overrides)
        return argparse.Namespace(**defaults)

    def test_cli_doctor_model_without_yaml(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "state-never-created"
            out, err = io.StringIO(), io.StringIO()
            with patch("dispatcher_sdk.agents.preflight.shutil.which", return_value=None):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["doctor", "-m", "openai/gpt-4o", "--state-dir", str(state_dir), "--json"])
            self.assertEqual(rc, 2)
            payload = json.loads(out.getvalue())
            self.assertFalse(payload["ok"])
            self.assertIn("ENV_BINARY_MISSING", [d["code"] for d in payload["diagnostics"]])
            self.assertFalse(state_dir.exists())

    @unittest.skipUnless(_HAS_YAML, "optional PyYAML not installed")
    def test_cli_doctor_and_validate(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_dir = root / "state-never-created"
            prompt_file = root / "prompt.md"
            prompt_file.write_text("Be concise.", encoding="utf-8")

            good_yaml = root / "good.yaml"
            good_yaml.write_text(
                "schema_version: 1\n"
                "defaults:\n"
                "  runtime:\n"
                "    model: local/test\n"
                "agents:\n"
                "  worker:\n"
                "    prompt: prompt.md\n",
                encoding="utf-8",
            )
            bad_yaml = root / "bad.yaml"
            bad_yaml.write_text(
                "schema_version: 1\n"
                "agents:\n"
                "  worker:\n"
                "    prompt: missing.md\n",
                encoding="utf-8",
            )

            # validate catches missing model + missing prompt file (exit 2).
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = cli_main(["validate", str(bad_yaml)])
            self.assertEqual(rc, 2)
            self.assertIn("CFG_MODEL_MISSING", err.getvalue())
            self.assertIn("CFG_PROMPT_FILE_MISSING", err.getvalue())

            # validate passes on valid YAML without --env.
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = cli_main(["validate", str(good_yaml)])
            self.assertEqual(rc, 0)
            self.assertIn("Valid schema 1", out.getvalue())

            # validate --env catches missing opencode binary (exit 2).
            out, err = io.StringIO(), io.StringIO()
            with patch("dispatcher_sdk.agents.preflight.shutil.which", return_value=None):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["validate", str(good_yaml), "--env", "--state-dir", str(state_dir)])
            self.assertEqual(rc, 2)
            self.assertIn("ENV_BINARY_MISSING", err.getvalue())
            self.assertFalse(state_dir.exists())

            # doctor --json pass & fail, side-effect-free.
            out, err = io.StringIO(), io.StringIO()
            with patch("dispatcher_sdk.agents.preflight.shutil.which", return_value="/usr/bin/opencode"):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["doctor", "-f", str(good_yaml), "--state-dir", str(state_dir), "--json"])
            self.assertEqual(rc, 0)
            payload = json.loads(out.getvalue())
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["diagnostics"], [])
            self.assertFalse(state_dir.exists())

    def test_cli_run_exit_codes_stdin_ephemeral_and_cancel_before_close(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_dir = root / "run-state"

            # 1. Exit 0 plain text & --json & --ephemeral cleanup.
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = _execute_run(self._run_args(prompt="hi", json=False, ephemeral=True), adapter=_EchoAdapter())
            self.assertEqual(rc, 0)
            self.assertEqual(out.getvalue().strip(), "agent:hi")

            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = _execute_run(
                    self._run_args(prompt="hi-json", json=True, ephemeral=False, state_dir=str(state_dir), request_id="r1"),
                    adapter=_EchoAdapter(),
                )
            self.assertEqual(rc, 0)
            data = json.loads(out.getvalue())
            self.assertTrue(data["ok"])
            self.assertEqual(data["output"], "agent:hi-json")
            self.assertEqual(data["agent"], "agent")

            # 2. Stdin fallback when prompt omitted.
            fake_stdin = io.StringIO("from stdin")
            fake_stdin.isatty = lambda: False  # type: ignore[method-assign]
            out, err = io.StringIO(), io.StringIO()
            with patch("dispatcher_sdk.agents.cli.sys.stdin", fake_stdin):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = _execute_run(self._run_args(prompt=None, ephemeral=True), adapter=_EchoAdapter())
            self.assertEqual(rc, 0)
            self.assertEqual(out.getvalue().strip(), "agent:from stdin")

            # 3. Exit 2: preflight failure (no state_dir created), invalid timeout, multi-agent without --agent.
            never_dir = root / "never-state"
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = _execute_run(
                    self._run_args(model=None, state_dir=str(never_dir), ephemeral=False, json=True),
                    adapter=_EchoAdapter(),
                )
            self.assertEqual(rc, 2)
            self.assertEqual(json.loads(out.getvalue())["code"], "PREFLIGHT_FAILED")
            self.assertFalse(never_dir.exists())

            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = _execute_run(self._run_args(timeout=0), adapter=_EchoAdapter())
            self.assertEqual(rc, 2)

            # 4. Exit 3: AgentExecutionError.
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = _execute_run(self._run_args(json=True), adapter=_EchoAdapter(fail=True))
            self.assertEqual(rc, 3)
            self.assertEqual(json.loads(out.getvalue())["code"], "EXECUTION_FAILED")

            # 5. Exit 4: TimeoutError cancels invocation BEFORE app.close().
            events: list[str] = []
            orig_close = AgentApp.close
            orig_cancel = agents_pkg.Invocation.cancel
            orig_wait = agents_pkg.Invocation.wait

            def tracked_cancel(inv_self):
                events.append("cancel")
                return orig_cancel(inv_self)

            def tracked_close(app_self, *a, **kw):
                events.append("close")
                return orig_close(app_self, *a, **kw)

            gate = threading.Event()
            entered = threading.Event()

            def wait_after_entry(inv_self, timeout=None):
                entered.wait(5.0)
                return orig_wait(inv_self, timeout=0.1)

            out, err = io.StringIO(), io.StringIO()
            with patch.object(agents_pkg.Invocation, "wait", wait_after_entry), patch.object(
                agents_pkg.Invocation, "cancel", tracked_cancel
            ), patch.object(AgentApp, "close", tracked_close):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = _execute_run(
                        self._run_args(timeout=0.5, json=True),
                        adapter=_EchoAdapter(gate=gate, entered=entered),
                    )
                gate.set()
            self.assertEqual(rc, 4)
            self.assertEqual(err.getvalue(), "")
            self.assertEqual(json.loads(out.getvalue())["code"], "TIMEOUT")
            self.assertIn("cancel", events)
            self.assertIn("close", events)
            self.assertLess(events.index("cancel"), events.index("close"))

            # 6. Exit 130: KeyboardInterrupt cancels invocation BEFORE app.close().
            events.clear()
            gate2 = threading.Event()
            entered2 = threading.Event()

            def interrupt_wait(inv_self, timeout=None):
                entered2.wait(5.0)
                raise KeyboardInterrupt()

            out, err = io.StringIO(), io.StringIO()
            with patch.object(agents_pkg.Invocation, "wait", interrupt_wait), patch.object(
                agents_pkg.Invocation, "cancel", tracked_cancel
            ), patch.object(AgentApp, "close", tracked_close):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = _execute_run(
                        self._run_args(json=True),
                        adapter=_EchoAdapter(gate=gate2, entered=entered2),
                    )
                gate2.set()
            self.assertEqual(rc, 130)
            self.assertEqual(err.getvalue(), "")
            self.assertEqual(json.loads(out.getvalue())["code"], "INTERRUPTED")
            self.assertIn("cancel", events)
            self.assertIn("close", events)
            self.assertLess(events.index("cancel"), events.index("close"))

    @unittest.skipUnless(_HAS_YAML, "optional PyYAML not installed")
    def test_cli_run_multi_agent_yaml_requires_agent_flag(self):
        with tempfile.TemporaryDirectory() as tmp:
            multi_yaml = Path(tmp) / "multi.yaml"
            multi_yaml.write_text(
                "schema_version: 1\ndefaults:\n  runtime:\n    model: local/test\nagents:\n  a: {}\n  b: {}\n",
                encoding="utf-8",
            )
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = _execute_run(
                    self._run_args(file=str(multi_yaml), agent=None, model=None, json=True),
                    adapter=_EchoAdapter(),
                )
            self.assertEqual(rc, 2)
            self.assertEqual(json.loads(out.getvalue())["code"], "AGENT_REQUIRED")

    def test_cli_status_invocation_id_cancel_and_upgrade_agent_store(self):
        _require_loopback(self)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_dir = root / "host-state"
            gate = threading.Event()
            entered = threading.Event()
            spec = ApplicationSpec(
                {"worker": {"trigger": {"mode": "call"}}},
                defaults={"runtime": {"model": "local/test"}, "budget": {"seconds": 30}},
            )
            server = AgentServer(spec, state_dir=state_dir, adapter=_EchoAdapter(gate=gate, entered=entered))
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                inv = server.app.invoke("worker", "hold", request_id="cli-hold")
                self.assertTrue(entered.wait(10))

                # status --invocation-id
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["status", "--state-dir", str(state_dir), "--invocation-id", inv.invocation_id])
                self.assertEqual(rc, 0)
                st = json.loads(out.getvalue())
                self.assertEqual(st["invocation_id"], inv.invocation_id)

                # cancel --invocation-id
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(["cancel", "--state-dir", str(state_dir), "--invocation-id", inv.invocation_id])
                self.assertEqual(rc, 0)
                cancel_res = json.loads(out.getvalue())
                self.assertEqual(cancel_res["invocation_id"], inv.invocation_id)
            finally:
                gate.set()
                server.request_stop(mode="cancel", timeout=5)
                thread.join(timeout=15)
                server.close()

            # upgrade-agent-store CLI from v1 -> v2 on stopped host state.
            control_db = state_dir / "control.sqlite3"
            conn = sqlite3.connect(control_db)
            try:
                conn.execute("UPDATE agent_schema SET version=1")
                for idx in (
                    "agent_requests_state",
                    "agent_requests_agent_created",
                    "agent_requests_created",
                    "agent_nodes_run",
                    "agent_nodes_state",
                    "agent_nodes_agent_created",
                    "agent_nodes_created",
                    "agent_node_meta_parent",
                    "agent_plans_closed",
                    "agent_groups_run",
                    "agent_diagnostics_invocation_created",
                ):
                    conn.execute(f"DROP INDEX IF EXISTS {idx}")
                conn.commit()
            finally:
                conn.close()

            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = cli_main(["upgrade-agent-store", "--state-dir", str(state_dir), "--from-version", "1"])
            self.assertEqual(rc, 0)
            upg = json.loads(out.getvalue())
            self.assertEqual(upg["from_version"], 1)
            self.assertEqual(upg["version"], 2)
            self.assertGreaterEqual(upg["indexes_created"], 11)

    def test_preflight_darwin_platform_opencode_executable_and_cli_json_config_error(self):
        spec = ApplicationSpec({"agent": {}}, defaults={"runtime": {"model": "local/test"}})

        # OpenCodeAdapter(executable=...) must be checked rather than falling back to 'opencode'.
        custom_adapter = OpenCodeAdapter(executable="/definitely/missing/opencode-custom")
        diags = run_preflight(spec, adapter=custom_adapter, check_state_dir=False)
        missing = [d for d in diags if d.code == "ENV_BINARY_MISSING"]
        self.assertEqual(len(missing), 1)
        self.assertIn("/definitely/missing/opencode-custom", missing[0].message)

        # Using an existing executable (sys.executable) passes binary check.
        ok_adapter = OpenCodeAdapter(executable=sys.executable)
        ok_diags = run_preflight(spec, adapter=ok_adapter, check_state_dir=False)
        self.assertEqual([d for d in ok_diags if d.code == "ENV_BINARY_MISSING"], [])

        # macOS ('darwin') is unsupported by native OpenCodeAdapter cleanup and must be flagged
        # regardless of whether this test runs on Linux or Windows.
        native_path = type(Path())
        with (
            patch("dispatcher_sdk.agents.preflight.os.name", "posix"),
            patch("dispatcher_sdk.agents.preflight.Path", native_path),
            patch.object(sys, "platform", "darwin"),
        ):
            mac_diags = run_preflight(spec, adapter=ok_adapter, check_state_dir=False)
        self.assertIn("ENV_PLATFORM_UNSUPPORTED", {d.code for d in mac_diags})

        # Invalid YAML with --json emits machine-readable JSON on stdout with exit code 2.
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "bad.yaml"
            bad.write_text("not: [valid: yaml", encoding="utf-8")
            for subcmd in (["run", "--json", "-f", str(bad), "hi"], ["doctor", "--json", "-f", str(bad)]):
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    rc = cli_main(subcmd)
                self.assertEqual(rc, 2)
                payload = json.loads(out.getvalue())
                self.assertFalse(payload["ok"])
                self.assertEqual(payload["code"], "CFG_INVALID")


if __name__ == "__main__":
    unittest.main()
