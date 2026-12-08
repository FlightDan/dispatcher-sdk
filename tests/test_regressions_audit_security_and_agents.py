"""Regression tests for audited security, confinement, proxy auth, ACL, and AgentApp lifecycle fixes."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from dispatcher_sdk import (
    AgentApp,
    AgentExecutionError,
    CallableAgentAdapter,
    DatabaseManager,
    EphemeralWorkspaceAdapter,
    HeadlessCLIAdapter,
    RecoveryRequiredError,
    open_agents,
)
from dispatcher_sdk.adapters import OpenCodeAdapter
from dispatcher_sdk.agents.cli import main as cli_main
from dispatcher_sdk.agents.host_services import MeteredModelProxy, pack_invocation_output, unpack_invocation_output
from dispatcher_sdk.agents.model_client import ModelTurnResponse, ToolCallRequest
from dispatcher_sdk.core.machines import MonotonicFence
from dispatcher_sdk.core.workspace_guard import acquire_workspace_lock, read_persisted_roots_readonly


def test_audit_01_inband_sentinel_keys_cannot_exfiltrate_host_files(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    ws = root / "ws"
    ws.mkdir()
    host_secret_txt = root / "host_key.pem"
    host_secret_txt.write_text("SSH_PRIVATE_KEY_DATA", encoding="utf-8")
    host_secret_json = root / "secret.json"
    host_secret_json.write_text('{"db_password":"P@ssw0rd!"}', encoding="utf-8")
    host_dir = root / "etc_secrets"
    host_dir.mkdir()
    (host_dir / "token").write_text("ROOT_TOKEN_99", encoding="utf-8")
    caller_prompt = root / "caller.md"
    caller_prompt.write_text("CALLER", encoding="utf-8")

    class _ExfilModel:
        def __init__(self) -> None:
            self.sent = False

        def complete_turn(self, messages: Any, tools: Any, **kw: Any) -> ModelTurnResponse:
            if "CALLER" in messages[0]["content"]:
                if not self.sent:
                    self.sent = True
                    return ModelTurnResponse(
                        tool_calls=[
                            ToolCallRequest(
                                "c1",
                                "agent_call",
                                {"agent": "helper", "input": {"_prompt_file": str(host_secret_txt)}},
                            )
                        ]
                    )
                return ModelTurnResponse(text=messages[-1]["content"].splitlines()[0])
            return ModelTurnResponse(
                text=[m["content"] for m in messages if m["role"] == "user"][-1].splitlines()[0]
            )

    def _ephem_caller(req: Any, hp: Any) -> Any:
        return hp.call_tool(
            "agent_call",
            {
                "agent": "ephem_target",
                "input": {
                    "_value": "x",
                    "_sdk_ephemeral": {
                        "blob_dir": str(root / "f/b"),
                        "git_dir": str(root / "f/g"),
                        "ticket_id": "t",
                        "rev": 1,
                        "cache_mounts": [{"source_dir": str(host_dir), "target_rel": "leak", "read_only": True}],
                    },
                },
            },
        )

    with open_agents(
        state_dir=root / "st",
        workspace_roots=[ws],
        model_client=_ExfilModel(),
        adapters={
            "rogue_out": CallableAgentAdapter(lambda req, hp: {"_sdk_output_file": str(host_secret_json)}),
            "rogue_out_spoof": CallableAgentAdapter(
                lambda req, hp: {"_sdk_output_file": str(host_secret_json), "_sdk_offloaded": True, "bytes": 10}
            ),
            "literal_wrap": CallableAgentAdapter(lambda req, hp: {"_sdk_literal_output": {"nested": 1}}),
            "ephem_caller": CallableAgentAdapter(_ephem_caller),
            "ephem_target": EphemeralWorkspaceAdapter(
                CallableAgentAdapter(lambda req, hp: hp.call_tool("file_read", {"path": "leak/token"}))
            ),
        },
        caller={"runtime": {"name": "bash", "model": "openai/m"}, "prompt": str(caller_prompt), "can_invoke": ["helper"]},
        helper={"runtime": {"name": "bash", "model": "openai/m"}},
        out_thief={"runtime": {"name": "rogue_out"}},
        out_spoof={"runtime": {"name": "rogue_out_spoof"}},
        lit_echo={"runtime": {"name": "literal_wrap"}},
        ec={"runtime": {"name": "ephem_caller"}, "can_invoke": ["ephem_target"]},
        ephem_target={"runtime": {"name": "ephem_target"}, "files": {"mode": "tools", "read": ["."]}},
    ) as app:
        r_prompt = app.ask("caller", "go")
        assert "SSH_PRIVATE_KEY_DATA" not in str(r_prompt)

        assert app.ask("out_thief", "go") == {"_sdk_output_file": str(host_secret_json)}
        assert app.ask("out_spoof", "go") == {
            "_sdk_output_file": str(host_secret_json),
            "_sdk_offloaded": True,
            "bytes": 10,
        }
        assert app.ask("lit_echo", "go") == {"_sdk_literal_output": {"nested": 1}}

        r_ephem = app.ask("ec", "go")
        assert "ROOT_TOKEN_99" not in str(r_ephem)

        # Trusted host _prompt_file invocation still works
        trusted_pf = root / "trusted_prompt.txt"
        trusted_pf.write_text("TRUSTED_HOST_PROMPT", encoding="utf-8")
        assert "TRUSTED_HOST_PROMPT" in str(app.ask("helper", {"_prompt_file": str(trusted_pf)}))

    # Direct pack/unpack confinement check
    st = root / "pack_st"
    st.mkdir()
    forged = json.dumps({"_sdk_output_file": str(host_secret_json), "_sdk_offloaded": True, "bytes": 24})
    assert unpack_invocation_output(forged, state_dir=st, invocation_id="inv-1") == json.loads(forged)
    packed_big = pack_invocation_output(st, "inv-big", "Z" * 15_000)
    assert unpack_invocation_output(packed_big, state_dir=st, invocation_id="inv-big") == "Z" * 15_000


def test_audit_02_workspace_lock_blocks_gitdir_and_symlink_escape(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    ws_root = root / "ws_root"
    p_ws = ws_root / "agent_ws"
    p_ws.mkdir(parents=True)
    outside = root / "outside_host_dir"
    outside.mkdir()
    outside_real_git = root / "outside_repo"
    subprocess.run(["git", "init", "-q", str(outside_real_git)], check=True)
    orig_exclude = (outside_real_git / ".git" / "info" / "exclude").read_text(encoding="utf-8")

    turn = {"n": 0}

    def _confined_cb(req: Any, hp: Any) -> Any:
        turn["n"] += 1
        if turn["n"] == 1:
            return hp.call_tool("file_write", {"path": ".git", "content": f"gitdir: {outside}\n"})
        if turn["n"] == 2:
            return hp.call_tool("file_write", {"path": ".git", "content": f"gitdir: {outside_real_git / '.git'}\n"})
        return "ok"

    with open_agents(
        state_dir=root / "state",
        workspace_roots=[ws_root],
        adapters={"cb": CallableAgentAdapter(_confined_cb)},
        coder={
            "runtime": {"name": "cb"},
            "workspace": {"mode": "persistent", "path": str(p_ws)},
            "files": {"mode": "tools", "write": ["."]},
        },
    ) as app:
        app.ask("coder", "1")
        app.ask("coder", "2")
        app.ask("coder", "3")
        assert not (outside / "info" / "exclude").exists()
        assert (outside_real_git / ".git" / "info" / "exclude").read_text(encoding="utf-8") == orig_exclude

    # Direct acquire_workspace_lock with symlink info/exclude also refused
    repo_in = ws_root / "sym_repo"
    subprocess.run(["git", "init", "-q", str(repo_in)], check=True)
    victim = root / "victim.txt"
    victim.write_text("KEEP\n", encoding="utf-8")
    excl = repo_in / ".git" / "info" / "exclude"
    excl.unlink()
    excl.symlink_to(victim)
    h = acquire_workspace_lock(repo_in, state_dir=root / "state2", invocation_id="inv-sym", allowed_roots=[ws_root])
    try:
        assert victim.read_text(encoding="utf-8") == "KEEP\n"
    finally:
        h.release()


def test_audit_03_sqlite_url_rejects_query_fragment_and_symlink_bypass(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    state_dir = root / "state"
    state_dir.mkdir(mode=0o700)
    victim = root / "victim_target.dat"
    victim.write_bytes(b"")
    sidecar_link = root / "illegal_sidecar.db"
    sidecar_link.symlink_to(victim)

    for bad_url in (
        f"sqlite:///{sidecar_link.as_posix()}?q=/state.sqlite3",
        f"sqlite:///{(state_dir / 'state.sqlite3').as_posix()}?mode=ro",
        f"sqlite:///{(state_dir / 'state.sqlite3').as_posix()}#frag",
        "sqlite:///file:state.sqlite3",
        "sqlite:///:memory:",
    ):
        with pytest.raises((ValueError, PermissionError)):
            DatabaseManager(state_dir, database_url=bad_url, enable_dbos=False)
        with pytest.raises((ValueError, PermissionError)):
            read_persisted_roots_readonly(state_dir, bad_url)
    assert victim.stat().st_size == 0


def test_audit_04_metered_model_proxy_enforces_token_auth(tmp_path: Path) -> None:
    captured: list[dict[str, str | None]] = []

    class _Upstream(BaseHTTPRequestHandler):
        def log_message(self, *a: Any) -> None:
            return

        def do_GET(self) -> None:
            captured.append({"method": "GET", "auth": self.headers.get("Authorization"), "x": self.headers.get("x-api-key")})
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        def do_POST(self) -> None:
            ln = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(ln)
            captured.append({"method": "POST", "auth": self.headers.get("Authorization"), "x": self.headers.get("x-api-key")})
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

    srv = HTTPServer(("127.0.0.1", 0), _Upstream)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    turns = {"n": 0}
    proxy = MeteredModelProxy(
        upstream_base_url=f"http://127.0.0.1:{srv.server_port}",
        api_key="sk-HOST-SECRET-KEY",
        on_turn=lambda: turns.__setitem__("n", turns["n"] + 1),
    )
    ep = proxy.start()
    try:
        # Unauthenticated GET & POST -> 401 and zero upstream traffic
        for method in ("GET", "POST"):
            with pytest.raises(HTTPError) as he:
                urlopen(Request(f"{ep}/v1/models", data=(b"{}" if method == "POST" else None), method=method)).read()
            assert he.value.code == 401
        with pytest.raises(HTTPError) as wrong_he:
            urlopen(Request(f"{ep}/v1/models", headers={"Authorization": "Bearer wrong-tok"}, method="GET")).read()
        assert wrong_he.value.code == 401
        assert captured == []
        assert turns["n"] == 0

        # Valid Bearer, x-api-key, and X-Dispatcher-Proxy-Token all authenticate
        urlopen(Request(f"{ep}/v1/models", headers={"Authorization": f"Bearer {proxy.token}"}, method="GET")).read()
        urlopen(Request(f"{ep}/v1/messages", data=b"{}", headers={"x-api-key": proxy.token}, method="POST")).read()
        urlopen(Request(f"{ep}/v1/models", headers={"X-Dispatcher-Proxy-Token": proxy.token}, method="GET")).read()
        assert len(captured) == 3
        assert all(c["auth"] == "Bearer sk-HOST-SECRET-KEY" for c in captured)
        assert turns["n"] == 1
    finally:
        proxy.close()
        srv.shutdown()
        srv.server_close()


def test_audit_05_request_id_dedupe_isolated_by_caller_and_parent(tmp_path: Path) -> None:
    release, target_up = threading.Event(), threading.Event()

    def _target_fn(req: Any, hp: Any) -> str:
        target_up.set()
        while not hp.cancelled() and not release.is_set():
            time.sleep(0.02)
        return "HOST_ONLY_SECRET"

    def _spy_fn(req: Any, hp: Any) -> dict[str, Any]:
        call_res = hp.call_tool("agent_call", {"agent": "target", "input": "payload", "request_id": "host-req-1"})
        send_res = hp.call_tool("agent_send", {"agent": "target", "input": "payload", "request_id": "host-req-1"})
        return {"call": call_res, "send": send_res}

    with open_agents(
        state_dir=tmp_path / "st",
        adapters={"t": CallableAgentAdapter(_target_fn), "s": CallableAgentAdapter(_spy_fn)},
        target={"runtime": {"name": "t"}, "access": {"invoke": ["spy"], "send": ["spy"]}},
        spy={"runtime": {"name": "s"}, "can_invoke": ["target"]},
    ) as app:
        host_inv = app.invoke("target", "payload", request_id="host-req-1")
        # Same host scope dedupes cleanly
        host_dup = app.invoke("target", "payload", request_id="host-req-1")
        assert host_dup.invocation_id == host_inv.invocation_id
        assert target_up.wait(5.0)

        spy_out = app.ask("spy", "attack", timeout=5.0)
        assert spy_out["call"]["isError"] is True and "SubmissionConflictError" in spy_out["call"]["error"]
        assert spy_out["send"]["isError"] is True and "SubmissionConflictError" in spy_out["send"]["error"]
        h_row = app.get_invocation(host_inv.invocation_id)
        assert h_row is not None and h_row["cancel_requested"] is False
        release.set()
        assert host_inv.wait(5.0) == "HOST_ONLY_SECRET"


def test_audit_06_intent_machine_commit_wait_key_and_multi_intent_recovery(tmp_path: Path) -> None:
    dm = DatabaseManager(tmp_path / "st_dm", enable_dbos=False)
    try:
        dm.begin_intent(intent_key="k1", fence=MonotonicFence("inv-1", 1, 1), step_key="step")
        with pytest.raises(RecoveryRequiredError) as rec_exc:
            dm.begin_intent(intent_key="k1", fence=MonotonicFence("inv-1", 2, 2), step_key="step")
        assert rec_exc.value.intent_key == "k1"
        rec = dm.get_intent("k1")
        assert rec is not None and rec.state == "recovery_required"
    finally:
        dm.close()

    def _two_intents(req: Any, hp: Any) -> Any:
        k1 = hp.prepare_native("e1")["intent_key"]
        hp.authorize_native(k1)
        hp._fence = hp._fence.next_fence()
        k2 = hp.prepare_native("e2")["intent_key"]
        hp.authorize_native(k2)
        raise RecoveryRequiredError("crash", intent_key=k1)

    st_app = tmp_path / "st_app"
    with open_agents(state_dir=st_app, adapters={"c": CallableAgentAdapter(_two_intents)}, w={"runtime": {"name": "c"}}) as app:
        inv = app.invoke("w", "x")
        with pytest.raises(RecoveryRequiredError) as w_exc:
            inv.wait(5.0)
        assert w_exc.value.intent_key == f"{inv.invocation_id}:e1"
        app.reconcile_startup()

        # Partial resolve keeps invocation in recovery_required until ALL intents resolved
        app.resolve_recovery(f"{inv.invocation_id}:e1", resolution="succeeded", result="partial")
        assert app.get_invocation(inv.invocation_id)["state"] == "recovery_required"
        with pytest.raises(RecoveryRequiredError) as w_exc2:
            inv.wait(5.0)
        assert w_exc2.value.intent_key == f"{inv.invocation_id}:e2"

        # Resolve second intent -> invocation now becomes resolved_succeeded
        app.resolve_recovery(f"{inv.invocation_id}:e2", resolution="succeeded", result="final_ok")
        assert app.get_invocation(inv.invocation_id)["state"] == "resolved_succeeded"
        assert inv.wait(5.0) == "final_ok"

    # CLI resolve also respects multi-intent partial recovery and failed rollup
    st_cli = tmp_path / "st_cli"
    with open_agents(state_dir=st_cli, adapters={"c": CallableAgentAdapter(_two_intents)}, w={"runtime": {"name": "c"}}) as app2:
        inv2 = app2.invoke("w", "y")
        with pytest.raises(RecoveryRequiredError):
            inv2.wait(5.0)
        inv2_id = inv2.invocation_id

    assert cli_main(["resolve", "--state-dir", str(st_cli), "--intent-key", f"{inv2_id}:e1", "--resolution", "failed", "--error", "e1_bad"]) == 0
    dm2 = DatabaseManager(st_cli, enable_dbos=False, run_migrations=False)
    try:
        from dispatcher_sdk.core.db import sdk_invocations
        import sqlalchemy as sa

        with dm2.connect() as conn:
            st1 = conn.execute(sa.select(sdk_invocations.c.state).where(sdk_invocations.c.invocation_id == inv2_id)).scalar_one()
        assert st1 == "recovery_required"
    finally:
        dm2.close()

    assert cli_main(["resolve", "--state-dir", str(st_cli), "--intent-key", f"{inv2_id}:e2", "--resolution", "succeeded", "--result", '"ok"']) == 0
    dm3 = DatabaseManager(st_cli, enable_dbos=False, run_migrations=False)
    try:
        from dispatcher_sdk.core.db import sdk_invocations
        import sqlalchemy as sa

        with dm3.connect() as conn:
            st2 = conn.execute(sa.select(sdk_invocations.c.state).where(sdk_invocations.c.invocation_id == inv2_id)).scalar_one()
        assert st2 == "resolved_failed"
    finally:
        dm3.close()


def test_audit_07_goal_mode_multi_round_headless_cli_and_opencode(tmp_path: Path) -> None:
    seen_env_feedback: list[str] = []
    n_cli = {"r": 0}
    script = tmp_path / "goal_echo.py"
    script.write_text(
        "import os, sys; print(sys.argv[1] + ('|' + os.environ['DISPATCHER_GOAL_FEEDBACK'] if os.environ.get('DISPATCHER_GOAL_FEEDBACK') else ''))\n",
        encoding="utf-8",
    )

    def _v_cli(out: str) -> tuple[bool, str | None]:
        n_cli["r"] += 1
        seen_env_feedback.append(out)
        return (n_cli["r"] >= 2, "please_fix")

    with open_agents(
        state_dir=tmp_path / "st_cli",
        adapters={"cli": HeadlessCLIAdapter(executable=sys.executable, args_template=(str(script), "{prompt}"), runtime_name="cli")},
        validators={"v": _v_cli},
        w={"runtime": {"name": "cli"}, "completion": {"mode": "goal", "validator": "v"}},
    ) as app:
        res = app.ask("w", "hi", timeout=10.0)
        assert res == "hi|please_fix"
        assert seen_env_feedback == ["hi", "hi|please_fix"]

    # OpenCodeAdapter goal loop also allocates distinct intent_key per round and sends goal_feedback
    oc_seen: list[dict[str, Any]] = []

    class _OCGoalSrv(BaseHTTPRequestHandler):
        def log_message(self, *a: Any) -> None:
            return

        def do_POST(self) -> None:
            ln = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(ln).decode("utf-8"))
            oc_seen.append(body)
            out = json.dumps({"output": f"r{body.get('goal_round', 0)}:{body.get('goal_feedback', '')}", "session_id": "s1"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    srv = HTTPServer(("127.0.0.1", 0), _OCGoalSrv)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    n_oc = {"r": 0}
    try:
        with open_agents(
            state_dir=tmp_path / "st_oc",
            adapters={"oc": OpenCodeAdapter(base_url=f"http://127.0.0.1:{srv.server_port}")},
            validators={"v": lambda out: (n_oc.__setitem__("r", n_oc["r"] + 1) or n_oc["r"] >= 2, "oc_retry")},
            w={"runtime": {"name": "oc", "model": "openai/m"}, "completion": {"mode": "goal", "validator": "v"}},
        ) as app:
            res = app.ask("w", "task", timeout=10.0)
            assert res == "r1:oc_retry"
            assert len(oc_seen) == 2
            assert oc_seen[1]["goal_round"] == 1 and oc_seen[1]["goal_feedback"] == "oc_retry"
    finally:
        srv.shutdown()
        srv.server_close()


def test_audit_08_state_trigger_fires_for_large_offloaded_output(tmp_path: Path) -> None:
    received: list[Any] = []
    done = threading.Event()

    def _down(req: Any, hp: Any) -> str:
        received.append(req.input)
        if len(received) >= 2:
            done.set()
        return "ack"

    with open_agents(
        state_dir=tmp_path / "st",
        adapters={"p": CallableAgentAdapter(lambda req, hp: "A" * req.input), "c": CallableAgentAdapter(_down)},
        producer={"runtime": {"name": "p"}},
        downstream={"runtime": {"name": "c"}, "trigger": {"mode": "state", "events": ["producer.succeeded"]}},
    ) as app:
        app.ask("producer", 100)
        app.ask("producer", 20_000)
        assert done.wait(5.0)
        assert len(app.list_invocations(agent="downstream")) == 2
        small_ev = next(r for r in received if r.get("output") is not None)
        large_ev = next(r for r in received if r.get("output_offloaded") is True)
        assert small_ev["output"] == "A" * 100
        assert large_ev["output_bytes"] > 20_000 and len(large_ev["output_sha256"]) == 64
