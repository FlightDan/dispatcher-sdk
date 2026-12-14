"""Step 3 Gate Tests: AgentApp, StdlibSSEClient, BashHarness @DBOS.step caching, ACL/Revoke, Goal, Multi-Runtime."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any

from dbos import DBOS, SetWorkflowID
import pytest

from _platform_support import assert_process_exited, executable_python_script

from dispatcher_sdk.adapters import CallableAgentAdapter, HeadlessCLIAdapter, OpenCodeAdapter
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.agents import (
    AgentApp,
    AgentExecutionError,
    ApplicationSpec,
    ModelTurnResponse,
    PreflightError,
    RuntimeResult,
    StdlibSSEClient,
    ToolCallRequest,
    open_agents,
    preflight_agents,
)
from dispatcher_sdk.core.errors import SubmissionConflictError, WorkspaceBusyError


class _MockOpenAISSEHandler(BaseHTTPRequestHandler):
    requests_seen: list[dict[str, Any]] = []

    def log_message(self, _fmt: str, *_args: Any) -> None:
        return

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        self.__class__.requests_seen.append(body)

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        # First call returns a tool call over SSE; second call returns final text
        has_tool_msg = any(m.get("role") == "tool" for m in body.get("messages", []))
        if not has_tool_msg:
            chunks = [
                {"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "tc_1", "function": {"name": "bash", "arguments": '{"command":'}}]}}]},
                {"choices": [{"delta": {"tool_calls": [{"index": 0, "function": {"arguments": ' "echo hello_sse"}'}}]}, "finish_reason": "tool_calls"}]},
                {"usage": {"prompt_tokens": 120, "completion_tokens": 25}},
            ]
        else:
            chunks = [
                {"choices": [{"delta": {"content": "SSE "}}]},
                {"choices": [{"delta": {"content": "DONE"}, "finish_reason": "stop"}]},
                {"usage": {"prompt_tokens": 180, "completion_tokens": 10}},
            ]
        for ch in chunks:
            self.wfile.write(f"data: {json.dumps(ch)}\n\n".encode("utf-8"))
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


class _MockAnthropicSSEHandler(BaseHTTPRequestHandler):
    def log_message(self, _fmt: str, *_args: Any) -> None:
        return

    def do_POST(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        events = [
            ("message_start", {"type": "message_start", "message": {"usage": {"input_tokens": 90}}}),
            ("content_block_start", {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
            ("content_block_delta", {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Anthropic OK"}}),
            ("message_delta", {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 15}}),
        ]
        for ev, data in events:
            self.wfile.write(f"event: {ev}\ndata: {json.dumps(data)}\n\n".encode("utf-8"))
        self.wfile.flush()


def test_stdlib_sse_client_openai_and_anthropic_streaming() -> None:
    _MockOpenAISSEHandler.requests_seen = []
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockOpenAISSEHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        client = StdlibSSEClient(base_url=f"http://127.0.0.1:{srv.server_address[1]}", api_key="test-key")
        r1 = client.complete_turn(
            [{"role": "user", "content": "hi"}],
            [{"name": "bash", "description": "sh", "parameters": {"type": "object"}}],
            model="openai/gpt-5",
            reasoning="low",
        )
        assert len(r1.tool_calls) == 1
        assert r1.tool_calls[0].name == "bash"
        assert r1.tool_calls[0].arguments == {"command": "echo hello_sse"}
        assert r1.input_tokens == 120 and r1.output_tokens == 25

        r2 = client.complete_turn(
            [{"role": "user", "content": "hi"}, {"role": "tool", "content": "hello_sse"}],
            [],
            model="openai/gpt-5",
        )
        assert r2.text == "SSE DONE"
    finally:
        srv.shutdown()
        srv.server_close()

    anth_srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockAnthropicSSEHandler)
    t2 = threading.Thread(target=anth_srv.serve_forever, daemon=True)
    t2.start()
    try:
        client = StdlibSSEClient(base_url=f"http://127.0.0.1:{anth_srv.server_address[1]}", api_key="ant-key")
        r3 = client.complete_turn([{"role": "user", "content": "hi"}], [], model="anthropic/claude-sonnet-4")
        assert r3.text == "Anthropic OK"
        assert r3.input_tokens == 90 and r3.output_tokens == 15
    finally:
        anth_srv.shutdown()
        anth_srv.server_close()


def test_bash_harness_env_isolation_readonly_fallback_and_resource_meter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "SECRET_HOST_API_KEY_123")
    monkeypatch.setenv("DATABASE_URL", "postgresql://secret:pw@host/db")

    seen_tools_by_role: dict[str, list[str]] = {}
    seen_prompts: dict[str, list[str]] = {}

    class _FakeModelClient:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None):
            tool_names = [t["name"] for t in tools]
            role_tag = "ro" if "bash" not in tool_names else "rw"
            seen_tools_by_role[role_tag] = tool_names
            seen_prompts.setdefault(role_tag, []).append(json.dumps(messages))

            has_tool = any(m.get("role") == "tool" for m in messages)
            if role_tag == "rw":
                if not has_tool:
                    return ModelTurnResponse(
                        tool_calls=[ToolCallRequest(id="c1", name="bash", arguments={"command": "set" if os.name == "nt" else "env"})],
                        input_tokens=500,
                        output_tokens=50,
                    )
                tool_msg = next(m["content"] for m in reversed(messages) if m.get("role") == "tool")
                assert "SECRET_HOST_API_KEY_123" not in tool_msg
                assert "postgresql://secret:pw" not in tool_msg
                assert "[context:" in tool_msg and "turns:" in tool_msg and "budget_left:" in tool_msg
                return ModelTurnResponse(text="ENV_CLEAN", input_tokens=600, output_tokens=20)
            else:
                if not has_tool:
                    return ModelTurnResponse(
                        tool_calls=[
                            ToolCallRequest(id="c2", name="file_read", arguments={"path": "allowed.txt"}),
                            ToolCallRequest(id="c3", name="bash", arguments={"command": "echo hacked"}),
                        ],
                        input_tokens=200,
                        output_tokens=20,
                    )
                tool_msgs = [m["content"] for m in messages if m.get("role") == "tool"]
                if FileTools._supported():
                    assert any("HELLO_READONLY" in m for m in tool_msgs)
                else:
                    assert any("file tools are unavailable" in m for m in tool_msgs)
                assert any("shell tool is disabled" in m for m in tool_msgs)
                return ModelTurnResponse(text="READONLY_OK", input_tokens=300, output_tokens=10)

    ws = tmp_path / "ws"
    ws.mkdir(mode=0o700)
    (ws / "allowed.txt").write_text("HELLO_READONLY", encoding="utf-8")

    with open_agents(
        state_dir=tmp_path / "state",
        workspace_roots=[ws],
        model_client=_FakeModelClient(),
        defaults={"runtime": {"name": "bash", "model": "openai/gpt-5"}},
        coder={"tools": {"shell": True}, "budget": {"model_turns": 10}},
        reviewer={
            "tools": {"shell": False},
            "workspace": {"mode": "persistent", "path": str(ws)},
            "files": {"read": ["allowed.txt"], "write": []},
        },
    ) as app:
        assert app.ask("coder", "check env") == "ENV_CLEAN"
        assert app.ask("reviewer", "read file") == "READONLY_OK"
        assert "bash" in seen_tools_by_role["rw"]
        assert "bash" not in seen_tools_by_role["ro"]
        assert "file_read" in seen_tools_by_role["ro"]
        assert "file_write" not in seen_tools_by_role["ro"]


def test_bash_harness_dbos_step_checkpoint_replay_after_crash(tmp_path: Path) -> None:
    calls_run1: list[int] = []
    calls_run2: list[int] = []

    class _CrashAtTurn1Client:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None):
            turn = sum(1 for m in messages if m.get("role") == "assistant")
            calls_run1.append(turn)
            if turn == 0:
                return ModelTurnResponse(
                    tool_calls=[ToolCallRequest(id="t1", name="bash", arguments={"command": "echo step0 >> step0.log"})],
                    input_tokens=100,
                    output_tokens=20,
                )
            raise RuntimeError("simulated unrecoverable crash at turn 1")

    class _ReopenedClient:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None):
            turn = sum(1 for m in messages if m.get("role") == "assistant")
            calls_run2.append(turn)
            return ModelTurnResponse(text="RECOVERED_AT_TURN_1", input_tokens=120, output_tokens=10)

    spec = ApplicationSpec(
        {"worker": {"tools": {"shell": True}}},
        defaults={"runtime": {"name": "bash", "model": "openai/gpt-5"}},
    )
    state_dir = tmp_path / "state"
    with AgentApp(spec, state_dir=state_dir, model_client=_CrashAtTurn1Client()) as app:
        inv = app.worker("do task")
        with pytest.raises(AgentExecutionError):
            inv.wait(timeout=10)
        wf_id = inv.invocation_id
        # Turn 0 ran once; turn 1 ran (and retried once per max_attempts=2)
        assert calls_run1[0] == 0 and all(t == 1 for t in calls_run1[1:])
        steps = DBOS.list_workflow_steps(wf_id)
        # Step 1: bash_llm turn 0, Step 2: bash_tool turn 0, Step 3: failed bash_llm turn 1
        assert [s["function_name"] for s in steps[:2]] == [
            f"bash_llm:{wf_id}:r0:t0",
            f"bash_tool:{wf_id}:r0:t0:c0",
        ]

    # Reopen brand-new AgentApp on same state_dir and fork from step 3 (skipping failed turn 1)
    with AgentApp(spec, state_dir=state_dir, model_client=_ReopenedClient()) as reopened:
        reopened._update_invocation_state(wf_id, "queued")
        forked = DBOS.fork_workflow(wf_id, start_step=3)
        res = forked.get_result(polling_interval_sec=0.02)
        assert res == "RECOVERED_AT_TURN_1"
        # Turn 0 LLM + Turn 0 bash tool MUST NOT re-run after reopen! Only turn 1 executed.
        assert calls_run2 == [1]


def test_acl_dynamic_revocation_goal_loop_knowledge_and_multi_runtime(tmp_path: Path) -> None:
    # Mock OpenCode HTTP server for OpenCodeAdapter
    class _OCMock(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            ln = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(ln).decode("utf-8"))
            out = json.dumps({"output": f"oc:{body['prompt']}", "session_id": "oc-sess-1"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    oc_srv = ThreadingHTTPServer(("127.0.0.1", 0), _OCMock)
    t = threading.Thread(target=oc_srv.serve_forever, daemon=True)
    t.start()

    try:
        goal_sessions: list[str | None] = []
        child_started = threading.Event()
        child_cancelled = threading.Event()

        class _GoalModelClient:
            def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None):
                last = messages[-1]["content"]
                if "missing tests" in str(last):
                    return ModelTurnResponse(text="final-with-tests")
                return ModelTurnResponse(text="draft-1")

        def _goal_validator(out: Any, req: Any) -> tuple[bool, str | None]:
            goal_sessions.append(req.session_id)
            if out == "final-with-tests":
                return True, None
            return False, "missing tests"

        def _py_callable(req: Any, port: Any) -> RuntimeResult:
            if req.agent == "blocked_target":
                return RuntimeResult(output="should_not_run")
            if req.agent == "slow_child":
                child_started.set()
                for _ in range(100):
                    if port.cancelled():
                        child_cancelled.set()
                        raise RuntimeError("cancelled")
                    time.sleep(0.02)
                return RuntimeResult(output="done")
            if req.agent == "lead":
                # Unauthorized call raises PermissionError
                with pytest.raises(PermissionError):
                    port._app.invoke("blocked_target", "x", caller_agent="lead")
                # Commit & read scoped knowledge
                res_k = port.call_tool("knowledge_commit", {"name": "design_doc", "value": {"v": 1}, "expected_version": None})
                assert not res_k["isError"]
                # Trigger slow_child and wait for revocation cascade
                return RuntimeResult(output=port.call_tool("agent_call", {"agent": "slow_child", "input": "work"})["value"])
            return RuntimeResult(output="ok")

        spec = ApplicationSpec(
            {
                "lead": {
                    "runtime": {"name": "callable"},
                    "can_invoke": ["slow_child"],
                    "knowledge": {"read": ["design_doc"], "write": ["design_doc"]},
                },
                "slow_child": {"runtime": {"name": "callable"}},
                "blocked_target": {"runtime": {"name": "callable"}},
                "goaler": {
                    "runtime": {"name": "bash", "model": "openai/gpt-5"},
                    "completion": {"mode": "goal", "validator": "has_tests"},
                },
                "cli_role": {"runtime": {"name": "headless_cli"}},
                "oc_role": {"runtime": {"name": "opencode", "model": "openai/gpt-5"}},
            }
        )

        cli_adapter = HeadlessCLIAdapter(
            executable=sys.executable,
            args_template=("-c", "import sys; print('CLI:' + sys.argv[1])", "{prompt}"),
        )
        oc_adapter = OpenCodeAdapter(base_url=f"http://127.0.0.1:{oc_srv.server_address[1]}")

        with AgentApp(
            spec,
            state_dir=tmp_path / "state",
            model_client=_GoalModelClient(),
            adapters={"callable": CallableAgentAdapter(_py_callable), "headless_cli": cli_adapter, "opencode": oc_adapter},
            validators={"has_tests": _goal_validator},
        ) as app:
            # Goal completion converges inside SAME session
            assert app.ask("goaler", "build feature") == "final-with-tests"
            assert len(goal_sessions) == 2 and goal_sessions[0] == goal_sessions[1]

            # Multi-runtime mixing: HeadlessCLI + OpenCodeAdapter
            assert app.ask("cli_role", "ping") == "CLI:ping"
            assert app.ask("oc_role", "hello") == "oc:hello"

            # Request idempotency & conflict check
            i1 = app.cli_role("alpha", request_id="req-idem")
            i2 = app.cli_role("alpha", request_id="req-idem")
            assert i1.invocation_id == i2.invocation_id
            assert i1.wait(timeout=10) == "CLI:alpha"
            with pytest.raises(SubmissionConflictError):
                app.cli_role("beta", request_id="req-idem")

            # Dynamic permission revocation cascades to active child subtree
            lead_inv = app.lead("start")
            assert child_started.wait(5.0)
            receipt = app.revoke_permissions("lead", request_id="rev-1", reason="security stop")
            assert receipt["denied"] is True
            assert child_cancelled.wait(5.0)
            with pytest.raises(AgentExecutionError):
                lead_inv.wait(timeout=5.0)
            assert app.permissions_status("lead")["denied"] is True
    finally:
        oc_srv.shutdown()
        oc_srv.server_close()


def test_preflight_mailbox_and_resume_from(tmp_path: Path) -> None:
    bad_spec = ApplicationSpec({"coder": {"runtime": {"name": "bash", "model": None}}})
    with pytest.raises(PreflightError):
        preflight_agents(bad_spec, state_dir=tmp_path / "pstate")

    gate = threading.Event()
    started = threading.Event()
    seen_sessions: list[str | None] = []

    def _worker(req: Any, port: Any) -> RuntimeResult:
        seen_sessions.append(req.session_id)
        if req.input == "hold":
            started.set()
            gate.wait(5.0)
        return RuntimeResult(output=f"ok:{req.input}", session_id=req.session_id)

    spec = ApplicationSpec(
        {
            "worker": {
                "runtime": {"name": "callable"},
                "mailbox": {"policy": "reject"},
                "session": {"mode": "keyed", "key": "k"},
            }
        }
    )
    with AgentApp(spec, state_dir=tmp_path / "state", adapters={"callable": CallableAgentAdapter(_worker)}) as app:
        first = app.worker({"k": "s1", "v": 1})
        assert first.wait(timeout=5.0) is not None
        resumed = app.worker({"k": "s2", "v": 2}, resume_from=first.invocation_id)
        assert resumed.wait(timeout=5.0) is not None
        assert seen_sessions[0] == seen_sessions[1]

        gate.clear()
        started.clear()
        hold = app.worker("hold")
        assert started.wait(5.0)
        with pytest.raises(WorkspaceBusyError):
            app.worker("should_reject")
        gate.set()
        assert hold.wait(timeout=5.0) == "ok:hold"


def test_anthropic_sse_and_json_tool_turn_translation() -> None:
    seen_bodies: list[dict[str, Any]] = []
    mode = {"json": False}

    class _MockAnthropicHandler(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            seen_bodies.append(body)
            self.send_response(200)
            if mode["json"]:
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                payload = {
                    "id": "msg_json",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "text", "text": "ANTH_JSON_OK"}],
                    "usage": {"input_tokens": 5, "output_tokens": 3},
                }
                self.wfile.write(json.dumps(payload).encode("utf-8"))
                return

            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            ev = {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": "ANTH_TOOL_OK"},
            }
            self.wfile.write(f"data: {json.dumps(ev)}\n\ndata: {{\"type\":\"message_stop\"}}\n\n".encode("utf-8"))

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockAnthropicHandler)
    port = srv.server_port
    thr = threading.Thread(target=srv.serve_forever, daemon=True)
    thr.start()
    try:
        client = StdlibSSEClient(base_url=f"http://127.0.0.1:{port}", api_key="k-test")
        msgs: list[dict[str, Any]] = [
            {"role": "system", "content": "be helpful"},
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {"id": "tc1", "type": "function", "function": {"name": "bash", "arguments": '{"command":"ls"}'}}
                ],
            },
            {"role": "tool", "tool_call_id": "tc1", "name": "bash", "content": "file.txt"},
        ]
        res_sse = client.complete_turn(msgs, [], model="anthropic/claude-sonnet-4")
        assert res_sse.text == "ANTH_TOOL_OK"
        sent = seen_bodies[-1]
        assert sent["system"] == [{"type": "text", "text": "be helpful", "cache_control": {"type": "ephemeral"}}]
        assert sent["messages"][1]["role"] == "assistant"
        assert sent["messages"][1]["content"][0]["type"] == "tool_use"
        assert sent["messages"][1]["content"][0]["input"] == {"command": "ls"}
        assert sent["messages"][2]["role"] == "user"
        assert sent["messages"][2]["content"][0]["type"] == "tool_result"
        assert sent["messages"][2]["content"][0]["tool_use_id"] == "tc1"

        mode["json"] = True
        res_json = client.complete_turn(msgs, [], model="anthropic/claude-sonnet-4")
        assert res_json.text == "ANTH_JSON_OK"
    finally:
        srv.shutdown()
        srv.server_close()


def test_mailbox_replace_pending_and_state_trigger_and_cli_prelaunch(tmp_path: Path) -> None:
    import sqlalchemy as sa
    from dispatcher_sdk.core.db import sdk_intents
    from dispatcher_sdk.core.errors import AdapterUnavailableError

    # 1. mailbox.policy = "replace_pending" without SQLite lock deadlock
    gate = threading.Event()
    started = threading.Event()

    def mb_cb(req: Any, _port: Any) -> str:
        if req.input == "first":
            started.set()
            gate.wait(5.0)
        return str(req.input)

    with AgentApp(
        {
            "schema_version": 1,
            "defaults": {"concurrency": {"application": 1}},
            "agents": {"w": {"runtime": {"name": "callable"}, "mailbox": {"policy": "replace_pending"}}},
        },
        state_dir=tmp_path / "st_mb",
        adapters={"callable": CallableAgentAdapter(mb_cb)},
    ) as app:
        i1 = app.w("first")
        assert started.wait(5.0)
        i2 = app.w("second")
        t0 = time.monotonic()
        i3 = app.w("third")
        assert time.monotonic() - t0 < 3.0
        gate.set()
        assert i1.wait(5.0) == "first"
        assert i3.wait(5.0) == "third"
        assert app.get_invocation(i2.invocation_id)["state"] == "cancelled"

    # 2. trigger.mode = "state"
    called: list[str] = []
    done_ev = threading.Event()

    def trig_cb(req: Any, _port: Any) -> str:
        called.append(req.agent)
        if req.agent == "b":
            done_ev.set()
        return "ok"

    with AgentApp(
        {
            "schema_version": 1,
            "agents": {
                "a": {"runtime": {"name": "callable"}},
                "b": {
                    "runtime": {"name": "callable"},
                    "lifetime": "service",
                    "trigger": {"mode": "state", "events": ["a.succeeded"], "session_key": "s1"},
                },
            },
        },
        state_dir=tmp_path / "st_trig",
        adapters={"callable": CallableAgentAdapter(trig_cb)},
    ) as app_trig:
        assert app_trig.ask("a", "go") == "ok"
        assert done_ev.wait(5.0)
        assert called == ["a", "b"]

    # 3. HeadlessCLIAdapter prelaunch FileNotFoundError -> not_launched + AdapterUnavailableError (no RecoveryRequiredError)
    bad_bin = tmp_path / ("invalid.exe" if os.name == "nt" else "missing_interp_cli")
    bad_bin.write_text("#!/nonexistent/interpreter_for_sdk_test\necho hi\n", encoding="utf-8")
    bad_bin.chmod(0o755)
    with AgentApp(
        {"schema_version": 1, "agents": {"c": {"runtime": {"name": "headless_cli"}}}},
        state_dir=tmp_path / "st_cli",
        adapters={"headless_cli": HeadlessCLIAdapter(executable=str(bad_bin))},
    ) as app_cli:
        inv = app_cli.c("run")
        with pytest.raises(AgentExecutionError):
            inv.wait(5.0)
        row_cli = app_cli.get_invocation(inv.invocation_id)
        assert row_cli is not None
        assert row_cli["state"] == "failed"
        assert (row_cli.get("error") or {}).get("type") == AdapterUnavailableError.__name__
        with app_cli.db.connect() as conn:
            intents = conn.execute(
                sa.select(sdk_intents.c.state).where(sdk_intents.c.invocation_id == inv.invocation_id)
            ).scalars().all()
        assert intents == ["not_launched"]


def test_bash_harness_goal_round_dbos_fork_zero_duplicate_messages(tmp_path: Path) -> None:
    seen_msgs: list[list[dict[str, Any]]] = []

    class _GoalCrashClient:
        def __init__(self, crash_r1: bool) -> None:
            self.crash_r1 = crash_r1

        def complete_turn(
            self,
            messages: list[dict[str, Any]],
            tools: list[dict[str, Any]],
            *,
            model: str,
            reasoning: Any = None,
            timeout_seconds: float | None = None,
        ) -> ModelTurnResponse:
            seen_msgs.append(list(messages))
            user_msgs = [str(m.get("content") or "") for m in messages if m.get("role") == "user"]
            if any("Host goal validator" in u for u in user_msgs):
                if self.crash_r1:
                    raise RuntimeError("simulated crash in goal round 1")
                return ModelTurnResponse(text="final-ok")
            return ModelTurnResponse(text="draft-0")

    spec = {
        "schema_version": 1,
        "agents": {
            "g": {
                "runtime": {"name": "bash", "model": "openai/gpt-5"},
                "completion": {"mode": "goal", "validator": "v"},
            }
        },
    }
    validators = {"v": lambda out, _req: (out == "final-ok", "need final-ok")}
    st_dir = tmp_path / "st_goal"

    with AgentApp(spec, state_dir=st_dir, model_client=_GoalCrashClient(True), validators=validators) as app1:
        inv = app1.g("start")
        with pytest.raises(Exception):
            inv.wait(5.0)
        wf_id = inv.invocation_id
        steps = DBOS.list_workflow_steps(wf_id)

    seen_msgs.clear()
    with AgentApp(spec, state_dir=st_dir, model_client=_GoalCrashClient(False), validators=validators) as app2:
        app2._update_invocation_state(wf_id, "queued")
        res = DBOS.fork_workflow(wf_id, start_step=len(steps)).get_result(polling_interval_sec=0.02)
        assert res == "final-ok"
        user_turns = [m for m in seen_msgs[-1] if m.get("role") == "user"]
        assert len(user_turns) == 2


def test_parent_waits_child_under_concurrency_application_one(tmp_path: Path) -> None:
    from dispatcher_sdk.core.errors import BudgetError

    active_now = 0
    max_active = 0
    active_lock = threading.Lock()
    lead_inv_holder: dict[str, str] = {}
    observations: dict[str, Any] = {}

    def _handler(req: Any, port: Any) -> Any:
        nonlocal active_now, max_active
        with active_lock:
            active_now += 1
            max_active = max(max_active, active_now)
        try:
            if req.agent == "lead":
                lead_inv_holder["id"] = req.invocation_id
                out1 = port.call_tool("agent_call", {"agent": "child", "input": "sync-work"})
                assert not out1["isError"], out1
                send1 = port.call_tool("agent_send", {"agent": "child", "input": "async-1"})
                send2 = port.call_tool("agent_send", {"agent": "child", "input": "async-2"})
                assert not send1["isError"] and not send2["isError"]
                w1 = port.call_tool("agent_wait", {"invocation_id": send1["value"]["invocation_id"]})
                w2 = port.call_tool("agent_wait", {"invocation_id": send2["value"]["invocation_id"]})
                assert not w1["isError"] and not w2["isError"]
                # Memory reservation of 40 + child_heavy 70 > 100 MUST fail with agent_memory_deadlock
                heavy = port.call_tool("agent_call", {"agent": "child_heavy", "input": "too-big"})
                assert heavy["isError"] is True
                assert "retained ancestor memory" in heavy["error"] or "BudgetError" in heavy["error"]
                return {"sync": out1["value"], "async": [w1["value"], w2["value"]]}
            if req.agent == "rec_problem":
                res_p = port.call_tool("agent_call", {"agent": "rec_problem", "input": "nested"})
                assert res_p["isError"] is True
                assert "WorkspaceBusyError" in res_p["error"] or "ancestor" in res_p["error"]
                return "guarded"
            if req.agent == "lead60":
                c = port.call_tool("agent_call", {"agent": "child", "input": "fit40"})
                assert not c["isError"], c
                return f"lead60->{c['value']}"
            if req.agent == "sibling60":
                time.sleep(0.05)
                return "sib60"
            if req.agent == "child":
                lead_id = lead_inv_holder.get("id")
                if lead_id:
                    observations["parent_slot_held_while_child_runs"] = port._app.admission.has_slot(lead_id)
                    observations["parent_mem_retained"] = lead_id in port._app.admission._memory_reservations
                observations["child_slot_held"] = port._app.admission.has_slot(req.invocation_id)
                time.sleep(0.03)
                return f"child:{req.input}"
            if req.agent == "serial":
                time.sleep(0.05)
                return f"serial:{req.input}"
            if req.agent == "rec":
                depth = int(req.input)
                if depth == 0:
                    cyc = port.call_tool("agent_wait", {"invocation_id": req.invocation_id})
                    assert cyc["isError"] is True and "cycle" in cyc["error"].lower()
                    sub = port.call_tool("agent_call", {"agent": "rec", "input": 1})
                    assert not sub["isError"], sub
                    return f"rec:0->{sub['value']}"
                return f"rec:{depth}"
            return "ok"
        finally:
            with active_lock:
                active_now -= 1

    with open_agents(
        state_dir=tmp_path / "st_conc1",
        defaults={
            "concurrency": {"application": 1},
            "resources": {"memory": {"capacity_bytes": 100, "reservation_bytes": 40}},
        },
        adapters={"callable": CallableAgentAdapter(_handler)},
        lead={"runtime": {"name": "callable"}, "can_invoke": ["child", "child_heavy"], "can_send": ["child"]},
        child={"runtime": {"name": "callable"}},
        child_heavy={"runtime": {"name": "callable"}, "resources": {"memory": {"reservation_bytes": 70}}},
        serial={"runtime": {"name": "callable"}},
        rec={
            "runtime": {"name": "callable"},
            "concurrency": {"agent": 1},
            "session": {"mode": "new"},
            "can_invoke": ["rec"],
        },
        rec_problem={
            "runtime": {"name": "callable"},
            "can_invoke": ["rec_problem"],
        },
        lead60={
            "runtime": {"name": "callable"},
            "resources": {"memory": {"reservation_bytes": 60}},
            "can_invoke": ["child"],
        },
        sibling60={
            "runtime": {"name": "callable"},
            "resources": {"memory": {"reservation_bytes": 60}},
        },
    ) as app:
        res = app.ask("lead", "go", timeout=10.0)
        assert res == {"sync": "child:sync-work", "async": ["child:async-1", "child:async-2"]}
        assert observations["parent_slot_held_while_child_runs"] is False
        assert observations["parent_mem_retained"] is True
        assert observations["child_slot_held"] is True

        # Per-agent concurrency=1 self-invocation (session.mode='new') & self-wait cycle detection
        assert app.ask("rec", 0, timeout=10.0) == "rec:0->rec:1"
        # Default session.mode='problem' recursive call fails fast instead of deadlocking
        assert app.ask("rec_problem", "root", timeout=5.0) == "guarded"

        # Atomic admit: lead60(60B) + child(40B) with concurrent sibling60(60B) does not deadlock on slot vs memory
        l60 = app.lead60("go")
        sib = app.sibling60("go")
        assert l60.wait(timeout=10.0) == "lead60->child:fit40"
        assert sib.wait(timeout=10.0) == "sib60"

        # Unrelated concurrent invocations MUST serialize under concurrency.application = 1
        max_active = 0
        s1 = app.serial("a")
        s2 = app.serial("b")
        assert s1.wait(timeout=10.0) == "serial:a"
        assert s2.wait(timeout=10.0) == "serial:b"
        assert max_active == 1

    # Also verify direct AdmissionController invariants
    from dispatcher_sdk.core.budget import AdmissionController

    adm = AdmissionController(memory_capacity_bytes=100, app_concurrency=1)
    adm.reserve_memory("p", 60)
    adm.acquire_slot("p")
    assert adm.has_slot("p")
    adm.release_slot("p")
    assert not adm.has_slot("p")
    adm.reserve_memory("c", 40, ancestor_ids=("p",))
    adm.acquire_slot("c")
    adm.release_slot("c")
    adm.release_memory("c")
    with pytest.raises(BudgetError) as mem_exc:
        adm.reserve_memory("c2", 50, ancestor_ids=("p",))
    assert mem_exc.value.code == "agent_memory_deadlock"
    adm.release_memory("p")


def test_open_llm_proxy_metering_error_streaming_cleanup_and_opencode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from urllib.error import HTTPError, URLError
    from urllib.request import ProxyHandler, Request, build_opener

    monkeypatch.setattr("urllib.request._opener", None)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    urlopen = build_opener(ProxyHandler({})).open

    seen_auth: list[str | None] = []
    seen_paths: list[str] = []

    class _UpstreamMock(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_GET(self) -> None:
            seen_paths.append(f"GET:{self.path}")
            seen_auth.append(self.headers.get("Authorization"))
            raw = json.dumps({"models": ["gpt-5"]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            seen_paths.append(f"POST:{self.path}")
            seen_auth.append(self.headers.get("Authorization"))
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            mode = body.get("mode", "json")
            if mode == "error":
                err = json.dumps({"error": {"message": "bad prompt"}}).encode("utf-8")
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                self.wfile.write(err)
                return
            if mode == "sse" or body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"choices":[{"delta":{"content":"hi "}}]}\n\n')
                self.wfile.flush()
                time.sleep(0.05)
                self.wfile.write(b'data: {"choices":[{"delta":{"content":"stream"},"finish_reason":"stop"}]}\n\n')
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
                return
            out = json.dumps({"ok": True, "echo": body}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    upstream = ThreadingHTTPServer(("127.0.0.1", 0), _UpstreamMock)
    up_url = f"http://127.0.0.1:{upstream.server_port}"
    t_up = threading.Thread(target=upstream.serve_forever, daemon=True)
    t_up.start()

    seen_oc_headers: list[str | None] = []

    class _OCServerMock(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            seen_oc_headers.append(self.headers.get("X-Dispatcher-Proxy-Endpoint"))
            ln = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(ln).decode("utf-8"))
            proxy_ep = body.get("proxy_endpoint")
            proxy_tok = body.get("proxy_token") or self.headers.get("X-Dispatcher-Proxy-Token")
            assert isinstance(proxy_ep, str) and proxy_ep.startswith("http://127.0.0.1:")
            assert isinstance(proxy_tok, str) and len(proxy_tok) >= 16
            # OpenCode server invokes upstream through host's MeteredModelProxy without holding api_key!
            with urlopen(
                Request(
                    f"{proxy_ep}/v1/chat/completions",
                    data=json.dumps({"mode": "json", "prompt": body["prompt"]}).encode("utf-8"),
                    headers={"Content-Type": "application/json", "Authorization": f"Bearer {proxy_tok}"},
                    method="POST",
                ),
                timeout=5.0,
            ) as p_resp:
                p_doc = json.loads(p_resp.read().decode("utf-8"))
            out = json.dumps({"output": p_doc, "session_id": "oc-proxy-sess"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    oc_srv = ThreadingHTTPServer(("127.0.0.1", 0), _OCServerMock)
    t_oc = threading.Thread(target=oc_srv.serve_forever, daemon=True)
    t_oc.start()

    opened_proxies: list[str] = []

    def _proxy_caller(req: Any, port: Any) -> Any:
        ep = port.open_llm_proxy(up_url, api_key="SECRET_HOST_API_KEY")
        assert port.proxy_endpoint == ep
        tok = port.proxy_token
        assert isinstance(tok, str) and len(tok) >= 16
        auth_h = {"Authorization": f"Bearer {tok}"}
        opened_proxies.append(ep)

        # 0. Unauthenticated requests must be rejected with 401
        with pytest.raises(HTTPError) as unauth_exc:
            urlopen(Request(f"{ep}/v1/models", method="GET"), timeout=5.0)
        assert unauth_exc.value.code == 401

        # 1. Authenticated GET forwards without charging a turn
        with urlopen(Request(f"{ep}/v1/models", headers=auth_h, method="GET"), timeout=5.0) as gr:
            assert json.loads(gr.read().decode("utf-8")) == {"models": ["gpt-5"]}

        # 2. SSE streaming through StdlibSSEClient (turn 1)
        sse_client = StdlibSSEClient(base_url=ep, api_key=tok)
        sse_res = sse_client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/gpt-5")
        assert sse_res.text == "hi stream"
        # Send explicit mode=sse payload directly too
        with urlopen(
            Request(
                f"{ep}/v1/chat/completions",
                data=json.dumps({"mode": "sse"}).encode("utf-8"),
                headers={"Content-Type": "application/json", **auth_h},
                method="POST",
            ),
            timeout=5.0,
        ) as sr:
            chunks = [sr.readline().decode("utf-8") for _ in range(4)]
            assert any("hi " in c for c in chunks)

        # 3. Upstream HTTP 400 forwarded cleanly via HTTPError handling (turn 3)
        with pytest.raises(HTTPError) as http_exc:
            urlopen(
                Request(
                    f"{ep}/v1/chat/completions",
                    data=json.dumps({"mode": "error"}).encode("utf-8"),
                    headers={"Content-Type": "application/json", **auth_h},
                    method="POST",
                ),
                timeout=5.0,
            )
        assert http_exc.value.code == 400
        assert "bad prompt" in http_exc.value.read().decode("utf-8")

        # 4. Budget exhaustion on 4th POST (model_turns=3) returns 429 from proxy
        with pytest.raises(HTTPError) as budget_exc:
            urlopen(
                Request(
                    f"{ep}/v1/chat/completions",
                    data=json.dumps({"mode": "json"}).encode("utf-8"),
                    headers={"Content-Type": "application/json", **auth_h},
                    method="POST",
                ),
                timeout=5.0,
            )
        assert budget_exc.value.code == 429

        # 5. Cancelled invocation proxy rejects new calls with 403
        port._cancel_event.set()
        with pytest.raises(HTTPError) as cancel_proxy_exc:
            urlopen(
                Request(
                    f"{ep}/v1/chat/completions",
                    data=json.dumps({"mode": "json"}).encode("utf-8"),
                    headers={"Content-Type": "application/json", **auth_h},
                    method="POST",
                ),
                timeout=5.0,
            )
        assert cancel_proxy_exc.value.code == 403
        port._cancel_event.clear()

        if req.input == "fail_after_open":
            raise RuntimeError("boom_cleanup_proxy")
        return {"proxy": ep}

    # Fake opencode binary for subprocess proxy_endpoint env check
    oc_bin = tmp_path / "fake_opencode"
    oc_env_out = tmp_path / "oc_env.json"
    oc_bin.write_text(
        f"#!{sys.executable}\n"
        "import http.server, json, os, pathlib\n"
        f"pathlib.Path({str(oc_env_out)!r}).write_text(json.dumps(dict(os.environ)))\n"
        "class H(http.server.BaseHTTPRequestHandler):\n"
        "    def log_message(self, *a): pass\n"
        "    def do_POST(self):\n"
        "        n = int(self.headers.get('Content-Length', '0'))\n"
        "        body = json.loads(self.rfile.read(n).decode('utf-8'))\n"
        "        out = {'output': {'status': 'ok', 'model': body.get('model')}, 'session_id': 's-proc'}\n"
        "        raw = json.dumps(out).encode('utf-8')\n"
        "        self.send_response(200)\n"
        "        self.send_header('Content-Type', 'application/json')\n"
        "        self.send_header('Content-Length', str(len(raw)))\n"
        "        self.end_headers()\n"
        "        self.wfile.write(raw)\n"
        "s = http.server.ThreadingHTTPServer(('127.0.0.1', 0), H)\n"
        "print(f'listening on http://127.0.0.1:{s.server_address[1]}', flush=True)\n"
        "s.serve_forever()\n",
        encoding="utf-8",
    )
    oc_bin = executable_python_script(oc_bin)

    try:
        oc_http_adapter = OpenCodeAdapter(
            base_url=f"http://127.0.0.1:{oc_srv.server_port}",
            provider_config={"base_url": up_url, "api_key": "OC_HOST_SECRET"},
        )
        oc_proc_adapter = OpenCodeAdapter(
            executable=str(oc_bin),
            provider_config={"base_url": up_url, "api_key": "OC_PROC_SECRET"},
        )
        with open_agents(
            state_dir=tmp_path / "st_proxy",
            adapters={"callable": CallableAgentAdapter(_proxy_caller), "opencode": oc_http_adapter, "oc_proc": oc_proc_adapter},
            proxy_user={"runtime": {"name": "callable"}, "budget": {"model_turns": 3}},
            oc_http={"runtime": {"name": "opencode", "model": "openai/gpt-5"}, "budget": {"model_turns": 1}},
            oc_proc={"runtime": {"name": "oc_proc", "model": "openai/gpt-5"}},
        ) as app:
            inv_ok = app.proxy_user("ok")
            assert inv_ok.wait(timeout=10.0)["proxy"] == opened_proxies[0]
            assert app.budget.snapshot(inv_ok.invocation_id)["used"]["model_turns"] == 3
            assert all(a == "Bearer SECRET_HOST_API_KEY" for a in seen_auth)
            # Proxy MUST be closed on invocation exit
            with pytest.raises((URLError, OSError)):
                urlopen(Request(f"{opened_proxies[0]}/v1/models", method="GET"), timeout=1.0)

            # Even on invocation failure, proxy MUST be cleaned up
            inv_fail = app.proxy_user("fail_after_open")
            with pytest.raises(AgentExecutionError):
                inv_fail.wait(timeout=10.0)
            with pytest.raises((URLError, OSError)):
                urlopen(Request(f"{opened_proxies[1]}/v1/models", method="GET"), timeout=1.0)

            # OpenCodeAdapter (_explicit_base_url) forwards proxy_endpoint, uses host key, and charges exactly 1 turn
            inv_oc = app.oc_http("hello-oc")
            oc_res = inv_oc.wait(timeout=10.0)
            assert oc_res["ok"] is True
            assert app.budget.snapshot(inv_oc.invocation_id)["used"]["model_turns"] == 1
            assert seen_oc_headers[-1] is not None and seen_oc_headers[-1].startswith("http://127.0.0.1:")
            assert seen_auth[-1] == "Bearer OC_HOST_SECRET"

            # OpenCodeAdapter (subprocess) exports OPENAI_BASE_URL / ANTHROPIC_BASE_URL / DISPATCHER_PROXY_ENDPOINT
            proc_res = app.ask("oc_proc", "hello-proc")
            assert proc_res["status"] == "ok"
            env_seen = json.loads(oc_env_out.read_text(encoding="utf-8"))
            assert env_seen["OPENAI_BASE_URL"].startswith("http://127.0.0.1:")
            assert env_seen["ANTHROPIC_BASE_URL"] == env_seen["OPENAI_BASE_URL"]
            assert env_seen["DISPATCHER_PROXY_ENDPOINT"] == env_seen["OPENAI_BASE_URL"]
            assert "OC_PROC_SECRET" not in json.dumps(env_seen)
    finally:
        oc_srv.shutdown()
        oc_srv.server_close()
        upstream.shutdown()
        upstream.server_close()


def test_bash_harness_mid_step_app_cancel_reaps_subprocess(tmp_path: Path) -> None:
    pid_file = tmp_path / "detached_bash.pid"
    ws = tmp_path / "ws_cancel"
    ws.mkdir(mode=0o700)

    class _SleepToolClient:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None):
            if any(m.get("role") == "tool" for m in messages):
                return ModelTurnResponse(text="unexpected_after_cancel")
            cmd = (
                f"{sys.executable} -c \"import pathlib, subprocess, sys, time; "
                "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True); "
                f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid), encoding='ascii'); time.sleep(60)\""
            )
            return ModelTurnResponse(
                tool_calls=[ToolCallRequest(id="c1", name="bash", arguments={"command": cmd})]
            )

    with open_agents(
        state_dir=tmp_path / "st_bash_cancel",
        workspace_roots=[ws],
        model_client=_SleepToolClient(),
        defaults={"runtime": {"name": "bash", "model": "openai/gpt-5"}},
        runner={
            "tools": {"shell": True},
            "workspace": {"mode": "persistent", "path": str(ws)},
        },
        quick={"runtime": {"name": "callable"}},
        adapters={"callable": CallableAgentAdapter(lambda _req, _port: "clean")},
    ) as app:
        inv = app.runner("spawn sleepy subprocess")
        dl = time.monotonic() + 10.0
        while not (pid_file.is_file() and pid_file.read_text(encoding="ascii").strip()) and time.monotonic() < dl:
            time.sleep(0.02)
        assert pid_file.is_file(), "bash subprocess never wrote grandchild pid_file"
        gpid = int(pid_file.read_text(encoding="ascii").strip())

        app.cancel(inv.invocation_id)
        with pytest.raises(AgentExecutionError) as exc_info:
            inv.wait(timeout=5.0)
        assert exc_info.value.completion_state == "cancelled"
        row = app.get_invocation(inv.invocation_id)
        assert row is not None and row["state"] == "cancelled"
        time.sleep(0.05)
        assert_process_exited(gpid)
        assert not (ws / ".AgentAppinfo").exists()
        assert app.ask("quick", "ping") == "clean"


def test_queued_cancel_cancel_and_replace_and_parent_cancel_cascade(tmp_path: Path) -> None:
    child_started = threading.Event()
    child_cancelled = threading.Event()
    child_id_holder: dict[str, str] = {}
    gate = threading.Event()
    first_started = threading.Event()

    def _cb(req: Any, port: Any) -> Any:
        if req.agent == "solo":
            if req.input == "hold":
                first_started.set()
                gate.wait(5.0)
            return str(req.input)
        if req.agent == "parent":
            sent = port.call_tool("agent_send", {"agent": "bg_child", "input": "work"})
            assert not sent["isError"], sent
            child_id_holder["id"] = sent["value"]["invocation_id"]
            for _ in range(100):
                if port.cancelled():
                    raise RuntimeError("cancelled")
                time.sleep(0.02)
            return "parent_done"
        if req.agent == "bg_child":
            child_started.set()
            for _ in range(100):
                if port.cancelled():
                    child_cancelled.set()
                    raise RuntimeError("cancelled")
                time.sleep(0.02)
            return "child_done"
        return "ok"

    with open_agents(
        state_dir=tmp_path / "st_qcancel",
        defaults={"concurrency": {"application": 2}},
        adapters={"callable": CallableAgentAdapter(_cb)},
        solo={
            "runtime": {"name": "callable"},
            "concurrency": {"agent": 1},
            "mailbox": {"policy": "cancel_and_replace"},
        },
        parent={"runtime": {"name": "callable"}, "can_send": ["bg_child"]},
        bg_child={"runtime": {"name": "callable"}},
    ) as app:
        # 1. Immediate cancel on queued invocation before DBOS picks it up
        inv_imm = app.solo("immediate_cancel")
        app.cancel(inv_imm.invocation_id)
        with pytest.raises(AgentExecutionError) as imm_exc:
            inv_imm.wait(timeout=2.0)
        assert imm_exc.value.completion_state == "cancelled"
        assert app.get_invocation(inv_imm.invocation_id)["state"] == "cancelled"

        # 2. cancel_and_replace on queued + running invocation
        i1 = app.solo("hold")
        assert first_started.wait(5.0)
        i2 = app.solo("queued_to_replace")
        i3 = app.solo("winner")
        gate.set()
        with pytest.raises(AgentExecutionError) as e1:
            i1.wait(timeout=5.0)
        assert e1.value.completion_state == "cancelled"
        with pytest.raises(AgentExecutionError) as e2:
            i2.wait(timeout=5.0)
        assert e2.value.completion_state == "cancelled"
        assert i3.wait(timeout=5.0) == "winner"

        # 3. app.cancel on parent cascades to async agent_send child
        p_inv = app.parent("go")
        assert child_started.wait(5.0)
        app.cancel(p_inv.invocation_id)
        with pytest.raises(AgentExecutionError) as pe:
            p_inv.wait(timeout=5.0)
        assert pe.value.completion_state == "cancelled"
        assert child_cancelled.wait(5.0)
        c_inv_id = child_id_holder["id"]
        with pytest.raises(AgentExecutionError) as ce:
            app.wait(c_inv_id, timeout=5.0)
        assert ce.value.completion_state == "cancelled"


def test_schedule_trigger_five_action_acls_and_cli_commands(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from dispatcher_sdk.agents.cli import main as cli_main

    tick_events: list[Any] = []
    tick_ready = threading.Event()
    blocker = threading.Event()
    blocked_started = threading.Event()
    sessions_seen: list[str] = []

    def _cb(req: Any, port: Any) -> Any:
        if req.agent == "ticker":
            tick_events.append(req.input)
            tick_ready.set()
            return {"tick": req.input}
        if req.agent == "target":
            sessions_seen.append(str(req.session_id))
            if req.input == "hold":
                blocked_started.set()
                for _ in range(100):
                    if port.cancelled():
                        raise RuntimeError("cancelled")
                    if blocker.wait(0.02):
                        break
                return "held"
            res = port.call_tool("artifact_publish", {"name": "note", "value": {"summary": "secret_note"}})
            assert not res["isError"], res
            return {"echo": req.input, "session_id": req.session_id}
        return "ok"

    spec_path = tmp_path / "agents.yaml"
    spec_path.write_text(
        """
schema_version: 1
agents:
  ticker:
    runtime: { name: callable }
    trigger: { mode: schedule, interval_seconds: 1 }
  reader:
    runtime: { name: callable }
    can_invoke: [target]
  resumer:
    runtime: { name: callable }
    can_invoke: [target]
  canceller:
    runtime: { name: callable }
  outsider:
    runtime: { name: callable }
  target:
    runtime: { name: callable }
    output:
      declared:
        note: { path: note.txt, kind: json }
    access:
      read_artifacts: [reader]
      cancel: [canceller]
      resume: [resumer]
""",
        encoding="utf-8",
    )
    spec = ApplicationSpec.from_yaml(spec_path)
    state_dir = tmp_path / "acl_sched_state"

    with AgentApp(spec, state_dir=state_dir, adapters={"callable": CallableAgentAdapter(_cb)}) as app:
        assert tick_ready.wait(5.0), "schedule trigger did not dispatch initial invocation"
        status = app.triggers_status()
        assert status["paused"] is False
        assert "ticker" in status["targets"]
        assert app.pause_triggers() == {"paused": True}
        assert app.resume_triggers() == {"paused": False}
        assert len(tick_events) >= 1

        # 1. read_artifacts ACL (default-deny vs explicit allow)
        inv_art = app.invoke("target", "make_art", caller_agent="reader")
        inv_art.wait(timeout=5.0)
        with pytest.raises(PermissionError):
            app.read_artifacts(inv_art.invocation_id, caller_agent="outsider")
        with pytest.raises(PermissionError):
            inv_art.read_artifacts(caller_agent="canceller")
        arts = inv_art.read_artifacts(caller_agent="reader")
        assert arts["note"]["summary"] == "secret_note"

        # 2. resume ACL (default-deny vs explicit allow) + session continuity
        with pytest.raises(PermissionError):
            app.invoke("target", "try_resume", caller_agent="reader", resume_from=inv_art.invocation_id)
        resumed = app.invoke("target", "resumed_ok", caller_agent="resumer", resume_from=inv_art.invocation_id)
        out_resumed = resumed.wait(timeout=5.0)
        assert out_resumed["session_id"] == inv_art.snapshot["session_id"]

        # 3. cancel ACL (default-deny vs explicit allow)
        held = app.invoke("target", "hold")
        assert blocked_started.wait(5.0)
        with pytest.raises(PermissionError):
            held.cancel(caller_agent="reader")
        held.cancel(caller_agent="canceller")
        blocker.set()
        with pytest.raises(AgentExecutionError) as ce:
            held.wait(timeout=5.0)
        assert ce.value.completion_state == "cancelled"

    assert cli_main(["config", "show", str(spec_path), "--effective"]) == 0
    cfg_out = json.loads(capsys.readouterr().out)
    assert "ticker" in cfg_out["agents"] and "target" in cfg_out["agents"]

    assert cli_main(["inspect", "--state-dir", str(state_dir), "--agent", "target"]) == 0
    insp_out = json.loads(capsys.readouterr().out)
    assert len(insp_out["invocations"]) >= 3


def test_reasoning_bailian_custom_tools_exec_runner_workspace_and_large_payload(tmp_path: Path) -> None:
    from dispatcher_sdk.core.process_guard import ExecResult

    seen_requests: list[dict[str, Any]] = []
    turn_idx = {"n": 0}

    class _ReasoningSSEHandler(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            seen_requests.append(body)
            n = turn_idx["n"]
            turn_idx["n"] += 1
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            if n == 0:
                chunks = [
                    {
                        "choices": [
                            {
                                "delta": {
                                    "reasoning_content": "step-1-think",
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": "tc_1",
                                            "function": {"name": "custom_echo", "arguments": '{"msg": "hi"}'},
                                        }
                                    ],
                                }
                            }
                        ]
                    },
                    {"choices": [{"finish_reason": "tool_calls"}], "usage": {"prompt_tokens": 12, "completion_tokens": 8}},
                ]
            else:
                chunks = [
                    {"choices": [{"delta": {"reasoning_content": "step-2-think", "content": "X" * 20_000}}]},
                    {"choices": [{"finish_reason": "stop"}], "usage": {"prompt_tokens": 20, "completion_tokens": 30}},
                ]
            for ch in chunks:
                self.wfile.write(f"data: {json.dumps(ch)}\n\n".encode("utf-8"))
            self.wfile.write(b"data: [DONE]\n\n")

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _ReasoningSSEHandler)
    srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_thread.start()

    ws_root = (tmp_path / "ws_root").resolve()
    ws_a = ws_root / "proj_a"
    ws_b = ws_root / "proj_b"
    ws_a.mkdir(parents=True)
    ws_b.mkdir(parents=True)
    prompt_file = tmp_path / "large_prompt.txt"
    prompt_file.write_text("P" * 22_000, encoding="utf-8")

    runner_calls: list[Path] = []
    custom_contexts: list[dict[str, Any]] = []

    def _custom_exec_runner(cmd: Any, *, cwd: Any, **kwargs: Any) -> ExecResult:
        runner_calls.append(Path(cwd).resolve())
        return ExecResult(
            returncode=0,
            stdout=f"ran:{cmd}@{Path(cwd).name}",
            stderr="",
            duration_seconds=0.01,
            timed_out=False,
            cancelled=False,
            reaped=True,
            reap_state="reaped",
        )

    def _tool_echo(args: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
        custom_contexts.append(dict(ctx))
        return {"echoed": args["msg"], "ws": ctx["workspace"]}

    def _tool_runner_bridge(args: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
        res = _custom_exec_runner(args["cmd"], cwd=ctx["workspace"])
        return {"stdout": res.stdout, "rc": res.returncode}

    def _hidden_tool(args: dict[str, Any]) -> dict[str, Any]:
        return {"should_not_appear": True}

    custom_tools = {
        "custom_echo": {
            "description": "Echo msg with context workspace",
            "parameters": {"type": "object", "properties": {"msg": {"type": "string"}}, "required": ["msg"]},
            "handler": _tool_echo,
        },
        "custom_cmd": {
            "description": "Run custom command",
            "parameters": {"type": "object", "properties": {"cmd": {"type": "string"}}, "required": ["cmd"]},
            "handler": _tool_runner_bridge,
        },
        "hidden_tool": {
            "description": "Filtered out",
            "parameters": {"type": "object", "properties": {}},
            "handler": _hidden_tool,
        },
    }

    try:
        client = StdlibSSEClient(base_url=f"http://127.0.0.1:{srv.server_address[1]}", api_key="test-key")
        wire, model_id, _base, _key = client._resolve_endpoint("bailian/deepseek-v4-flash-0731")
        assert wire == "openai" and model_id == "deepseek-v4-flash-0731"

        spec = ApplicationSpec(
            {
                "coder": {
                    "runtime": {"name": "bash", "model": "bailian/deepseek-v4-flash-0731", "reasoning": "medium"},
                    "tools": {"shell": True},
                    "session": {"mode": "keyed", "key": "task_id"},
                },
                "runner_role": {
                    "runtime": {"name": "callable"},
                },
            }
        )

        def _runner_cb(req: Any, port: Any) -> RuntimeResult:
            r = port.exec_supervised("echo ok")
            return RuntimeResult(output={"stdout": r.stdout, "ws": str(req.workspace)})

        with AgentApp(
            spec,
            state_dir=tmp_path / "state",
            workspace_roots=[ws_root],
            model_client=client,
            adapters={"callable": CallableAgentAdapter(_runner_cb)},
            custom_tools=custom_tools,
            exec_runner=_custom_exec_runner,
        ) as app:
            inv = app.invoke(
                "coder",
                {"task_id": "t1", "_prompt_file": str(prompt_file)},
                workspace=ws_a,
                metadata={"enabled_tools": ["custom_echo"], "max_output_tokens": 1234},
            )
            out = inv.wait(timeout=10.0)
            assert out == "X" * 20_000
            assert len(seen_requests) == 2
            assert seen_requests[0]["max_tokens"] == 1234
            tool_names = {t["function"]["name"] for t in seen_requests[0]["tools"]}
            assert "custom_echo" in tool_names and "hidden_tool" not in tool_names
            assert "P" * 22_000 in seen_requests[0]["messages"][1]["content"]
            second_msgs = seen_requests[1]["messages"]
            asst_msgs = [m for m in second_msgs if m.get("role") == "assistant"]
            assert asst_msgs and asst_msgs[0].get("reasoning_content") == "step-1-think"
            assert custom_contexts and Path(custom_contexts[0]["workspace"]) == ws_a
            # Offloaded output marker stays small in SQLite while decoded transparently
            inv_row = app.get_invocation(inv.invocation_id)
            assert inv_row is not None and inv_row["output"] == "X" * 20_000

            with pytest.raises(ValueError, match="workspace mismatch"):
                app.invoke("coder", {"task_id": "t1"}, resume_from=inv.invocation_id, workspace=ws_b)
            with pytest.raises(PermissionError):
                app.invoke("coder", "bad", workspace=tmp_path)

            run_out = app.invoke("runner_role", "go", workspace=ws_b).wait(timeout=10.0)
            assert run_out["stdout"] == "ran:echo ok@proj_b"
            assert runner_calls and runner_calls[-1] == ws_b
    finally:
        srv.shutdown()
        srv.server_close()


def test_opencode_adapter_discovers_spawned_server_url(tmp_path: Path) -> None:
    from dispatcher_sdk.adapters.opencode import OpenCodeAdapter

    seen_prompts: list[dict[str, Any]] = []
    srv_holder: list[ThreadingHTTPServer] = []

    fake_bin = tmp_path / "opencode"
    fake_bin.write_text(
        f"""#!{sys.executable}
import http.server, json, sys

class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n).decode("utf-8"))
        out = {{"output": {{"echo": body["prompt"], "mcp": body.get("mcp_servers")}}, "session_id": body.get("session_id") or "s-oc"}}
        raw = json.dumps(out).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
print(f"listening on http://127.0.0.1:{{s.server_address[1]}}", flush=True)
s.serve_forever()
""",
        encoding="utf-8",
    )
    fake_bin = executable_python_script(fake_bin)
    assert not srv_holder and not seen_prompts

    spec = ApplicationSpec(
        {
            "oc": {"runtime": {"name": "opencode", "model": "openai/gpt-5"}},
            "oc_bad": {"runtime": {"name": "opencode_fail", "model": "openai/gpt-5"}},
        }
    )
    fail_bin = tmp_path / "opencode_fail"
    fail_bin.write_text(f"#!{sys.executable}\nimport sys\nsys.exit(1)\n", encoding="utf-8")
    fail_bin = executable_python_script(fail_bin)
    adapter = OpenCodeAdapter(executable=str(fake_bin), mcp_servers={"dec": {"type": "http"}})
    bad_adapter = OpenCodeAdapter(executable=str(fail_bin))
    with AgentApp(
        spec,
        state_dir=tmp_path / "oc_state",
        adapters={"opencode": adapter, "opencode_fail": bad_adapter},
    ) as app:
        res = app.ask("oc", "real-prompt", timeout=10.0)
        assert res == {"echo": "real-prompt", "mcp": {"dec": {"type": "http"}}}
        with pytest.raises(AgentExecutionError, match="opencode server exited prematurely"):
            app.ask("oc_bad", "fail-prompt", timeout=10.0)


def test_file_tools_nested_write_delete_and_bash_final_text_with_decision_tool(tmp_path: Path) -> None:
    from dispatcher_sdk.agents.files import FileTools

    ws_rw = (tmp_path / "rw").resolve()
    ws_ro = (tmp_path / "ro").resolve()
    ws_rw.mkdir(parents=True)
    ws_ro.mkdir(parents=True)
    (ws_ro / "keep.txt").write_text("keep\n", encoding="utf-8")

    ft_rw = FileTools(ws_rw, {"mode": "tools", "read": ["."], "write": ["."]})
    if not FileTools._supported():
        with pytest.raises(NotImplementedError, match="unavailable on this platform"):
            ft_rw.write("new_dir/sub/File.java", "class File {}")
    else:
        wr = ft_rw.write("new_dir/sub/File.java", "class File {}\n")
        assert wr["bytes_written"] > 0
        assert (ws_rw / "new_dir" / "sub" / "File.java").read_text(encoding="utf-8") == "class File {}\n"
        dl = ft_rw.delete("new_dir/sub/File.java")
        assert dl == {"path": "new_dir/sub/File.java", "deleted": True}
        assert not (ws_rw / "new_dir" / "sub" / "File.java").exists()

        ft_ro = FileTools(ws_ro, {"mode": "tools", "read": ["."], "write": []})
        with pytest.raises(PermissionError):
            ft_ro.delete("keep.txt")
        assert (ws_ro / "keep.txt").is_file()

    class _DecisionPlusTextClient:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None, max_output_tokens=None):
            tool_names = {t["name"] for t in tools}
            assert "file_delete" in tool_names
            has_tool_reply = any(m.get("role") == "tool" for m in messages)
            if not has_tool_reply:
                return ModelTurnResponse(
                    tool_calls=[ToolCallRequest(id="d1", name="submit_decision", arguments={"action": "rework"})],
                    input_tokens=10,
                    output_tokens=5,
                )
            return ModelTurnResponse(text='{"action":"continue","reason":"checked"}', input_tokens=15, output_tokens=8)

    spec = ApplicationSpec(
        {
            "sup": {
                "runtime": {"name": "bash", "model": "openai/gpt-5"},
                "files": {"mode": "tools", "read": ["."], "write": [".modport"]},
                "tools": {"shell": False},
            }
        }
    )
    custom_tools = {
        "submit_decision": {
            "description": "Record rework decision",
            "parameters": {"type": "object", "properties": {"action": {"type": "string"}}},
            "handler": lambda args: {"isError": False, "decision": {"action": args["action"]}, "value": {"accepted": True}},
        }
    }
    with AgentApp(
        spec,
        state_dir=tmp_path / "state_dec",
        workspace_roots=[ws_rw],
        model_client=_DecisionPlusTextClient(),
        custom_tools=custom_tools,
    ) as app:
        res = app.invoke("sup", "investigate", workspace=ws_rw).wait(timeout=10.0)
        assert res == '{"action":"continue","reason":"checked"}'


def test_stdlib_sse_client_retries_429_unwraps_dbos_error_and_wal_mode(tmp_path: Path) -> None:
    from dispatcher_sdk.core.errors import AdapterError

    attempts = {"count": 0, "mode": "recover"}

    class _RateLimitHandler(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            attempts["count"] += 1
            if attempts["mode"] == "recover" and attempts["count"] <= 2:
                body = json.dumps(
                    {
                        "code": "Throttling.BurstRate" if attempts["count"] == 1 else "rate_limit_exceeded",
                        "message": "rate limited",
                    }
                ).encode("utf-8")
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", "0.01")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if attempts["mode"] == "bad_request":
                body = json.dumps({"error": {"code": "invalid_request_error"}}).encode("utf-8")
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if attempts["mode"] == "always_429":
                body = json.dumps({"error": {"code": "rate_limit_exceeded", "message": "rate-limit"}}).encode("utf-8")
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", "0.01")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"RECOVERED_OK"},"finish_reason":"stop"}]}\n\n')
            self.wfile.write(b"data: [DONE]\n\n")

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _RateLimitHandler)
    port = srv.server_port
    thr = threading.Thread(target=srv.serve_forever, daemon=True)
    thr.start()
    try:
        # 1. Transient 429 recovers transparently on retry
        client = StdlibSSEClient(
            base_url=f"http://127.0.0.1:{port}",
            api_key="k",
            max_retries=4,
            retry_base_delay=0.01,
            retry_max_delay=0.05,
        )
        res = client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/gpt-5")
        assert res.text == "RECOVERED_OK"
        assert attempts["count"] == 3

        # 2. HTTP 400 fails immediately without retrying
        attempts["count"] = 0
        attempts["mode"] = "bad_request"
        with pytest.raises(AdapterError, match="LLM HTTP 400"):
            client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/gpt-5")
        assert attempts["count"] == 1

        # 3. Backoff respects cancel_check promptly
        attempts["count"] = 0
        attempts["mode"] = "always_429"
        cancel_client = StdlibSSEClient(
            base_url=f"http://127.0.0.1:{port}",
            api_key="k",
            max_retries=3,
            retry_base_delay=5.0,
            retry_max_delay=10.0,
        )
        cancelled = {"flag": False}

        def _check_cancel() -> bool:
            if attempts["count"] >= 1:
                cancelled["flag"] = True
            return cancelled["flag"]

        t0 = time.monotonic()
        with pytest.raises(RuntimeError, match="cancelled"):
            cancel_client.complete_turn(
                [{"role": "user", "content": "hi"}],
                [],
                model="openai/gpt-5",
                cancel_check=_check_cancel,
            )
        assert time.monotonic() - t0 < 2.0

        # 4. Exhausted retries through BashHarnessAdapter + DBOS unwrap real LLM HTTP 429 error & use SQLite WAL
        fast_fail_client = StdlibSSEClient(
            base_url=f"http://127.0.0.1:{port}",
            api_key="k",
            max_retries=1,
            retry_base_delay=0.01,
            retry_max_delay=0.02,
        )
        spec = ApplicationSpec({"coder": {"runtime": {"name": "bash", "model": "openai/gpt-5"}}})
        with AgentApp(spec, state_dir=tmp_path / "st_wal_429", model_client=fast_fail_client) as app:
            with app.db.connect() as conn:
                jm = conn.exec_driver_sql("PRAGMA journal_mode").scalar()
            assert str(jm).lower() == "wal"
            inv = app.invoke("coder", "hello")
            with pytest.raises(AgentExecutionError, match="LLM HTTP 429"):
                inv.wait(timeout=10.0)
            row = app.get_invocation(inv.invocation_id)
            assert row is not None
            assert row["state"] == "failed"
            assert "LLM HTTP 429" in str((row.get("error") or {}).get("message") or "")
            assert "DBOS Error 7" not in str((row.get("error") or {}).get("message") or "")
    finally:
        srv.shutdown()
        srv.server_close()


def test_phase1_d1_top_level_session_mode_new_and_supervisor_passthrough(tmp_path: Path) -> None:
    from dispatcher_sdk.workflows import Role, SupervisionPolicy, WorkflowEngine, step, workflow
    from dispatcher_sdk.workflows._supervision import invoke_supervisor

    seen_messages_by_call: list[list[dict[str, Any]]] = []

    class _SupClient:
        def complete_turn(self, messages: Any, tools: Any, **kw: Any) -> ModelTurnResponse:
            seen_messages_by_call.append([dict(m) for m in messages])
            if messages[-1].get("role") == "user":
                return ModelTurnResponse(
                    text="",
                    tool_calls=[
                        ToolCallRequest(
                            id="tc-sup-ok",
                            name="submit_decision",
                            arguments={"action": "retry", "reason": "retry once"},
                        )
                    ],
                )
            return ModelTurnResponse(text="", tool_calls=[])

    spec = ApplicationSpec.from_mapping(
        {
            "defaults": {
                "runtime": {"name": "bash", "model": "openai/gpt-5"},
                "session": {"mode": "keyed"},
            },
            "agents": {
                "escalation_audit": {
                    "tools": {"shell": False},
                    "reworkable": False,
                    "session_mode": "new",
                }
            },
        }
    )
    sup_role = Role("escalation_audit", reworkable=False, session_mode="new")

    @step(name="noop_step")
    def noop_step() -> dict[str, Any]:
        return {"ok": True}

    @workflow(
        name="sup_sess_wf",
        supervision=SupervisionPolicy(supervisor=sup_role, escalation_supervisor=sup_role),
    )
    async def sup_sess_wf() -> Any:
        return noop_step()

    with AgentApp(spec, state_dir=tmp_path / "st_d1", model_client=_SupClient()) as app:
        # Direct AgentApp.invoke without explicit session_mode honors top-level cfg["session_mode"] == "new"
        i1 = app.invoke("escalation_audit", {"incident": 1}, metadata={"decision_context": {"kind": "supervision"}})
        i1.wait(timeout=10.0)
        i2 = app.invoke("escalation_audit", {"incident": 2}, metadata={"decision_context": {"kind": "supervision"}})
        i2.wait(timeout=10.0)
        r1 = app.get_invocation(i1.invocation_id)
        r2 = app.get_invocation(i2.invocation_id)
        assert r1 is not None and r2 is not None
        assert r1["session_id"] != r2["session_id"]
        assert ":new:" in str(r1["session_id"]) and ":new:" in str(r2["session_id"])

        # invoke_supervisor also preserves session_mode="new" across consecutive calls
        seen_messages_by_call.clear()
        eng = WorkflowEngine(tmp_path / "sdk_d1", agent_app=app, enable_dbos=False)
        try:
            eng.store.create_or_get_run("r-sup-d1", "sup_sess_wf", {})
            d_a = invoke_supervisor(
                eng,
                sup_role,
                {"kind": "escalation_audit", "run_id": "r-sup-d1", "ticket_id": "t1", "marker": "FIRST_INCIDENT"},
                allowed_targets=[],
            )
            d_b = invoke_supervisor(
                eng,
                sup_role,
                {"kind": "escalation_audit", "run_id": "r-sup-d1", "ticket_id": "t1", "marker": "SECOND_INCIDENT"},
                allowed_targets=[],
            )
            assert d_a.action == "retry" and d_b.action == "retry"
            invs = [x for x in app.list_invocations(agent="escalation_audit") if x.get("run_id") == "r-sup-d1"]
            assert len(invs) == 2
            assert invs[0]["session_id"] != invs[1]["session_id"]
            # Second supervisor invocation's initial complete_turn must NOT contain FIRST_INCIDENT history
            second_call_first_turn = seen_messages_by_call[2]
            serialized_second = json.dumps(second_call_first_turn, ensure_ascii=False)
            assert "SECOND_INCIDENT" in serialized_second
            assert "FIRST_INCIDENT" not in serialized_second
        finally:
            eng.close()


def test_phase1_d2_submit_decision_preserves_targets_and_multi_unit_rework(tmp_path: Path) -> None:
    from dispatcher_sdk.agents.host_services import HostToolGateway
    from dispatcher_sdk.workflows.contracts import Decision
    from dispatcher_sdk.workflows.convergence import apply_unified_decision
    from dispatcher_sdk.workflows.store import WorkflowStore

    gw = HostToolGateway(
        invocation_id="inv-1",
        agent="code_review",
        run_id="run-1",
        file_tools=None,
        scoped_knowledge=None,
        declared_artifacts={},
        on_publish_artifact=lambda _n, _v: {},
    )
    out = gw.call_tool(
        "submit_decision",
        {
            "action": "rework",
            "target": "coder[a]",
            "targets": ["coder[a]", "coder[b]"],
            "instructions": "fix both units",
        },
    )
    assert out["isError"] is False
    assert out["decision"]["targets"] == ["coder[a]", "coder[b]"]
    assert out["decision"]["target"] == "coder[a]"

    # Omitted target backfills from targets[0]
    out_backfill = gw.call_tool(
        "submit_decision",
        {"action": "rework", "targets": ["coder[x]", "coder[y]"], "instructions": "fix xy"},
    )
    assert out_backfill["isError"] is False
    assert out_backfill["decision"]["target"] == "coder[x]"
    assert out_backfill["decision"]["targets"] == ["coder[x]", "coder[y]"]

    # Invalid targets rejected cleanly
    bad = gw.call_tool("submit_decision", {"action": "rework", "targets": ["coder[a]", ""]})
    assert bad["isError"] is True

    # End-to-end with apply_unified_decision marks both units pending with rework_feedback
    from dispatcher_sdk.workflows import WorkflowEngine

    eng = WorkflowEngine(tmp_path / "sdk_d2", enable_dbos=False)
    try:
        store = eng.store
        store.create_or_get_run("r1", "wf", {})
        for key in ("a", "b"):
            tid = f"dev/coder[{key}]"
            store.register_or_invalidate_ticket(
                run_id="r1",
                ticket_id=tid,
                scope_path="dev",
                role="coder",
                instance_key=key,
                kind="role",
                reworkable=True,
                owner_loop_key=None,
                input_digest=f"in-{key}",
                input_lineage=[],
                payload={},
            )
            store.settle_ticket(
                run_id="r1",
                ticket_id=tid,
                rev=1,
                role="coder",
                instance_key=key,
                input_digest=f"in-{key}",
                input_lineage=[],
                data={"ok": True},
                artifacts={},
                git_commit=None,
                invocation_id=f"inv-{key}",
                session_id=f"sess-{key}",
            )
        dec = Decision.coerce(out["decision"])
        assert dec.targets == ("coder[a]", "coder[b]")
        apply_unified_decision(
            store,
            run_id="r1",
            decision_key="rev:1",
            source_kind="review",
            reviewer_ticket_id="dev/code_review",
            decision=dec,
            allowed_target_ids=["dev/coder[a]", "dev/coder[b]"],
        )
        t_a = store.get_ticket("r1", "dev/coder[a]")
        t_b = store.get_ticket("r1", "dev/coder[b]")
        assert t_a is not None and t_b is not None
        assert t_a["state"] == "pending" and t_b["state"] == "pending"
        assert t_a["rework_feedback"] and "fix both units" in json.dumps(t_a["rework_feedback"])
        assert t_b["rework_feedback"] and "fix both units" in json.dumps(t_b["rework_feedback"])
    finally:
        eng.close()


def test_phase1_d6_d7_anthropic_protocol_refusal_thinking_compaction_and_truncation(tmp_path: Path) -> None:
    from dispatcher_sdk.agents._context import compact_messages_for_budget
    from dispatcher_sdk.agents._sse_protocol import to_anthropic_messages
    from dispatcher_sdk.core.errors import AdapterError

    seen_bodies: list[dict[str, Any]] = []
    scenario = {"mode": "thinking_sse", "calls": 0}

    class _AnthropicD6Handler(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def do_POST(self) -> None:
            scenario["calls"] += 1
            length = int(self.headers.get("Content-Length", "0"))
            seen_bodies.append(json.loads(self.rfile.read(length).decode("utf-8")))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            if scenario["mode"] == "refusal":
                events = [
                    {"type": "message_start", "message": {"usage": {"input_tokens": 12}}},
                    {"type": "message_delta", "delta": {"stop_reason": "refusal"}, "usage": {"output_tokens": 0}},
                    {"type": "message_stop"},
                ]
            else:
                events = [
                    {
                        "type": "message_start",
                        "message": {
                            "usage": {
                                "input_tokens": 20,
                                "cache_creation_input_tokens": 150,
                                "cache_read_input_tokens": 300,
                            }
                        },
                    },
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}},
                    {"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "Step 1. "}},
                    {"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig-abc"}},
                    {"type": "content_block_start", "index": 1, "content_block": {"type": "redacted_thinking", "data": "enc-xyz"}},
                    {"type": "content_block_start", "index": 2, "content_block": {"type": "text", "text": ""}},
                    {"type": "content_block_delta", "index": 2, "delta": {"type": "text_delta", "text": "Final answer"}},
                    {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 42}},
                    {"type": "message_stop"},
                ]
            payload = "".join(f"data: {json.dumps(e)}\n\n" for e in events)
            self.wfile.write(payload.encode("utf-8"))

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _AnthropicD6Handler)
    thr = threading.Thread(target=srv.serve_forever, daemon=True)
    thr.start()
    try:
        client = StdlibSSEClient(
            base_url=f"http://127.0.0.1:{srv.server_port}",
            api_key="ant-key",
            max_retries=4,
            retry_base_delay=0.01,
        )
        resp = client.complete_turn(
            [{"role": "system", "content": "sys"}, {"role": "user", "content": "solve"}],
            [
                {"name": "t1", "description": "first", "parameters": {"type": "object"}},
                {"name": "t2", "description": "second", "parameters": {"type": "object"}},
            ],
            model="anthropic/claude-opus-4-6",
            reasoning="xhigh",
        )
        sent = seen_bodies[-1]
        assert sent["system"] == [{"type": "text", "text": "sys", "cache_control": {"type": "ephemeral"}}]
        assert "cache_control" not in sent["tools"][0]
        assert sent["tools"][1]["cache_control"] == {"type": "ephemeral"}
        assert sent["thinking"] == {"type": "adaptive"}
        assert sent["output_config"] == {"effort": "max"}
        assert resp.cache_creation_input_tokens == 150
        assert resp.cache_read_input_tokens == 300
        assert resp.reasoning_content == "Step 1. "
        assert resp.thinking_blocks == [
            {"type": "thinking", "thinking": "Step 1. ", "signature": "sig-abc"},
            {"type": "redacted_thinking", "data": "enc-xyz"},
        ]

        # Round-trip thinking_blocks & tool_result is_error in to_anthropic_messages
        _, conv = to_anthropic_messages(
            [
                {"role": "user", "content": "q"},
                {
                    "role": "assistant",
                    "content": "calling tool",
                    "thinking_blocks": resp.thinking_blocks,
                    "tool_calls": [{"id": "tc1", "type": "function", "function": {"name": "t1", "arguments": "{}"}}],
                },
                {"role": "tool", "tool_call_id": "tc1", "content": "failed!", "is_error": True},
            ]
        )
        assert conv[1]["content"][0] == {"type": "thinking", "thinking": "Step 1. ", "signature": "sig-abc"}
        assert conv[1]["content"][1] == {"type": "redacted_thinking", "data": "enc-xyz"}
        assert conv[1]["content"][2] == {"type": "text", "text": "calling tool"}
        assert conv[1]["content"][3]["type"] == "tool_use"
        assert conv[2]["content"][0]["is_error"] is True

        # Refusal fails immediately without retry storm
        scenario["mode"] = "refusal"
        scenario["calls"] = 0
        with pytest.raises(AdapterError) as exc_info:
            client.complete_turn([{"role": "user", "content": "refuse"}], [], model="anthropic/claude-opus-4-6")
        assert exc_info.value.code == "llm_refusal"
        assert scenario["calls"] == 1
    finally:
        srv.shutdown()
        srv.server_close()

    # D7: compact_messages_for_budget protects retained recent turns carrying thinking_blocks
    signed_tb = [{"type": "thinking", "thinking": "secret signed reasoning", "signature": "sig-keep"}]
    msgs_to_compact: list[dict[str, Any]] = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "init"},
        {"role": "assistant", "content": "old " * 800, "reasoning_content": "old rc " * 800},
        {"role": "user", "content": "old followup " * 800},
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "secret signed reasoning",
            "thinking_blocks": signed_tb,
            "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "t", "arguments": "{}"}}],
        },
        {"role": "tool", "tool_call_id": "c1", "content": "ok"},
        {"role": "user", "content": "next"},
    ]
    compacted, did = compact_messages_for_budget(msgs_to_compact, max_input_tokens=1500, reserved_tokens=200)
    assert did is True
    signed_msgs = [m for m in compacted if m.get("thinking_blocks")]
    assert len(signed_msgs) == 1
    assert signed_msgs[0]["thinking_blocks"] == signed_tb
    assert signed_msgs[0]["content"] == ""

    # D6.4 + D7.1: BashHarness preserves messages[0] across session reuse, never leaks reasoning_content into
    # assistant content, records tool is_error, continues boundedly on truncation, and raises AdapterError when stuck
    class _StuckEmptyClient:
        def __init__(self) -> None:
            self.calls = 0

        def complete_turn(self, messages: Any, tools: Any, **kw: Any) -> ModelTurnResponse:
            self.calls += 1
            return ModelTurnResponse(text="", reasoning_content="hidden chain of thought", stop_reason="max_tokens")

    stuck_client = _StuckEmptyClient()
    spec_stuck = ApplicationSpec({"coder": {"runtime": {"name": "bash", "model": "openai/m"}}})
    with AgentApp(spec_stuck, state_dir=tmp_path / "st_stuck", model_client=stuck_client) as app:
        inv = app.invoke("coder", "do task")
        with pytest.raises(AgentExecutionError):
            inv.wait(timeout=10.0)
        assert stuck_client.calls == 3  # 1 initial + 2 bounded continuation nudges -> AdapterError
        row = app.get_invocation(inv.invocation_id)
        assert row is not None and row["state"] == "failed"
        assert (row.get("error") or {}).get("code") == "max_tokens_truncated"


def test_phase3_build_tool_specs_hides_empty_access_coordination_tools(tmp_path: Path) -> None:
    from dispatcher_sdk.agents._bash_session import _build_tool_specs
    from dispatcher_sdk.agents.ports import RuntimeRequest

    empty_access = {"invoke": [], "send": [], "read_artifacts": [], "cancel": [], "resume": []}
    req_empty = RuntimeRequest(
        invocation_id="inv-empty",
        agent="coder",
        config={"tools": {"shell": False}, "files": {"mode": "tools", "read": ["."]}, "access": empty_access},
        prompt="sys",
        input={"unit": "u1"},
        workspace=tmp_path,
        state_dir=tmp_path / "st",
        session_id=None,
        deadline=None,
        metadata={},
    )
    names_empty = {spec["name"] for spec in _build_tool_specs(req_empty)}
    assert not (names_empty & {"agent_call", "agent_send", "agent_wait", "agent_cancel"})

    req_explicit_false = RuntimeRequest(
        invocation_id="inv-false",
        agent="coder",
        config={"tools": {"shell": False}, "files": {"mode": "tools", "read": ["."]}, "access": empty_access},
        prompt="sys",
        input={"unit": "u1"},
        workspace=tmp_path,
        state_dir=tmp_path / "st",
        session_id=None,
        deadline=None,
        metadata={"allow_coordination": False},
    )
    names_false = {spec["name"] for spec in _build_tool_specs(req_explicit_false)}
    assert not (names_false & {"agent_call", "agent_send", "agent_wait", "agent_cancel"})

    req_with_send = RuntimeRequest(
        invocation_id="inv-send",
        agent="coder",
        config={"tools": {"shell": False}, "access": {**empty_access, "send": ["helper"]}},
        prompt="sys",
        input={"unit": "u1"},
        workspace=tmp_path,
        state_dir=tmp_path / "st",
        session_id=None,
        deadline=None,
        metadata={},
    )
    names_send = {spec["name"] for spec in _build_tool_specs(req_with_send)}
    assert {"agent_call", "agent_send", "agent_wait", "agent_cancel"} <= names_send

    req_with_meta = RuntimeRequest(
        invocation_id="inv-meta",
        agent="coder",
        config={"tools": {"shell": False}, "access": empty_access},
        prompt="sys",
        input={"unit": "u1"},
        workspace=tmp_path,
        state_dir=tmp_path / "st",
        session_id=None,
        deadline=None,
        metadata={"allow_coordination": True},
    )
    names_meta = {spec["name"] for spec in _build_tool_specs(req_with_meta)}
    assert {"agent_call", "agent_send", "agent_wait", "agent_cancel"} <= names_meta


def test_phase3_supervisor_fault_reworks_do_not_inflate_review_stagnant_rounds(tmp_path: Path) -> None:
    from dispatcher_sdk.workflows import Decision, StepContext, SupervisionPolicy, WorkflowContext, WorkflowEngine, step, workflow

    work_rev_seen: list[int] = []
    build_attempts = {"n": 0}
    review_attempts = {"n": 0}
    stagnant_before_review: list[int] = []

    @step(name="work_p3", reworkable=True)
    def work_p3(ctx: StepContext) -> dict[str, Any]:
        work_rev_seen.append(ctx.rev)
        return {"rev": ctx.rev}

    @step(name="build_p3")
    def build_p3(ctx: StepContext, work_snap: Any) -> dict[str, Any]:
        del ctx, work_snap
        build_attempts["n"] += 1
        if build_attempts["n"] <= 3:
            raise RuntimeError(f"compile_failed attempt #{build_attempts['n']}")
        return {"passed": True}

    def sup_p3(incident: dict[str, Any]) -> Decision:
        allowed = incident["allowed_rework_targets"]
        return Decision.rework(allowed[0]["ticket_id"], instructions="fix compile error")

    @step(name="rev_p3")
    def rev_p3(ctx: StepContext, build_snap: Any) -> Decision:
        del build_snap
        loop_row = eng.store.get_or_create_loop("r-p3-stag", "root/converge:loop_p3")
        stagnant_before_review.append(int(loop_row.get("stagnant_rounds") or 0))
        review_attempts["n"] += 1
        if review_attempts["n"] == 1:
            allowed = list((ctx.decision_context or {}).get("allowed_rework_targets") or ())
            return Decision.rework(allowed[0]["ticket_id"], instructions="one small polish after compile passed")
        return Decision.ok("verified")

    @workflow(name="p3_stag_wf", supervision=SupervisionPolicy(supervisor=sup_p3, max_retries=4))
    async def p3_stag_wf(ctx: WorkflowContext) -> dict[str, Any]:
        w = work_p3()
        for turn in ctx.converge("loop_p3", max_rounds=8, max_stagnant_rounds=2):
            ws = await w
            bs = await build_p3(ws)
            if await turn.decide(rev_p3, build_snap=bs):
                return {"work_revs": list(work_rev_seen), "build": bs.data}
        raise RuntimeError("unreachable")

    eng = WorkflowEngine(tmp_path / "wf_p3", enable_dbos=False)
    try:
        res = eng.run(p3_stag_wf, run_id="r-p3-stag", raise_on_park=False)
        assert res.status == "succeeded", f"status={res.status} error={res.error} parked={res.parked_report}"
        assert stagnant_before_review == [0, 1]
        assert build_attempts["n"] == 5
        assert review_attempts["n"] == 2
        assert work_rev_seen == [1, 2, 3, 4, 5]
    finally:
        eng.close()


def test_get_or_create_loop_persists_raised_max_rounds_for_supervisor_rework(tmp_path: Path) -> None:
    from dispatcher_sdk.workflows import Decision, StepContext, SupervisionPolicy, WorkflowContext, WorkflowEngine, step, workflow

    cap_box = {"max_rounds": 2}
    gate_calls = {"n": 0}

    @step(name="work_cap", reworkable=True)
    def work_cap(ctx: StepContext) -> dict[str, Any]:
        return {"rev": ctx.rev}

    @step(name="gate_cap")
    def gate_cap(ctx: StepContext, w_snap: Any) -> dict[str, Any]:
        del ctx, w_snap
        gate_calls["n"] += 1
        if gate_calls["n"] <= 2:
            raise RuntimeError(f"gate fail #{gate_calls['n']}")
        return {"ok": True}

    @step(name="rev_cap")
    def rev_cap(ctx: StepContext, g_snap: Any) -> Decision:
        del ctx, g_snap
        return Decision.ok("done")

    def sup_cap(incident: dict[str, Any]) -> Decision:
        if gate_calls["n"] == 1:
            return Decision.rework(incident["allowed_rework_targets"][0]["ticket_id"], instructions="fix 1")
        if cap_box["max_rounds"] == 2:
            return Decision.escalate("pause at round 2 before raising cap")
        return Decision.rework(incident["allowed_rework_targets"][0]["ticket_id"], instructions="fix 2 under raised cap")

    @workflow(name="cap_raise_wf", supervision=SupervisionPolicy(supervisor=sup_cap, max_retries=4))
    async def cap_raise_wf(ctx: WorkflowContext) -> dict[str, Any]:
        w = work_cap()
        for turn in ctx.converge("loop_cap", max_rounds=cap_box["max_rounds"], max_stagnant_rounds=2):
            ws = await w
            gs = await gate_cap(ws)
            if await turn.decide(rev_cap, g_snap=gs):
                return {"rev": ws.data["rev"]}
        raise RuntimeError("unreachable")

    eng = WorkflowEngine(tmp_path / "wf_cap", enable_dbos=False)
    try:
        r1 = eng.run(cap_raise_wf, run_id="r-cap-1", raise_on_park=False)
        assert r1.status == "parked_action_required"
        assert eng.store.get_or_create_loop("r-cap-1", "root/converge:loop_cap")["max_rounds"] == 2

        cap_box["max_rounds"] = 5
        eng.reopen_run("r-cap-1", reason="raise converge max_rounds to 5")
        r2 = eng.run(cap_raise_wf, run_id="r-cap-1", raise_on_park=False)
        assert r2.status == "succeeded", f"status={r2.status} error={r2.error} parked={r2.parked_report}"
        assert eng.store.get_or_create_loop("r-cap-1", "root/converge:loop_cap")["max_rounds"] == 5
    finally:
        eng.close()



