"""Regressions for bounded file_read, tool output capping, and deterministic context compaction."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from dispatcher_sdk.agents import AgentApp, AgentExecutionError, ApplicationSpec, ModelTurnResponse, ToolCallRequest
from dispatcher_sdk.agents._context import compact_messages_for_budget, estimate_messages_tokens
from dispatcher_sdk.agents.files import FileTools
from dispatcher_sdk.core.errors import AdapterError


def test_file_tools_read_bounded_head_tail_and_pagination(tmp_path: Path) -> None:
    if not FileTools._supported():
        pytest.skip("openat2 file tools unavailable on this platform")
    ws = (tmp_path / "ws").resolve()
    ws.mkdir(parents=True, mode=0o700)
    (ws / "small.txt").write_text("hello world\n", encoding="utf-8")

    # 5 MB log file with distinct start, middle, and end markers
    middle = ("M" * 99 + "\n") * 50_000  # 5,000,000 bytes
    big_content = "START_MARKER_001\n" + middle + "END_MARKER_999\n"
    (ws / "huge.log").write_text(big_content, encoding="utf-8")

    ft = FileTools(ws, {"mode": "tools", "read": ["."], "write": []})

    # 1. Small file returned verbatim
    text, meta = ft.read_bounded("small.txt")
    assert text == "hello world\n"
    assert meta["truncated"] is False
    assert meta["total_bytes"] == len("hello world\n")

    # 2. Huge file without offset returns bounded head+tail preserving both markers
    text, meta = ft.read_bounded("huge.log")
    assert meta["truncated"] is True
    assert meta["mode"] == "head_tail"
    assert meta["total_bytes"] == len(big_content)
    assert meta["omitted_bytes"] > 4_000_000
    assert "START_MARKER_001" in text
    assert "END_MARKER_999" in text
    assert len(text.encode("utf-8")) < 140 * 1024

    # 3. Explicit offset + limit paginates cleanly
    page1, m1 = ft.read_bounded("huge.log", offset=0, limit=1024)
    assert m1["truncated"] is True
    assert m1["offset"] == 0
    assert m1["returned_bytes"] == 1024
    assert m1["next_offset"] == 1024
    assert page1.startswith("START_MARKER_001\n")

    tail_start = len(big_content) - 64
    page_end, m_end = ft.read_bounded("huge.log", offset=tail_start, limit=1024)
    assert m_end["truncated"] is False
    assert m_end["eof"] is True
    assert "END_MARKER_999" in page_end

    # 4. Invalid arguments rejected
    with pytest.raises(ValueError):
        ft.read_bounded("small.txt", offset=-1)
    with pytest.raises(ValueError):
        ft.read_bounded("small.txt", limit=0)


def test_compact_messages_preserves_tool_call_pairing() -> None:
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "initial task"},
    ]
    for idx in range(12):
        cid = f"call_{idx}"
        messages.append(
            {
                "role": "assistant",
                "content": "",
                "reasoning_content": "R" * 4000,
                "tool_calls": [
                    {"id": cid, "type": "function", "function": {"name": "file_read", "arguments": '{"path":"a.txt"}'}}
                ],
            }
        )
        messages.append(
            {
                "role": "tool",
                "tool_call_id": cid,
                "name": "file_read",
                "content": f"TURN_{idx}_HEAD " + ("X" * 12000) + f" TURN_{idx}_TAIL",
            }
        )

    compacted, did = compact_messages_for_budget(messages, max_input_tokens=8000, reserved_tokens=1000)
    assert did is True
    assert estimate_messages_tokens(compacted) <= 8000

    # Verify every tool message follows its matching assistant tool_call_id and vice versa
    pending_ids: list[str] = []
    for msg in compacted:
        role = msg.get("role")
        if role == "assistant" and msg.get("tool_calls"):
            assert not pending_ids, f"unmatched prior tool calls: {pending_ids}"
            pending_ids = [tc["id"] for tc in msg["tool_calls"]]
        elif role == "tool":
            assert msg["tool_call_id"] in pending_ids, f"orphan tool reply {msg['tool_call_id']}"
            pending_ids.remove(msg["tool_call_id"])
        else:
            assert not pending_ids, f"non-tool message interrupted tool responses: {pending_ids}"
    assert not pending_ids


def test_bash_harness_bounds_huge_file_read_compacts_and_recovers_400(tmp_path: Path) -> None:
    if not FileTools._supported():
        pytest.skip("openat2 file tools unavailable on this platform")
    ws = (tmp_path / "ws").resolve()
    ws.mkdir(parents=True, mode=0o700)
    huge = "MODPORT_CLIENT_PREFLIGHT_START\n" + ("L" * 99 + "\n") * 45_000 + "CLIENT_PROBE_CLEAN_SHUTDOWN\n"
    (ws / "client-probe.log").write_text(huge, encoding="utf-8")

    observed_payload_chars: list[int] = []
    state = {"turn": 0, "emergency_triggered": False}

    class _MockClient:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None, max_output_tokens=None):
            total_chars = sum(len(str(m.get("content") or "")) for m in messages)
            observed_payload_chars.append(total_chars)
            has_tool = any(m.get("role") == "tool" for m in messages)
            if not has_tool:
                # Verify file_read tool schema advertises offset and limit
                fread = next(t for t in tools if t["name"] == "file_read")
                assert "offset" in fread["parameters"]["properties"]
                assert "limit" in fread["parameters"]["properties"]
                return ModelTurnResponse(
                    tool_calls=[
                        ToolCallRequest(id="c_file", name="file_read", arguments={"path": "client-probe.log"}),
                        ToolCallRequest(id="c_huge", name="huge_custom", arguments={}),
                    ],
                    input_tokens=500,
                    output_tokens=50,
                )
            # First time after tool calls, simulate provider rejecting input length once
            if not state["emergency_triggered"]:
                state["emergency_triggered"] = True
                raise AdapterError(
                    'LLM HTTP 400: {"error":{"code":"invalid_parameter_error","message":"Range of input length should be [1, 1000000]"}}',
                    code="llm_http_error",
                )
            tool_msgs = [str(m.get("content") or "") for m in messages if m.get("role") == "tool"]
            assert any("MODPORT_CLIENT_PREFLIGHT_START" in t for t in tool_msgs)
            return ModelTurnResponse(text="REVIEW_COMPLETED", input_tokens=1000, output_tokens=20)

    spec = ApplicationSpec(
        {
            "reviewer": {
                "runtime": {"name": "bash", "model": "openai/gpt-5"},
                "files": {"mode": "tools", "read": ["."], "write": []},
                "tools": {"shell": False},
            }
        }
    )
    custom_tools = {
        "huge_custom": {
            "description": "Returns oversized payload",
            "parameters": {"type": "object"},
            "handler": lambda _args: {"isError": False, "value": "BEGIN_CUSTOM " + ("Z" * 800_000) + " END_CUSTOM"},
        }
    }
    with AgentApp(
        spec,
        state_dir=tmp_path / "state",
        workspace_roots=[ws],
        model_client=_MockClient(),
        custom_tools=custom_tools,
    ) as app:
        out = app.invoke(
            "reviewer",
            "Inspect logs",
            workspace=ws,
            metadata={"max_input_tokens": 120_000, "compaction_reserved_tokens": 10_000},
        ).wait(timeout=15.0)
        assert out == "REVIEW_COMPLETED"

    # Both the 4.5 MB file and 800 KB custom output were bounded far below 1 MB
    assert max(observed_payload_chars) < 350_000
    assert state["emergency_triggered"] is True
    # Emergency compaction strictly shrunk the retry payload
    assert observed_payload_chars[-1] < observed_payload_chars[-2]


def test_bash_harness_does_not_dbos_retry_non_context_http_400(tmp_path: Path) -> None:
    calls = {"count": 0}

    class _BadReqClient:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None, max_output_tokens=None):
            calls["count"] += 1
            raise AdapterError(
                'LLM HTTP 400: {"error":{"code":"invalid_request_error","message":"bad tool schema"}}',
                code="llm_http_error",
            )

    spec = ApplicationSpec({"coder": {"runtime": {"name": "bash", "model": "openai/gpt-5"}}})
    with AgentApp(spec, state_dir=tmp_path / "state_400", model_client=_BadReqClient()) as app:
        with pytest.raises(AgentExecutionError, match="LLM HTTP 400"):
            app.invoke("coder", "hello").wait(timeout=10.0)
    assert calls["count"] == 1


def test_stdlib_sse_client_fails_fast_on_hard_quota_exhaustion_but_retries_burst_429() -> None:
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import json
    import threading
    from dispatcher_sdk.agents.model_client import StdlibSSEClient

    hard_calls = {"count": 0}
    burst_calls = {"count": 0}

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            if body.get("model") == "hard-quota":
                hard_calls["count"] += 1
                payload = json.dumps({
                    "error": {
                        "message": "Your token-plan 1-month quota has been exhausted. The quota will reset at 12-12 16:00:00 UTC.",
                        "type": "insufficient_quota",
                        "code": "insufficient_quota",
                    }
                }).encode("utf-8")
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", "120")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            burst_calls["count"] += 1
            if burst_calls["count"] == 1:
                payload = json.dumps({
                    "error": {"code": "Throttling.BurstRate", "message": "Request rate increased too quickly."}
                }).encode("utf-8")
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            ok_payload = json.dumps({
                "choices": [{"message": {"content": "RECOVERED"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5},
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(ok_payload)))
            self.end_headers()
            self.wfile.write(ok_payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_port}/v1"
        client = StdlibSSEClient(base_url=base, api_key="k", max_retries=3, retry_base_delay=0.01, retry_max_delay=0.02)
        with pytest.raises(AdapterError, match="1-month quota has been exhausted"):
            client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/hard-quota")
        assert hard_calls["count"] == 1

        resp = client.complete_turn([{"role": "user", "content": "hi"}], [], model="openai/burst-429")
        assert resp.text == "RECOVERED"
        assert burst_calls["count"] == 2
    finally:
        server.shutdown()
        server.server_close()


def test_bash_harness_does_not_dbos_retry_hard_quota_exhaustion(tmp_path: Path) -> None:
    calls = {"count": 0}

    class _QuotaClient:
        def complete_turn(self, messages, tools, *, model, reasoning=None, timeout_seconds=None, max_output_tokens=None):
            calls["count"] += 1
            raise AdapterError(
                'LLM HTTP 429: {"error":{"message":"Your token-plan 1-month quota has been exhausted. The quota will reset at 12-12 16:00:00 UTC.","type":"insufficient_quota","code":"insufficient_quota"}}',
                code="llm_http_error",
            )

    spec = ApplicationSpec({"coder": {"runtime": {"name": "bash", "model": "openai/gpt-5"}}})
    with AgentApp(spec, state_dir=tmp_path / "state_429_quota", model_client=_QuotaClient()) as app:
        with pytest.raises(AgentExecutionError, match="1-month quota has been exhausted"):
            app.invoke("coder", "hello").wait(timeout=10.0)
    assert calls["count"] == 1
