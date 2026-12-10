"""Anthropic SSE and non-streaming Messages API handler for StdlibSSEClient."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import re
import socket
import time
from typing import TYPE_CHECKING, Any

from ..core.errors import AdapterError
from ._context import sanitize_messages_for_wire
from ._sse_protocol import (
    _RetryableStreamError,
    _as_map,
    _close_http,
    _parse_json_object_body,
    _parse_sse_chunk,
    _parse_tool_call_args_strict,
    _read_body_with_deadline,
)

if TYPE_CHECKING:
    from .model_client import ModelTurnResponse


def stream_anthropic(
    client: Any,
    base: str,
    key: str | None,
    model_id: str,
    messages: Sequence[dict[str, Any]],
    tools: Sequence[dict[str, Any]],
    reasoning: str | None,
    timeout: float,
    max_output_tokens: int | None = None,
) -> ModelTurnResponse:
    """Execute one Anthropic `/v1/messages` SSE or JSON turn and return a ModelTurnResponse."""
    from .model_client import ModelTurnResponse, ToolCallRequest

    url = base if base.endswith("/messages") else (f"{base}/messages" if base.endswith("/v1") else f"{base}/v1/messages")
    headers = {
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        "anthropic-version": "2023-06-01",
        **client._extra_headers,
    }
    if key:
        headers["x-api-key"] = key
    sys_text, conv = client._to_anthropic_messages(sanitize_messages_for_wire(messages))
    eff_max_tokens = int(max_output_tokens) if max_output_tokens is not None else 4096
    payload: dict[str, Any] = {
        "model": model_id,
        "max_tokens": eff_max_tokens,
        "messages": conv,
        "stream": True,
    }
    if sys_text:
        payload["system"] = [{"type": "text", "text": sys_text, "cache_control": {"type": "ephemeral"}}]
    if tools:
        tool_defs: list[dict[str, Any]] = [
            {
                "name": t["name"],
                "description": t.get("description", ""),
                "input_schema": t.get("parameters", {"type": "object"}),
            }
            for t in tools
        ]
        tool_defs[-1]["cache_control"] = {"type": "ephemeral"}
        payload["tools"] = tool_defs
    if isinstance(reasoning, str) and reasoning.strip():
        eff_norm = reasoning.strip().lower()
        effort_map = {"minimal": "low", "low": "low", "medium": "medium", "high": "high", "xhigh": "max", "max": "max"}
        mapped_effort = effort_map.get(eff_norm)
        mid_lower = model_id.lower()
        if mapped_effort and re.search(
            r"claude-(?:[5-9]|(?:opus|sonnet|haiku)-[5-9]|(?:opus|sonnet)-4[.-]6|4[.-]6)",
            mid_lower,
        ):
            payload["thinking"] = {"type": "adaptive"}
            payload["output_config"] = {"effort": mapped_effort}
        elif mapped_effort and re.search(r"claude-(?:3[.-]7|4|(?:opus|sonnet|haiku)-4)", mid_lower) and eff_max_tokens > 2048:
            budget_map = {"low": 2048, "medium": 4096, "high": 8192, "max": 16384}
            payload["thinking"] = {
                "type": "enabled",
                "budget_tokens": min(budget_map[mapped_effort], max(1024, eff_max_tokens - 1024)),
            }
    if timeout <= 0.0:
        raise TimeoutError("invocation budget deadline exceeded")
    turn_deadline = time.monotonic() + timeout
    conn, resp = client._open_stream(url, headers, payload, timeout)
    text_parts: list[str] = []
    blocks: dict[int, dict[str, Any]] = {}
    in_tok = out_tok = cache_create_tok = cache_read_tok = 0
    stop_reason = "end_turn"
    saw_any_chunk = False
    saw_message_stop = False
    saw_stop_reason = False
    try:
        ctype = resp.getheader("Content-Type", "")
        if "text/event-stream" not in ctype.lower():
            doc = _parse_json_object_body(_read_body_with_deadline(conn, resp, turn_deadline))
            stop_reason_doc = str(doc.get("stop_reason") or "end_turn")
            if stop_reason_doc == "refusal":
                raise AdapterError("Upstream Anthropic refused request", code="llm_refusal")
            raw_content = doc.get("content") or ()
            if not isinstance(raw_content, (list, tuple)):
                raise _RetryableStreamError(
                    AdapterError("Malformed Anthropic response: content must be a list", code="llm_protocol_error")
                )
            tcalls_a: list[ToolCallRequest] = []
            thinking_blocks_a: list[dict[str, Any]] = []
            thinking_texts_a: list[str] = []
            for idx, cb in enumerate(raw_content):
                if not isinstance(cb, Mapping):
                    raise _RetryableStreamError(
                        AdapterError("Malformed Anthropic response: content block must be an object", code="llm_protocol_error")
                    )
                cb_type = cb.get("type")
                if cb_type == "text" and isinstance(cb.get("text"), str):
                    text_parts.append(cb["text"])
                elif cb_type == "thinking":
                    t_text = str(cb.get("thinking") or "")
                    tb_doc: dict[str, Any] = {"type": "thinking", "thinking": t_text}
                    if isinstance(cb.get("signature"), str) and cb["signature"]:
                        tb_doc["signature"] = cb["signature"]
                    thinking_blocks_a.append(tb_doc)
                    if t_text:
                        thinking_texts_a.append(t_text)
                elif cb_type == "redacted_thinking":
                    thinking_blocks_a.append({"type": "redacted_thinking", "data": str(cb.get("data") or "")})
                elif cb_type == "tool_use" and cb.get("name"):
                    raw_inp = cb.get("input")
                    tcalls_a.append(
                        ToolCallRequest(
                            id=str(cb.get("id") or f"call_{idx}"),
                            name=str(cb["name"]),
                            arguments=dict(raw_inp) if isinstance(raw_inp, Mapping) else {},
                        )
                    )
            usage = _as_map(doc.get("usage"))
            return ModelTurnResponse(
                text="".join(text_parts) if text_parts else None,
                tool_calls=tcalls_a,
                reasoning_content="\n".join(thinking_texts_a) if thinking_texts_a else None,
                input_tokens=int(usage.get("input_tokens") or 0),
                output_tokens=int(usage.get("output_tokens") or 0),
                cache_creation_input_tokens=int(usage.get("cache_creation_input_tokens") or 0),
                cache_read_input_tokens=int(usage.get("cache_read_input_tokens") or 0),
                thinking_blocks=thinking_blocks_a or None,
                stop_reason=stop_reason_doc,
            )

        for ev, data_str in client._iter_sse(conn, resp, turn_deadline):
            if data_str == "[DONE]":
                saw_message_stop = True
                break
            chunk = _parse_sse_chunk(ev, data_str)
            saw_any_chunk = True
            ev_type = ev or chunk.get("type")
            if ev_type == "message_stop":
                saw_message_stop = True
                break
            if ev_type == "message_start":
                msg_obj = _as_map(chunk.get("message"))
                u = _as_map(msg_obj.get("usage"))
                in_tok = int(u.get("input_tokens") or in_tok)
                cache_create_tok = int(u.get("cache_creation_input_tokens") or cache_create_tok)
                cache_read_tok = int(u.get("cache_read_input_tokens") or cache_read_tok)
            elif ev_type == "content_block_start":
                idx = int(chunk.get("index", 0))
                cb = _as_map(chunk.get("content_block"))
                cb_type = cb.get("type")
                if cb_type == "thinking":
                    blocks[idx] = {
                        "type": "thinking",
                        "thinking": str(cb.get("thinking") or ""),
                        "signature": str(cb.get("signature") or ""),
                    }
                elif cb_type == "redacted_thinking":
                    blocks[idx] = {"type": "redacted_thinking", "data": str(cb.get("data") or "")}
                elif cb_type == "text":
                    blocks[idx] = {"type": "text"}
                    if isinstance(cb.get("text"), str) and cb["text"]:
                        text_parts.append(cb["text"])
                else:
                    blocks[idx] = {"type": cb_type, "id": cb.get("id", f"call_{idx}"), "name": cb.get("name", ""), "json": ""}
            elif ev_type == "content_block_delta":
                idx = int(chunk.get("index", 0))
                delta = _as_map(chunk.get("delta"))
                d_type = delta.get("type")
                if d_type == "text_delta" and isinstance(delta.get("text"), str):
                    text_parts.append(delta["text"])
                elif d_type == "input_json_delta" and idx in blocks:
                    blocks[idx]["json"] += str(delta.get("partial_json") or "")
                elif d_type == "thinking_delta":
                    if idx not in blocks:
                        blocks[idx] = {"type": "thinking", "thinking": "", "signature": ""}
                    blocks[idx]["thinking"] = str(blocks[idx].get("thinking") or "") + str(delta.get("thinking") or "")
                elif d_type == "signature_delta":
                    if idx not in blocks:
                        blocks[idx] = {"type": "thinking", "thinking": "", "signature": ""}
                    blocks[idx]["signature"] = str(blocks[idx].get("signature") or "") + str(delta.get("signature") or "")
            elif ev_type == "message_delta":
                d = _as_map(chunk.get("delta"))
                if d.get("stop_reason"):
                    saw_stop_reason = True
                    stop_reason = str(d["stop_reason"])
                u = _as_map(chunk.get("usage"))
                in_tok = int(u.get("input_tokens") or in_tok)
                out_tok = int(u.get("output_tokens") or out_tok)
                cache_create_tok = int(u.get("cache_creation_input_tokens") or cache_create_tok)
                cache_read_tok = int(u.get("cache_read_input_tokens") or cache_read_tok)
    except (TimeoutError, socket.timeout) as exc:
        raise TimeoutError("invocation budget deadline exceeded") from exc
    finally:
        _close_http(conn, resp)

    if not saw_any_chunk:
        raise _RetryableStreamError(
            AdapterError("Upstream Anthropic SSE stream returned 0 chunks", code="llm_incomplete_response")
        )
    if not saw_message_stop and not saw_stop_reason:
        raise _RetryableStreamError(
            AdapterError("Upstream Anthropic SSE stream ended prematurely before completion", code="llm_incomplete_response")
        )
    if stop_reason == "refusal":
        raise AdapterError("Upstream Anthropic refused request", code="llm_refusal")

    thinking_blocks_sse: list[dict[str, Any]] = []
    thinking_texts_sse: list[str] = []
    for _idx, b in sorted(blocks.items()):
        btype = b.get("type")
        if btype == "thinking":
            t_val = str(b.get("thinking") or "")
            tb_entry: dict[str, Any] = {"type": "thinking", "thinking": t_val}
            if b.get("signature"):
                tb_entry["signature"] = str(b["signature"])
            thinking_blocks_sse.append(tb_entry)
            if t_val:
                thinking_texts_sse.append(t_val)
        elif btype == "redacted_thinking":
            thinking_blocks_sse.append({"type": "redacted_thinking", "data": str(b.get("data") or "")})

    tool_calls = [
        ToolCallRequest(id=str(b["id"]), name=str(b["name"]), arguments=_parse_tool_call_args_strict(str(b["json"])))
        for _idx, b in sorted(blocks.items())
        if b.get("type") == "tool_use" and b.get("name")
    ]
    if not tool_calls and not text_parts and not thinking_blocks_sse and stop_reason not in ("max_tokens", "length"):
        raise _RetryableStreamError(
            AdapterError("Upstream Anthropic SSE stream produced empty turn without tool_calls", code="llm_incomplete_response")
        )
    return ModelTurnResponse(
        text="".join(text_parts) if text_parts else None,
        tool_calls=tool_calls,
        reasoning_content="\n".join(thinking_texts_sse) if thinking_texts_sse else None,
        input_tokens=in_tok,
        output_tokens=out_tok,
        cache_creation_input_tokens=cache_create_tok,
        cache_read_input_tokens=cache_read_tok,
        thinking_blocks=thinking_blocks_sse or None,
        stop_reason=stop_reason,
    )
