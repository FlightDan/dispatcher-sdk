"""Pluggable ModelClient protocol and zero-dependency stdlib HTTP/SSE streaming client."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
import http.client
import json
import os
import random
import socket
import time
from typing import Any, Protocol
from urllib.parse import urlsplit

from ..core.errors import AdapterError, AdapterUnavailableError
from ._context import is_hard_quota_exhausted, sanitize_messages_for_wire
from ._sse_protocol import (
    _RETRYABLE_HTTP_STATUS,
    _RetryableStreamError,
    _apply_remaining_timeout,
    _close_http,
    _parse_json_args,
    _parse_json_object_body,
    _parse_retry_after,
    _parse_sse_chunk,
    _parse_tool_call_args_strict,
    _raise_if_provider_error,
    _read_body_with_deadline,
    to_anthropic_messages,
)

_PROVIDER_CONFIG: dict[str, tuple[str, tuple[str, ...], tuple[str, ...], str]] = {
    "openai": ("openai", ("OPENAI_API_KEY",), ("OPENAI_BASE_URL",), "https://api.openai.com"),
    "anthropic": ("anthropic", ("ANTHROPIC_API_KEY",), ("ANTHROPIC_BASE_URL",), "https://api.anthropic.com"),
    "deepseek": ("openai", ("DEEPSEEK_API_KEY",), ("DEEPSEEK_BASE_URL",), "https://api.deepseek.com"),
    "bailian": ("openai", ("BAILIAN_API_KEY", "DASHSCOPE_API_KEY"), ("BAILIAN_BASE_URL",), "https://dashscope.aliyuncs.com/compatible-mode/v1"),
    "openrouter": ("openai", ("OPENROUTER_API_KEY",), ("OPENROUTER_BASE_URL",), "https://openrouter.ai/api"),
    "groq": ("openai", ("GROQ_API_KEY",), ("GROQ_BASE_URL",), "https://api.groq.com/openai"),
    "xai": ("openai", ("XAI_API_KEY",), ("XAI_BASE_URL",), "https://api.x.ai"),
    "mistral": ("openai", ("MISTRAL_API_KEY",), ("MISTRAL_BASE_URL",), "https://api.mistral.ai"),
    "local": ("openai", (), ("LOCAL_BASE_URL", "OPENAI_BASE_URL"), "http://127.0.0.1:11434"),
    "ollama": ("openai", (), ("OLLAMA_BASE_URL", "OPENAI_BASE_URL"), "http://127.0.0.1:11434"),
}


@dataclass(frozen=True, slots=True)
class ToolCallRequest:
    id: str
    name: str
    arguments: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "name": self.name, "arguments": dict(self.arguments)}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ToolCallRequest:
        return cls(id=str(data["id"]), name=str(data["name"]), arguments=dict(data.get("arguments") or {}))


@dataclass(frozen=True, slots=True)
class ModelTurnResponse:
    text: str | None = None
    tool_calls: list[ToolCallRequest] = field(default_factory=list)
    reasoning_content: str | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    stop_reason: str = "end_turn"
    raw: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        doc: dict[str, Any] = {
            "text": self.text,
            "tool_calls": [tc.to_dict() for tc in self.tool_calls],
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "stop_reason": self.stop_reason,
        }
        if self.reasoning_content is not None:
            doc["reasoning_content"] = self.reasoning_content
        return doc

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ModelTurnResponse:
        rc = data.get("reasoning_content")
        return cls(
            text=data.get("text"),
            tool_calls=[ToolCallRequest.from_dict(tc) for tc in data.get("tool_calls") or ()],
            reasoning_content=rc if isinstance(rc, str) else None,
            input_tokens=int(data.get("input_tokens") or 0),
            output_tokens=int(data.get("output_tokens") or 0),
            stop_reason=str(data.get("stop_reason") or "end_turn"),
        )


class ModelClient(Protocol):
    """Thin swappable protocol for LLM turn completion (stdlib SSE default or external SDKs)."""

    def complete_turn(
        self,
        messages: Sequence[dict[str, Any]],
        tools: Sequence[dict[str, Any]],
        *,
        model: str,
        reasoning: str | None = None,
        timeout_seconds: float | None = None,
        max_output_tokens: int | None = None,
    ) -> ModelTurnResponse: ...


def _as_map(val: Any) -> Mapping[str, Any]:
    return val if isinstance(val, Mapping) else {}


def parse_model_spec(model: str) -> tuple[str, str]:
    if "/" in model:
        provider, model_id = model.split("/", 1)
        return provider.strip().lower(), model_id.strip()
    return "openai", model.strip()


class StdlibSSEClient:
    """Zero-dependency Python stdlib HTTP/SSE client supporting OpenAI and Anthropic streaming APIs."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        headers: Mapping[str, str] | None = None,
        default_timeout: float = 120.0,
        max_retries: int = 8,
        retry_base_delay: float = 2.0,
        retry_max_delay: float = 60.0,
    ) -> None:
        self._base_url = base_url
        self._api_key = api_key
        self._extra_headers = dict(headers or {})
        self._default_timeout = default_timeout
        self._max_retries = max(0, int(max_retries))
        self._retry_base_delay = max(0.0, float(retry_base_delay))
        self._retry_max_delay = max(0.0, float(retry_max_delay))

    def _resolve_endpoint(self, model: str) -> tuple[str, str, str, str | None]:
        provider, model_id = parse_model_spec(model)
        wire, key_vars, url_vars, default_base = _PROVIDER_CONFIG.get(
            provider, ("openai", (f"{provider.upper()}_API_KEY", "OPENAI_API_KEY"), (f"{provider.upper()}_BASE_URL", "OPENAI_BASE_URL"), "https://api.openai.com")
        )
        base = self._base_url
        if not base:
            for env_name in url_vars:
                if os.environ.get(env_name):
                    base = os.environ[env_name]
                    break
        base = (base or default_base).rstrip("/")
        key = self._api_key
        if key is None:
            for env_name in key_vars:
                if os.environ.get(env_name):
                    key = os.environ[env_name]
                    break
        if key is None and provider not in ("local", "ollama") and not self._base_url:
            raise AdapterUnavailableError(
                f"missing credentials for provider {provider!r}; set one of {key_vars}",
                code="missing_credentials",
            )
        return wire, model_id, base, key

    def _compute_backoff(self, attempt: int, *, retry_after: float | None) -> float:
        base = self._retry_base_delay * (2**attempt)
        delay = min(self._retry_max_delay, base)
        if retry_after is not None:
            delay = max(delay, min(retry_after, max(self._retry_max_delay, 120.0)))
        if self._retry_base_delay > 0.0 and delay > 0.0:
            delay *= random.uniform(0.85, 1.25)
            cap = max(self._retry_max_delay, retry_after or 0.0)
            delay = min(delay, min(cap, 120.0))
        return max(0.0, delay)

    @staticmethod
    def _sleep_until(delay: float, deadline: float, cancel_check: Callable[[], bool] | None) -> None:
        target = min(time.monotonic() + delay, deadline)
        while True:
            if cancel_check is not None and cancel_check():
                raise RuntimeError("invocation cancelled")
            rem = target - time.monotonic()
            if rem <= 0.0:
                break
            time.sleep(min(0.25, rem))

    def complete_turn(
        self,
        messages: Sequence[dict[str, Any]],
        tools: Sequence[dict[str, Any]],
        *,
        model: str,
        reasoning: str | None = None,
        timeout_seconds: float | None = None,
        max_output_tokens: int | None = None,
        cancel_check: Callable[[], bool] | None = None,
    ) -> ModelTurnResponse:
        wire, model_id, base, key = self._resolve_endpoint(model)
        total_timeout = float(timeout_seconds if timeout_seconds is not None else self._default_timeout)
        if total_timeout <= 0.0:
            raise TimeoutError("invocation budget deadline exceeded")
        deadline = time.monotonic() + total_timeout
        per_req_cap = max(self._default_timeout, 300.0)
        for attempt in range(self._max_retries + 1):
            if cancel_check is not None and cancel_check():
                raise RuntimeError("invocation cancelled")
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise TimeoutError("invocation budget deadline exceeded")
            req_timeout = min(remaining, per_req_cap)
            try:
                if wire == "anthropic":
                    return self._stream_anthropic(base, key, model_id, messages, tools, reasoning, req_timeout, max_output_tokens)
                return self._stream_openai(base, key, model_id, messages, tools, reasoning, req_timeout, max_output_tokens)
            except _RetryableStreamError as exc:
                if attempt >= self._max_retries:
                    raise exc.cause from None
                delay = self._compute_backoff(attempt, retry_after=exc.retry_after)
                if time.monotonic() + delay >= deadline:
                    raise exc.cause from None
                self._sleep_until(delay, deadline, cancel_check)
            except (http.client.HTTPException, ConnectionError, TimeoutError, OSError) as exc:
                if (
                    attempt >= self._max_retries
                    or time.monotonic() >= deadline
                    or (isinstance(exc, TimeoutError) and remaining <= per_req_cap)
                ):
                    raise
                delay = self._compute_backoff(attempt, retry_after=None)
                if time.monotonic() + delay >= deadline:
                    raise
                self._sleep_until(delay, deadline, cancel_check)
        raise AdapterError("LLM request exhausted retries", code="llm_http_error")

    def _open_stream(self, full_url: str, headers: dict[str, str], payload: dict[str, Any], timeout: float) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
        if timeout <= 0.0:
            raise TimeoutError("invocation budget deadline exceeded")
        parsed = urlsplit(full_url)
        conn_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        assert parsed.hostname is not None
        conn = conn_cls(parsed.hostname, port, timeout=timeout)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            conn.request("POST", path, body=body, headers=headers)
            resp = conn.getresponse()
        except (TimeoutError, socket.timeout) as exc:
            conn.close()
            raise TimeoutError("invocation budget deadline exceeded") from exc
        except Exception:
            conn.close()
            raise
        if resp.status >= 400:
            err_body = resp.read(4096).decode("utf-8", errors="replace")
            retry_after = _parse_retry_after(resp.getheader("Retry-After"))
            resp.close()
            conn.close()
            err = AdapterError(f"LLM HTTP {resp.status}: {err_body}", code="llm_http_error")
            if resp.status in _RETRYABLE_HTTP_STATUS:
                if is_hard_quota_exhausted(err):
                    raise err
                if resp.status == 429 and retry_after is not None and retry_after > 600.0 and "quota" in err_body.lower():
                    raise err
                raise _RetryableStreamError(err, status=resp.status, retry_after=retry_after)
            raise err
        return conn, resp

    def _iter_sse(self, conn: http.client.HTTPConnection, resp: http.client.HTTPResponse, turn_deadline: float) -> Any:
        event_name: str | None = None
        data_lines: list[str] = []
        while True:
            _apply_remaining_timeout(conn, resp, turn_deadline)
            raw_line = resp.readline()
            if not raw_line:
                if data_lines:
                    yield event_name, "\n".join(data_lines)
                break
            line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
            if line == "":
                if data_lines:
                    yield event_name, "\n".join(data_lines)
                    event_name = None
                    data_lines = []
                continue
            if line.startswith(":"):
                continue
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip())

    def _stream_openai(
        self,
        base: str,
        key: str | None,
        model_id: str,
        messages: Sequence[dict[str, Any]],
        tools: Sequence[dict[str, Any]],
        reasoning: str | None,
        timeout: float,
        max_output_tokens: int | None = None,
    ) -> ModelTurnResponse:
        url = base if base.endswith("/chat/completions") else (f"{base}/chat/completions" if base.endswith("/v1") else f"{base}/v1/chat/completions")
        headers = {"Content-Type": "application/json", "Accept": "text/event-stream", **self._extra_headers}
        if key:
            headers["Authorization"] = f"Bearer {key}"
        payload: dict[str, Any] = {
            "model": model_id,
            "messages": sanitize_messages_for_wire(messages),
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if max_output_tokens is not None:
            payload["max_tokens"] = int(max_output_tokens)
        if tools:
            payload["tools"] = [{"type": "function", "function": t} for t in tools]
        if reasoning:
            payload["reasoning_effort"] = reasoning

        if timeout <= 0.0:
            raise TimeoutError("invocation budget deadline exceeded")
        turn_deadline = time.monotonic() + timeout
        conn, resp = self._open_stream(url, headers, payload, timeout)
        text_parts: list[str] = []
        reasoning_parts: list[str] = []
        tc_acc: dict[int, dict[str, str]] = {}
        in_tok = out_tok = 0
        stop_reason = "end_turn"
        saw_any_chunk = False
        saw_done = False
        saw_finish_reason = False
        try:
            ctype = resp.getheader("Content-Type", "")
            if "text/event-stream" not in ctype.lower():
                doc = _parse_json_object_body(_read_body_with_deadline(conn, resp, turn_deadline))
                choices = doc.get("choices")
                if not isinstance(choices, list) or not choices or not isinstance(choices[0], Mapping):
                    raise _RetryableStreamError(
                        AdapterError("Malformed OpenAI response: invalid choices", code="llm_protocol_error")
                    )
                choice = choices[0]
                msg = choice.get("message")
                if msg is None:
                    msg = {}
                elif not isinstance(msg, Mapping):
                    raise _RetryableStreamError(
                        AdapterError("Malformed OpenAI response: message must be an object", code="llm_protocol_error")
                    )
                raw_tcalls = msg.get("tool_calls") or ()
                if not isinstance(raw_tcalls, (list, tuple)):
                    raise _RetryableStreamError(
                        AdapterError("Malformed OpenAI response: tool_calls must be a list", code="llm_protocol_error")
                    )
                tcalls: list[ToolCallRequest] = []
                for i, tc in enumerate(raw_tcalls):
                    if not isinstance(tc, Mapping):
                        raise _RetryableStreamError(
                            AdapterError("Malformed OpenAI response: tool_call entry must be an object", code="llm_protocol_error")
                        )
                    fn = tc.get("function") or {}
                    if not isinstance(fn, Mapping):
                        raise _RetryableStreamError(
                            AdapterError("Malformed OpenAI response: function must be an object", code="llm_protocol_error")
                        )
                    tcalls.append(
                        ToolCallRequest(
                            id=str(tc.get("id") or f"call_{i}"),
                            name=str(fn.get("name") or ""),
                            arguments=_parse_tool_call_args_strict(str(fn.get("arguments") or "")),
                        )
                    )
                usage = _as_map(doc.get("usage"))
                rc = msg.get("reasoning_content")
                content_val = msg.get("content")
                if content_val is not None and not isinstance(content_val, str):
                    raise _RetryableStreamError(
                        AdapterError("Malformed OpenAI response: content must be string or null", code="llm_protocol_error")
                    )
                return ModelTurnResponse(
                    text=content_val,
                    tool_calls=tcalls,
                    reasoning_content=rc if isinstance(rc, str) and rc else None,
                    input_tokens=int(usage.get("prompt_tokens") or 0),
                    output_tokens=int(usage.get("completion_tokens") or 0),
                    stop_reason=str(choice.get("finish_reason") or "end_turn"),
                )

            for ev, data_str in self._iter_sse(conn, resp, turn_deadline):
                if data_str == "[DONE]":
                    saw_done = True
                    break
                chunk = _parse_sse_chunk(ev, data_str)
                saw_any_chunk = True
                chunk_usage = chunk.get("usage")
                if isinstance(chunk_usage, Mapping):
                    in_tok = int(chunk_usage.get("prompt_tokens") or in_tok)
                    out_tok = int(chunk_usage.get("completion_tokens") or out_tok)
                raw_choices = chunk.get("choices")
                if raw_choices is None:
                    continue
                if not isinstance(raw_choices, list):
                    raise _RetryableStreamError(
                        AdapterError("Malformed OpenAI SSE chunk: choices must be a list", code="llm_protocol_error")
                    )
                for choice in raw_choices:
                    if not isinstance(choice, Mapping):
                        raise _RetryableStreamError(
                            AdapterError("Malformed OpenAI SSE chunk: choice must be an object", code="llm_protocol_error")
                        )
                    if choice.get("finish_reason"):
                        saw_finish_reason = True
                        stop_reason = str(choice["finish_reason"])
                    delta = choice.get("delta")
                    if delta is None:
                        continue
                    if not isinstance(delta, Mapping):
                        raise _RetryableStreamError(
                            AdapterError("Malformed OpenAI SSE chunk: delta must be an object", code="llm_protocol_error")
                        )
                    if isinstance(delta.get("content"), str):
                        text_parts.append(delta["content"])
                    if isinstance(delta.get("reasoning_content"), str):
                        reasoning_parts.append(delta["reasoning_content"])
                    raw_tcs = delta.get("tool_calls")
                    if raw_tcs is None:
                        continue
                    if not isinstance(raw_tcs, list):
                        raise _RetryableStreamError(
                            AdapterError("Malformed OpenAI SSE chunk: tool_calls must be a list", code="llm_protocol_error")
                        )
                    for tc in raw_tcs:
                        if not isinstance(tc, Mapping):
                            raise _RetryableStreamError(
                                AdapterError("Malformed OpenAI SSE chunk: tool_call must be an object", code="llm_protocol_error")
                            )
                        try:
                            idx = int(tc.get("index", 0))
                        except (TypeError, ValueError) as exc:
                            raise _RetryableStreamError(
                                AdapterError("Malformed OpenAI SSE chunk: invalid tool_call index", code="llm_protocol_error")
                            ) from exc
                        slot = tc_acc.setdefault(idx, {"id": "", "name": "", "args": ""})
                        if tc.get("id"):
                            slot["id"] = str(tc["id"])
                        fn = tc.get("function")
                        if fn is not None:
                            if not isinstance(fn, Mapping):
                                raise _RetryableStreamError(
                                    AdapterError("Malformed OpenAI SSE chunk: function must be an object", code="llm_protocol_error")
                                )
                            if fn.get("name"):
                                slot["name"] += str(fn["name"])
                            if fn.get("arguments"):
                                slot["args"] += str(fn["arguments"])
        except (TimeoutError, socket.timeout) as exc:
            raise TimeoutError("invocation budget deadline exceeded") from exc
        finally:
            _close_http(conn, resp)

        if not saw_any_chunk:
            raise _RetryableStreamError(
                AdapterError("Upstream OpenAI SSE stream returned 0 chunks", code="llm_incomplete_response")
            )
        if not saw_done and not saw_finish_reason:
            raise _RetryableStreamError(
                AdapterError("Upstream OpenAI SSE stream ended prematurely before completion", code="llm_incomplete_response")
            )
        tool_calls = [
            ToolCallRequest(
                id=slot["id"] or f"call_{idx}",
                name=slot["name"],
                arguments=_parse_tool_call_args_strict(slot["args"]),
            )
            for idx, slot in sorted(tc_acc.items())
            if slot["name"]
        ]
        if not tool_calls and not text_parts and not reasoning_parts:
            raise _RetryableStreamError(
                AdapterError("Upstream OpenAI SSE stream produced empty turn without tool_calls", code="llm_incomplete_response")
            )
        return ModelTurnResponse(
            text="".join(text_parts) if text_parts else None,
            tool_calls=tool_calls,
            reasoning_content="".join(reasoning_parts) if reasoning_parts else None,
            input_tokens=in_tok,
            output_tokens=out_tok,
            stop_reason=stop_reason,
        )

    @staticmethod
    def _to_anthropic_messages(messages: Sequence[dict[str, Any]]) -> tuple[str | None, list[dict[str, Any]]]:
        return to_anthropic_messages(messages)

    def _stream_anthropic(
        self,
        base: str,
        key: str | None,
        model_id: str,
        messages: Sequence[dict[str, Any]],
        tools: Sequence[dict[str, Any]],
        reasoning: str | None,
        timeout: float,
        max_output_tokens: int | None = None,
    ) -> ModelTurnResponse:
        url = base if base.endswith("/messages") else (f"{base}/messages" if base.endswith("/v1") else f"{base}/v1/messages")
        headers = {
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "anthropic-version": "2023-06-01",
            **self._extra_headers,
        }
        if key:
            headers["x-api-key"] = key
        sys_text, conv = self._to_anthropic_messages(sanitize_messages_for_wire(messages))
        payload: dict[str, Any] = {
            "model": model_id,
            "max_tokens": int(max_output_tokens) if max_output_tokens is not None else 4096,
            "messages": conv,
            "stream": True,
        }
        if sys_text:
            payload["system"] = sys_text
        if tools:
            payload["tools"] = [
                {"name": t["name"], "description": t.get("description", ""), "input_schema": t.get("parameters", {"type": "object"})}
                for t in tools
            ]
        if timeout <= 0.0:
            raise TimeoutError("invocation budget deadline exceeded")
        turn_deadline = time.monotonic() + timeout
        conn, resp = self._open_stream(url, headers, payload, timeout)
        text_parts: list[str] = []
        blocks: dict[int, dict[str, Any]] = {}
        in_tok = out_tok = 0
        stop_reason = "end_turn"
        saw_any_chunk = False
        saw_message_stop = False
        saw_stop_reason = False
        try:
            ctype = resp.getheader("Content-Type", "")
            if "text/event-stream" not in ctype.lower():
                doc = _parse_json_object_body(_read_body_with_deadline(conn, resp, turn_deadline))
                raw_content = doc.get("content") or ()
                if not isinstance(raw_content, (list, tuple)):
                    raise _RetryableStreamError(
                        AdapterError("Malformed Anthropic response: content must be a list", code="llm_protocol_error")
                    )
                tcalls_a: list[ToolCallRequest] = []
                for idx, cb in enumerate(raw_content):
                    if not isinstance(cb, Mapping):
                        raise _RetryableStreamError(
                            AdapterError("Malformed Anthropic response: content block must be an object", code="llm_protocol_error")
                        )
                    if cb.get("type") == "text" and isinstance(cb.get("text"), str):
                        text_parts.append(cb["text"])
                    elif cb.get("type") == "tool_use" and cb.get("name"):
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
                    input_tokens=int(usage.get("input_tokens") or 0),
                    output_tokens=int(usage.get("output_tokens") or 0),
                    stop_reason=str(doc.get("stop_reason") or "end_turn"),
                )

            for ev, data_str in self._iter_sse(conn, resp, turn_deadline):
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
                elif ev_type == "content_block_start":
                    idx = int(chunk.get("index", 0))
                    cb = _as_map(chunk.get("content_block"))
                    blocks[idx] = {"type": cb.get("type"), "id": cb.get("id", f"call_{idx}"), "name": cb.get("name", ""), "json": ""}
                elif ev_type == "content_block_delta":
                    idx = int(chunk.get("index", 0))
                    delta = _as_map(chunk.get("delta"))
                    if delta.get("type") == "text_delta" and isinstance(delta.get("text"), str):
                        text_parts.append(delta["text"])
                    elif delta.get("type") == "input_json_delta" and idx in blocks:
                        blocks[idx]["json"] += str(delta.get("partial_json") or "")
                elif ev_type == "message_delta":
                    d = _as_map(chunk.get("delta"))
                    if d.get("stop_reason"):
                        saw_stop_reason = True
                        stop_reason = str(d["stop_reason"])
                    u = _as_map(chunk.get("usage"))
                    out_tok = int(u.get("output_tokens") or out_tok)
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
        tool_calls = [
            ToolCallRequest(id=str(b["id"]), name=str(b["name"]), arguments=_parse_tool_call_args_strict(str(b["json"])))
            for _idx, b in sorted(blocks.items())
            if b.get("type") == "tool_use" and b.get("name")
        ]
        if not tool_calls and not text_parts:
            raise _RetryableStreamError(
                AdapterError("Upstream Anthropic SSE stream produced empty turn without tool_calls", code="llm_incomplete_response")
            )
        return ModelTurnResponse(
            text="".join(text_parts) if text_parts else None,
            tool_calls=tool_calls,
            input_tokens=in_tok,
            output_tokens=out_tok,
            stop_reason=stop_reason,
        )


__all__ = ["ModelClient", "ModelTurnResponse", "StdlibSSEClient", "ToolCallRequest", "parse_model_spec"]
