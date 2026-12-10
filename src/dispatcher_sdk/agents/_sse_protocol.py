"""Low-level HTTP/SSE wire helpers, strict payload validation, and Anthropic message conversion."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import http.client
import json
import time
from typing import Any

from ..core.errors import AdapterError
from ._context import is_hard_quota_exhausted

_RETRYABLE_HTTP_STATUS = frozenset({408, 429, 500, 502, 503, 504})
_RETRYABLE_ERR_TYPES = frozenset(
    {"overloaded_error", "server_error", "api_error", "rate_limit_error", "timeout_error"}
)
_RETRYABLE_ERR_CODES = frozenset(
    {
        "rate_limit_exceeded",
        "ratelimitexceeded",
        "throttling",
        "server_is_overloaded",
        "server_error",
        "service_unavailable",
        "overloaded_error",
        "internal_error",
    }
)


class _RetryableStreamError(Exception):
    def __init__(self, cause: Exception, *, status: int | None = None, retry_after: float | None = None) -> None:
        super().__init__(str(cause))
        self.cause = cause
        self.status = status
        self.retry_after = retry_after


def _parse_retry_after(raw: str | None) -> float | None:
    if not raw or not raw.strip():
        return None
    val = raw.strip()
    try:
        secs = float(val)
        return max(0.0, secs) if secs == secs else None
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(val)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, dt.timestamp() - datetime.now(timezone.utc).timestamp())
    except (TypeError, ValueError):
        return None


def _as_map(val: Any) -> Mapping[str, Any]:
    return val if isinstance(val, Mapping) else {}


def _parse_json_args(raw: str) -> dict[str, Any]:
    """Lenient JSON argument parser for converting historical session messages."""
    if not raw or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {"value": parsed}
    except ValueError:
        return {"_raw": raw}


def _parse_tool_call_args_strict(raw: str) -> dict[str, Any]:
    """Strict JSON argument parser rejecting truncated or malformed upstream tool_call arguments."""
    if not raw or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise _RetryableStreamError(
            AdapterError(f"Truncated or invalid tool_call JSON arguments: {raw[:200]!r}", code="llm_protocol_error")
        ) from exc
    if isinstance(parsed, dict):
        return parsed
    return {"value": parsed}


def _close_http(conn: http.client.HTTPConnection, resp: http.client.HTTPResponse) -> None:
    try:
        resp.close()
    except Exception:
        pass
    conn.close()


def _apply_remaining_timeout(
    conn: http.client.HTTPConnection, resp: http.client.HTTPResponse, turn_deadline: float
) -> float:
    rem = turn_deadline - time.monotonic()
    if rem <= 0.0:
        raise TimeoutError("invocation budget deadline exceeded")
    sock = getattr(conn, "sock", None)
    raw_sock = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
    for target in (sock, raw_sock):
        if target is not None:
            try:
                target.settimeout(rem)
            except OSError:
                pass
    return rem


def _read_body_with_deadline(
    conn: http.client.HTTPConnection, resp: http.client.HTTPResponse, turn_deadline: float
) -> bytes:
    chunks: list[bytes] = []
    while True:
        _apply_remaining_timeout(conn, resp, turn_deadline)
        chunk = resp.read(8192)
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks)


def _is_transient_provider_error(err_obj: Any, raw_data: str, payload: Any) -> tuple[bool, int | None]:
    status: int | None = None
    err_type = ""
    err_code = ""
    if isinstance(err_obj, Mapping):
        raw_st = err_obj.get("status") if err_obj.get("status") is not None else err_obj.get("status_code")
        if isinstance(raw_st, int) and not isinstance(raw_st, bool):
            status = raw_st
        err_type = str(err_obj.get("type") or "").strip().lower()
        err_code = str(err_obj.get("code") or "").strip().lower()
    if status is None and isinstance(payload, Mapping):
        raw_st = payload.get("status") if payload.get("status") is not None else payload.get("status_code")
        if isinstance(raw_st, int) and not isinstance(raw_st, bool):
            status = raw_st
    if status is not None and status in _RETRYABLE_HTTP_STATUS:
        return True, status
    if err_type in _RETRYABLE_ERR_TYPES or err_code in _RETRYABLE_ERR_CODES or err_code.startswith("throttling."):
        return True, status
    if payload is None:
        low = raw_data.lower()
        if any(tok in low for tok in ("overloaded", "temporarily unavailable", "rate limit", "service unavailable")):
            return True, status
    return False, status


def _raise_if_provider_error(ev: str | None, payload: Any, raw_data: str = "") -> None:
    is_err = ev == "error" or (
        isinstance(payload, Mapping) and (payload.get("type") == "error" or payload.get("error") is not None)
    )
    if not is_err:
        return
    err_obj: Any = payload.get("error") if isinstance(payload, Mapping) else None
    if err_obj is None:
        err_obj = payload if isinstance(payload, Mapping) else {"raw": raw_data}
    if isinstance(err_obj, Mapping):
        msg = str(err_obj.get("message") or err_obj.get("type") or raw_data or "unknown provider error")
    else:
        msg = str(err_obj or raw_data or "unknown provider error")
    err = AdapterError(f"LLM provider error: {msg}", code="llm_http_error", details={"error": err_obj})
    probe_text = f"{msg} {json.dumps(err_obj, ensure_ascii=False, default=str)} {raw_data}"
    if is_hard_quota_exhausted(probe_text):
        raise err
    is_transient, status = _is_transient_provider_error(err_obj, raw_data, payload)
    if is_transient:
        raise _RetryableStreamError(err, status=status)
    raise err


def _parse_sse_chunk(ev: str | None, data_str: str) -> dict[str, Any]:
    try:
        chunk = json.loads(data_str)
    except ValueError as exc:
        if ev == "error":
            _raise_if_provider_error(ev, None, data_str)
        raise _RetryableStreamError(
            AdapterError(f"Malformed JSON in LLM SSE stream: {exc}", code="llm_protocol_error")
        ) from exc
    _raise_if_provider_error(ev, chunk, data_str)
    if not isinstance(chunk, Mapping):
        raise _RetryableStreamError(
            AdapterError(
                f"Malformed LLM SSE chunk: expected JSON object, got {type(chunk).__name__}",
                code="llm_protocol_error",
            )
        )
    return dict(chunk)


def _parse_json_object_body(raw_bytes: bytes) -> dict[str, Any]:
    try:
        raw_text = raw_bytes.decode("utf-8")
        doc = json.loads(raw_text)
    except (UnicodeDecodeError, ValueError) as exc:
        raise _RetryableStreamError(
            AdapterError(f"Malformed JSON in LLM response body: {exc}", code="llm_protocol_error")
        ) from exc
    _raise_if_provider_error(None, doc, raw_text)
    if not isinstance(doc, Mapping):
        raise _RetryableStreamError(
            AdapterError(
                f"Malformed LLM response body: expected JSON object, got {type(doc).__name__}",
                code="llm_protocol_error",
            )
        )
    return dict(doc)


def _to_blocks(content: Any) -> list[dict[str, Any]]:
    if isinstance(content, list):
        return [dict(b) if isinstance(b, Mapping) else {"type": "text", "text": str(b)} for b in content]
    if isinstance(content, str):
        return [{"type": "text", "text": content}] if content else []
    if content is None:
        return []
    return [{"type": "text", "text": str(content)}]


def _append_coalesced(out: list[dict[str, Any]], role: str, content: Any) -> None:
    if out and out[-1].get("role") == role:
        prev = out[-1].get("content")
        if isinstance(prev, str) and isinstance(content, str):
            if prev and content:
                out[-1]["content"] = f"{prev}\n\n{content}"
            elif content:
                out[-1]["content"] = content
            return
        merged = _to_blocks(prev) + _to_blocks(content)
        out[-1]["content"] = merged if merged else [{"type": "text", "text": "[empty]"}]
        return
    out.append({"role": role, "content": content})


def _extract_valid_thinking_blocks(raw_blocks: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_blocks, (list, tuple)):
        return []
    valid: list[dict[str, Any]] = []
    for item in raw_blocks:
        if not isinstance(item, Mapping):
            continue
        btype = item.get("type")
        if btype == "thinking" and isinstance(item.get("thinking"), str):
            blk: dict[str, Any] = {"type": "thinking", "thinking": item["thinking"]}
            if isinstance(item.get("signature"), str) and item["signature"]:
                blk["signature"] = item["signature"]
            valid.append(blk)
        elif btype == "redacted_thinking" and isinstance(item.get("data"), str) and item["data"]:
            valid.append({"type": "redacted_thinking", "data": item["data"]})
    return valid


def to_anthropic_messages(messages: Sequence[dict[str, Any]]) -> tuple[str | None, list[dict[str, Any]]]:
    """Convert OpenAI-style chat messages to Anthropic format preserving strict role alternation."""
    sys_msgs: list[str] = []
    out: list[dict[str, Any]] = []
    for msg in messages:
        role = msg.get("role")
        if role == "system":
            content = msg.get("content")
            if isinstance(content, str) and content:
                sys_msgs.append(content)
            continue
        if role == "assistant":
            tblocks = _extract_valid_thinking_blocks(msg.get("thinking_blocks"))
            tcalls = msg.get("tool_calls") or ()
            if tblocks or tcalls:
                blocks: list[dict[str, Any]] = list(tblocks)
                txt = msg.get("content")
                if isinstance(txt, str) and txt:
                    blocks.append({"type": "text", "text": txt})
                elif isinstance(txt, list):
                    blocks.extend(_to_blocks(txt))
                for idx, tc in enumerate(tcalls):
                    fn = tc.get("function") or {}
                    raw_args = fn.get("arguments")
                    parsed_args = dict(raw_args) if isinstance(raw_args, Mapping) else _parse_json_args(str(raw_args or ""))
                    blocks.append(
                        {
                            "type": "tool_use",
                            "id": str(tc.get("id") or f"call_{idx}"),
                            "name": str(fn.get("name") or ""),
                            "input": parsed_args,
                        }
                    )
                _append_coalesced(out, "assistant", blocks)
                continue
        if role == "tool":
            tr_block: dict[str, Any] = {
                "type": "tool_result",
                "tool_use_id": str(msg.get("tool_call_id") or ""),
                "content": str(msg.get("content") or ""),
            }
            if msg.get("is_error"):
                tr_block["is_error"] = True
            _append_coalesced(out, "user", [tr_block])
            continue
        norm_role = "assistant" if role == "assistant" else "user"
        _append_coalesced(out, norm_role, msg.get("content", ""))
    return ("\n\n".join(sys_msgs) if sys_msgs else None), out


__all__ = [
    "_RETRYABLE_HTTP_STATUS",
    "_RetryableStreamError",
    "_apply_remaining_timeout",
    "_as_map",
    "_close_http",
    "_parse_json_args",
    "_parse_json_object_body",
    "_parse_retry_after",
    "_parse_sse_chunk",
    "_parse_tool_call_args_strict",
    "_raise_if_provider_error",
    "_read_body_with_deadline",
    "to_anthropic_messages",
]
