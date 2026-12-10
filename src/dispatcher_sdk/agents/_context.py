"""Bounded tool output formatting and deterministic context-window compaction for BashHarness."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
import math
import re
from typing import Any

from ..core.errors import AdapterError

DEFAULT_MAX_TOOL_OUTPUT_CHARS = 160_000
DEFAULT_MAX_BASH_STREAM_CHARS = 128_000
DEFAULT_MAX_INPUT_TOKENS = 500_000
DEFAULT_COMPACTION_RESERVED_TOKENS = 20_000

_UNAMBIGUOUS_CONTEXT_ERROR_PATTERNS = (
    "context_length_exceeded",
    "maximum context length",
    "context window",
    "prompt is too long",
    "input is too long",
    "too many tokens",
    "exceeds the maximum",
)
_AMBIGUOUS_RANGE_PATTERNS = ("range of input length",)
_NON_RETRYABLE_HTTP_RE = re.compile(r"\bLLM HTTP (400|401|403|404|422)\b")
_HARD_QUOTA_PATTERNS = (
    "insufficient_quota",
    "insufficient quota",
    "quota_exceeded",
    "quota exceeded",
    "exceeded_quota",
    "quota has been exhausted",
    "quota exhausted",
    "quota is exhausted",
    "quota will reset at",
    "1-month quota",
    "monthly quota",
    "daily quota",
    "weekly quota",
    "exceeded your current quota",
    "exceeded your quota",
    "exhausted your quota",
    "exhausted your monthly",
    "out of quota",
    "no remaining quota",
    "remaining quota is 0",
    "quota depleted",
    "insufficient_balance",
    "insufficientbalance",
    "insufficient balance",
    "balance is not enough",
    "credit balance is too low",
    "credit_balance_too_low",
    "out of credits",
    "credits exhausted",
    "billing_hard_limit",
    "billing hard limit",
    "billing_not_active",
    "payment_required",
    "arrearage",
    "account overdue",
    "in arrears",
    "allocationquota",
    "usage_not_included",
    "free tier exhausted",
    "free tier only",
    "plan_limit_exceeded",
    "monthly_limit_exceeded",
    "daily_limit_exceeded",
    "token_quota_exceeded",
    "account balance is insufficient",
    "额度已耗尽",
    "额度耗尽",
    "额度不足",
    "配额已耗尽",
    "配额耗尽",
    "配额不足",
    "余额不足",
    "欠费",
    "超出配额",
    "超出额度",
)


def is_context_length_error(exc: BaseException, *, estimated_tokens: int | None = None) -> bool:
    """Return True if an exception indicates the LLM rejected an oversized input."""
    msg = str(exc).lower()
    if any(pat in msg for pat in _UNAMBIGUOUS_CONTEXT_ERROR_PATTERNS):
        return True
    if any(pat in msg for pat in _AMBIGUOUS_RANGE_PATTERNS):
        return estimated_tokens is None or int(estimated_tokens) > 1024
    return False


def sanitize_messages_for_wire(messages: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Ensure wire messages never carry empty content where OpenAI/Anthropic endpoints reject length 0."""
    sanitized: list[dict[str, Any]] = []
    for raw in messages:
        if not isinstance(raw, Mapping):
            continue
        msg = dict(raw)
        role = str(msg.get("role") or "")
        content = msg.get("content")
        if role == "assistant":
            if (
                not msg.get("tool_calls")
                and not msg.get("thinking_blocks")
                and (content is None or (isinstance(content, str) and not content.strip()))
            ):
                rc = msg.get("reasoning_content")
                msg["content"] = rc.strip() if isinstance(rc, str) and rc.strip() else "[empty assistant turn]"
        elif role in ("system", "user", "tool"):
            if content is None or (isinstance(content, str) and content == ""):
                msg["content"] = "[empty]"
            elif isinstance(content, list) and not content:
                msg["content"] = [{"type": "text", "text": "[empty]"}]
        sanitized.append(msg)
    return sanitized


def is_hard_quota_exhausted(exc_or_text: BaseException | str) -> bool:
    """Return True for unambiguous account/plan quota exhaustion that short retries cannot resolve."""
    msg = str(exc_or_text).lower()
    return any(pat in msg for pat in _HARD_QUOTA_PATTERNS)


def is_non_retryable_client_error(exc: BaseException) -> bool:
    """Return True for deterministic client/account errors that should not be DBOS-retried."""
    if not isinstance(exc, AdapterError):
        return False
    if getattr(exc, "code", None) == "llm_refusal":
        return True
    return bool(_NON_RETRYABLE_HTTP_RE.search(str(exc))) or is_hard_quota_exhausted(exc)


def truncate_text_head_tail(text: str, max_chars: int, *, label: str = "output") -> str:
    """Bound text to at most ``max_chars`` characters, keeping head and tail."""
    if max_chars <= 0:
        return ""
    if len(text) <= max_chars:
        return text
    if max_chars < 160:
        return text[:max_chars]
    omitted_est = len(text) - max_chars
    notice = f"\n... [TRUNCATED {label}: omitted ~{omitted_est} of {len(text)} chars] ...\n"
    avail = max_chars - len(notice)
    if avail < 40:
        return text[:max_chars]
    head_len = max(1, int(avail * 0.38))
    tail_len = max(1, avail - head_len)
    omitted = len(text) - head_len - tail_len
    notice = f"\n... [TRUNCATED {label}: omitted {omitted} of {len(text)} chars] ...\n"
    if head_len + tail_len + len(notice) > max_chars:
        overflow = head_len + tail_len + len(notice) - max_chars
        tail_len = max(1, tail_len - overflow)
        omitted = len(text) - head_len - tail_len
        notice = f"\n... [TRUNCATED {label}: omitted {omitted} of {len(text)} chars] ...\n"
    return f"{text[:head_len]}{notice}{text[-tail_len:]}"


def estimate_text_tokens(text: str) -> int:
    """Conservative, fast UTF-8 byte token estimate safe for code, JSON, and CJK."""
    if not text:
        return 0
    return max(1, math.ceil(len(text.encode("utf-8", errors="ignore")) / 2.8))


def _estimate_message_tokens(msg: Mapping[str, Any]) -> int:
    total = 8
    content = msg.get("content")
    if isinstance(content, str):
        total += estimate_text_tokens(content)
    elif content is not None:
        total += estimate_text_tokens(json.dumps(content, ensure_ascii=False))
    rc = msg.get("reasoning_content")
    if isinstance(rc, str) and rc:
        total += estimate_text_tokens(rc)
    elif isinstance(msg.get("thinking_blocks"), list) and msg["thinking_blocks"]:
        total += estimate_text_tokens(json.dumps(msg["thinking_blocks"], ensure_ascii=False))
    tcalls = msg.get("tool_calls")
    if isinstance(tcalls, list):
        for tc in tcalls:
            if isinstance(tc, Mapping):
                fn = tc.get("function") or {}
                total += 8 + estimate_text_tokens(str(fn.get("name") or ""))
                total += estimate_text_tokens(str(fn.get("arguments") or ""))
    return total


def estimate_messages_tokens(
    messages: Sequence[Mapping[str, Any]],
    tools: Sequence[Mapping[str, Any]] = (),
) -> int:
    """Estimate total input tokens for a chat-completion request."""
    total = sum(_estimate_message_tokens(m) for m in messages)
    if tools:
        total += estimate_text_tokens(json.dumps(list(tools), ensure_ascii=False))
    return total


def format_bounded_tool_content(
    tool_out: Mapping[str, Any],
    *,
    max_chars: int = DEFAULT_MAX_TOOL_OUTPUT_CHARS,
) -> str:
    """Serialize a tool result to JSON, bounding huge fields before appending to history."""
    encoded = json.dumps(tool_out, ensure_ascii=False)
    if len(encoded) <= max_chars:
        return encoded
    bounded = dict(tool_out)
    inner_cap = max(1024, max_chars - 2048)
    changed = False
    for key in ("value", "stdout", "stderr", "error"):
        val = bounded.get(key)
        if isinstance(val, str) and len(val) > inner_cap:
            bounded[key] = truncate_text_head_tail(val, inner_cap, label=f"tool.{key}")
            bounded["truncated_by_harness"] = True
            changed = True
    if changed:
        encoded = json.dumps(bounded, ensure_ascii=False)
        if len(encoded) <= max_chars:
            return encoded
    return truncate_text_head_tail(encoded, max_chars, label="tool_result")


def _split_pinned_and_groups(
    messages: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[list[dict[str, Any]]]]:
    """Split pinned prefix (system + initial user) and atomic assistant/tool groups."""
    pin_end = 0
    if pin_end < len(messages) and messages[pin_end].get("role") == "system":
        pin_end += 1
    if pin_end < len(messages) and messages[pin_end].get("role") == "user":
        pin_end += 1
    pinned = messages[:pin_end]
    rest = messages[pin_end:]

    groups: list[list[dict[str, Any]]] = []
    idx = 0
    while idx < len(rest):
        cur = rest[idx]
        if cur.get("role") == "assistant" and cur.get("tool_calls"):
            grp = [cur]
            idx += 1
            while idx < len(rest) and rest[idx].get("role") == "tool":
                grp.append(rest[idx])
                idx += 1
            groups.append(grp)
        else:
            groups.append([cur])
            idx += 1
    return pinned, groups


def _compact_tool_stub(msg: Mapping[str, Any]) -> dict[str, Any]:
    content = str(msg.get("content") or "")
    name = str(msg.get("name") or "tool")
    head = content[:240].replace("\n", " ")
    tail = content[-120:].replace("\n", " ") if len(content) > 360 else ""
    summary = (
        f"[compacted earlier tool output: {name}, original {len(content)} chars; "
        f"head={head!r}"
        + (f"; tail={tail!r}]" if tail else "]")
    )
    updated = dict(msg)
    updated["content"] = summary
    return updated


def compact_messages_for_budget(
    messages: Sequence[Mapping[str, Any]],
    *,
    max_input_tokens: int,
    reserved_tokens: int = DEFAULT_COMPACTION_RESERVED_TOKENS,
    tools: Sequence[Mapping[str, Any]] = (),
    keep_recent_groups: int = 6,
) -> tuple[list[dict[str, Any]], bool]:
    """Deterministically compact conversation messages to stay within ``max_input_tokens``.

    Preserves OpenAI/Anthropic assistant(tool_calls) <-> tool pairing invariants.
    """
    if max_input_tokens <= 0:
        return [dict(m) for m in messages], False
    eff_reserved = max(0, min(int(reserved_tokens), max_input_tokens // 2))
    target_tokens = max(512, max_input_tokens - eff_reserved)

    work = [dict(m) for m in messages]
    if estimate_messages_tokens(work, tools) <= target_tokens:
        return work, False

    pinned, groups = _split_pinned_and_groups(work)
    protected = max(1, min(keep_recent_groups, len(groups)))
    recent_start = max(0, len(groups) - protected)

    # Pass 1: Strip reasoning_content from earlier assistant messages while protecting
    # retained recent turns with thinking_blocks from in-place mutation or fabricated text.
    last_grp_idx = len(groups) - 1
    for gi, grp in enumerate(groups):
        if gi == last_grp_idx:
            continue
        for mi, msg in enumerate(grp):
            if msg.get("role") == "assistant" and msg.get("thinking_blocks") and gi >= recent_start:
                continue
            if msg.get("role") == "assistant" and "reasoning_content" in msg:
                nm = dict(msg)
                rc_val = nm.pop("reasoning_content", None)
                if (
                    not nm.get("tool_calls")
                    and not nm.get("thinking_blocks")
                    and (nm.get("content") is None or (isinstance(nm.get("content"), str) and not nm["content"].strip()))
                ):
                    nm["content"] = rc_val.strip()[:512] if isinstance(rc_val, str) and rc_val.strip() else "[empty assistant turn]"
                grp[mi] = nm

    def _flatten(dropped_count: int = 0) -> list[dict[str, Any]]:
        out = [dict(m) for m in pinned]
        if dropped_count > 0:
            notice = (
                f"[context compacted: dropped {dropped_count} earlier turn group(s) "
                f"to stay within {max_input_tokens} input token budget]"
            )
            if out and out[-1].get("role") == "user" and isinstance(out[-1].get("content"), str):
                prev = str(out[-1]["content"])
                out[-1] = {**out[-1], "content": f"{prev}\n\n{notice}" if prev else notice}
            else:
                out.append({"role": "user", "content": notice})
        for grp in groups:
            out.extend(grp)
        return out

    assembled = _flatten()
    if estimate_messages_tokens(assembled, tools) <= target_tokens:
        return assembled, True

    # Pass 2: Shrink older tool outputs while preserving exact tool_call_id pairing.
    protected = max(1, min(keep_recent_groups, len(groups)))
    for gi in range(max(0, len(groups) - protected)):
        grp = groups[gi]
        for mi, msg in enumerate(grp):
            if msg.get("role") == "tool" and len(str(msg.get("content") or "")) > 600:
                grp[mi] = _compact_tool_stub(msg)
        assembled = _flatten()
        if estimate_messages_tokens(assembled, tools) <= target_tokens:
            return assembled, True

    # Pass 3: Drop oldest atomic turn groups (keeping at least the latest group).
    dropped = 0
    while len(groups) > 1 and estimate_messages_tokens(_flatten(dropped), tools) > target_tokens:
        groups.pop(0)
        dropped += 1
    assembled = _flatten(dropped)
    if estimate_messages_tokens(assembled, tools) <= target_tokens:
        return assembled, True

    # Pass 4: Hard ceiling — strip remaining reasoning_content and bound oversized message bodies,
    # never fabricating text or rewriting retained assistant turns carrying signed thinking_blocks.
    for idx, msg in enumerate(assembled):
        if msg.get("role") == "assistant" and msg.get("thinking_blocks"):
            continue
        if msg.get("role") == "assistant" and "reasoning_content" in msg:
            nm = dict(msg)
            rc_val = nm.pop("reasoning_content", None)
            if not nm.get("tool_calls") and (
                nm.get("content") is None or (isinstance(nm.get("content"), str) and not nm["content"].strip())
            ):
                nm["content"] = rc_val.strip()[:512] if isinstance(rc_val, str) and rc_val.strip() else "[empty assistant turn]"
            assembled[idx] = nm
    if estimate_messages_tokens(assembled, tools) <= max_input_tokens:
        return assembled, True

    tools_tokens = estimate_text_tokens(json.dumps(list(tools), ensure_ascii=False)) if tools else 0
    overhead_tokens = len(assembled) * 16 + tools_tokens
    avail_tokens = max(256, max_input_tokens - overhead_tokens)
    char_budget = max(512, int(avail_tokens * 2.5))

    # Truncate largest non-system messages first, then system if still over budget.
    for include_system in (False, True):
        if estimate_messages_tokens(assembled, tools) <= max_input_tokens:
            break
        candidates = [
            i
            for i, m in enumerate(assembled)
            if isinstance(m.get("content"), str)
            and not (m.get("role") == "assistant" and m.get("thinking_blocks"))
            and (include_system or m.get("role") != "system")
        ]
        if not candidates:
            continue
        per_msg_cap = max(256, char_budget // max(1, len(candidates)))
        for i in sorted(candidates, key=lambda k: len(str(assembled[k].get("content") or "")), reverse=True):
            if estimate_messages_tokens(assembled, tools) <= max_input_tokens:
                break
            cur_text = str(assembled[i].get("content") or "")
            if len(cur_text) > per_msg_cap:
                nm = dict(assembled[i])
                nm["content"] = truncate_text_head_tail(cur_text, per_msg_cap, label=f"{nm.get('role', 'msg')}.content")
                assembled[i] = nm

    return assembled, True


__all__ = [
    "DEFAULT_COMPACTION_RESERVED_TOKENS",
    "DEFAULT_MAX_BASH_STREAM_CHARS",
    "DEFAULT_MAX_INPUT_TOKENS",
    "DEFAULT_MAX_TOOL_OUTPUT_CHARS",
    "compact_messages_for_budget",
    "estimate_messages_tokens",
    "estimate_text_tokens",
    "format_bounded_tool_content",
    "is_context_length_error",
    "is_hard_quota_exhausted",
    "is_non_retryable_client_error",
    "sanitize_messages_for_wire",
    "truncate_text_head_tail",
]
