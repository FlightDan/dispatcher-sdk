"""Size-bounded previews for supervisor inputs and fault details."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
from typing import Any

from ..core.errors import MAX_DB_HANDLE_BYTES, canonical_json


def _size(value: Any) -> int:
    return len(canonical_json(value).encode("utf-8"))


def _preview(value: Any, depth: int = 0) -> Any:
    if isinstance(value, str):
        return value if len(value) <= 256 else value[:125] + " ... " + value[-125:]
    if isinstance(value, (dict, list)):
        if depth >= 2:
            return "..."
        if isinstance(value, list):
            items = [_preview(item, depth + 1) for item in value[:6]]
            if len(value) > 6:
                items.append("...")
            return items
        return {k: _preview(v, depth + 1) for k, v in list(value.items())[:6]}
    return value


def compact_details(details: dict[str, Any]) -> dict[str, Any]:
    # Count with ASCII escaping and default separators to also fit common JSON encoders.
    def size(value: Any) -> int:
        return len(json.dumps(value).encode("utf-8"))

    if size(details) <= 8192:
        return details
    out: dict[str, Any] = {"details_truncated": True}
    def priority(item: tuple[str, Any]) -> bool:
        value = item[1]
        return isinstance(value, (dict, list)) or (isinstance(value, str) and len(value) > 256)

    used = size(out)
    for key, value in sorted(details.items(), key=priority):
        if key == "details_truncated":
            continue
        preview = _preview(value)
        cost = size({key: preview})  # braces cost as much as comma and space
        if used + cost <= 8192:
            out[key] = preview
            used += cost
    return out


def _compact_supervisor_payload(
    payload: dict[str, Any], *, enriched_keys: Sequence[str] = (), max_bytes: int = MAX_DB_HANDLE_BYTES - 1024,
) -> dict[str, Any]:
    out = dict(payload)
    if _size(out) <= max_bytes:
        return out
    keys = sorted((k for k in enriched_keys if k in out), key=lambda k: _size(out[k]), reverse=True)
    for key in (*keys, "last_decisions"):
        out.pop(key, None)
        if _size(out) <= max_bytes:
            return out
    err = out.get("error")
    if isinstance(err, Mapping):
        msg = str(err.get("message") or "")
        for cap in (3000, 1800, 900, 400, 100, 0):
            if len(msg) > cap:
                preview = msg[:cap // 2] + " ... " + msg[-(cap // 2):] if cap else ""
                out["error"] = {**err, "message": preview}
                if _size(out) <= max_bytes:
                    break
    return out
