"""Common cleanroom exceptions and canonical strict-JSON hashing utilities."""

from __future__ import annotations

from collections.abc import Mapping
import hashlib
import hmac
import json
import math
from typing import Any


class DispatcherError(Exception):
    """Common base exception across all dispatcher-sdk public errors."""


class SubmissionConflictError(DispatcherError, ValueError):
    """Raised when a stable request_id is reused with different parameters or agent."""


class AgentConflictError(SubmissionConflictError):
    """Raised when an idempotent agent/permission/service identity conflicts."""


class RecoveryRequiredError(DispatcherError, RuntimeError):
    """Raised when an indeterminate external effect requires explicit resolution."""

    def __init__(self, message: str, *, intent_key: str | None = None, details: dict[str, Any] | None = None) -> None:
        self.intent_key = intent_key
        self.details = dict(details or {})
        super().__init__(message)


class PermissionRevokedError(DispatcherError, PermissionError):
    """Raised when an agent role's invocation permissions are currently revoked."""

    code = "agent_permissions_revoked"


class WorkspaceBusyError(DispatcherError, RuntimeError):
    """Raised when an exclusive workspace lock or unrecovered owner blocks admission."""


class BudgetError(DispatcherError, RuntimeError):
    """Raised when hierarchical budget, concurrency, or memory admission fails."""

    def __init__(self, message: str, *, code: str = "budget_exhausted") -> None:
        self.code = code
        super().__init__(message)


class StepTimeoutError(DispatcherError, TimeoutError):
    """Raised when a supervised @step or ctx.exec command exceeds its hard timeout."""

    def __init__(self, message: str, *, reaped: bool = True, timed_out: bool = True) -> None:
        self.reaped = reaped
        self.timed_out = timed_out
        super().__init__(message)


class AdapterError(DispatcherError, RuntimeError):
    """Base error raised by runtime adapters."""

    def __init__(self, message: str, *, code: str = "adapter_error", details: dict[str, Any] | None = None) -> None:
        self.code = code
        self.details = dict(details or {})
        super().__init__(message)


class AdapterUnavailableError(AdapterError):
    """Raised when a configured runtime adapter or executable is unavailable before launch."""


MAX_DB_HANDLE_BYTES = 16 * 1024


def assert_db_handle_size(raw_json: str, *, label: str) -> None:
    """Enforce the < 16 KiB ceiling on DB-stored structured JSON handles."""
    size = len(raw_json.encode("utf-8"))
    if size >= MAX_DB_HANDLE_BYTES:
        raise ValueError(
            f"{label} exceeds <16 KiB database handle limit ({size} >= {MAX_DB_HANDLE_BYTES}); "
            "offload large payloads to CAS ArtifactHandle or bare Git"
        )


def canonical(value: Any, *, _seen: set[int] | None = None, _depth: int = 0) -> Any:
    """Validate strict acyclic finite JSON and return canonical normalized Python primitives.

    Intentionally distinguishes ``bool`` vs ``int`` vs ``float`` in downstream JSON/digest encodings.
    """
    if _depth > 128:
        raise ValueError("maximum JSON nesting depth exceeded")
    if value is None or type(value) in (bool, int, str):
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise ValueError("non-finite float is not valid JSON")
        return 0.0 if value == 0.0 else value
    if type(value) in (list, tuple):
        seen = set() if _seen is None else _seen
        ident = id(value)
        if ident in seen:
            raise ValueError("cyclic structure is not valid JSON")
        seen.add(ident)
        try:
            return [canonical(item, _seen=seen, _depth=_depth + 1) for item in value]
        finally:
            seen.remove(ident)
    if isinstance(value, dict):
        seen = set() if _seen is None else _seen
        ident = id(value)
        if ident in seen:
            raise ValueError("cyclic structure is not valid JSON")
        seen.add(ident)
        try:
            out: dict[str, Any] = {}
            for k in sorted(value.keys()):
                if type(k) is not str:
                    raise ValueError(f"JSON object keys must be strings, got {type(k).__name__}")
                out[k] = canonical(value[k], _seen=seen, _depth=_depth + 1)
            return out
        finally:
            seen.remove(ident)
    raise ValueError(f"value of type {type(value).__name__} is not strict JSON")


def canonical_json(value: Any) -> str:
    """Serialize ``value`` into deterministic canonical JSON text."""
    norm = canonical(value)
    return json.dumps(norm, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def digest(value: Any) -> str:
    """Compute a deterministic SHA-256 digest preserving bool vs int/float type tags."""

    def _tag(item: Any) -> Any:
        if item is None:
            return ["null"]
        if type(item) is bool:
            return ["bool", item]
        if type(item) is int:
            return ["int", item]
        if type(item) is float:
            return ["float", repr(0.0 if item == 0.0 else item)]
        if type(item) is str:
            return ["str", item]
        if type(item) in (list, tuple):
            return ["list", [_tag(x) for x in item]]
        if isinstance(item, dict):
            return ["dict", [[k, _tag(item[k])] for k in sorted(item.keys())]]
        raise ValueError(f"unsupported type in digest: {type(item).__name__}")

    tagged = _tag(canonical(value))
    raw = json.dumps(tagged, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def receipt_signature(capability: str, facts: Mapping[str, Any]) -> str:
    """Compute HMAC-SHA256 signature for an OS process-tree cleanup receipt."""
    return hmac.new(bytes.fromhex(capability), canonical_json(dict(facts)).encode("utf-8"), hashlib.sha256).hexdigest()


__all__ = [
    "AdapterError",
    "AdapterUnavailableError",
    "AgentConflictError",
    "BudgetError",
    "DispatcherError",
    "MAX_DB_HANDLE_BYTES",
    "PermissionRevokedError",
    "RecoveryRequiredError",
    "StepTimeoutError",
    "SubmissionConflictError",
    "WorkspaceBusyError",
    "assert_db_handle_size",
    "canonical",
    "canonical_json",
    "digest",
    "receipt_signature",
]
