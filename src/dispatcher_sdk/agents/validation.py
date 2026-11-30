"""Trusted host validators and immutable snapshots for goal completion.

Configuration may select a registered name only; this module never imports or
evaluates a configuration expression. A validator sees copies of JSON response
and artifact data and returns an explicit ValidationResult.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import json
import math
import re
from typing import Callable


class ValidatorExecutionError(RuntimeError):
    """Validator failed or returned an invalid result, without leaking details."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _encode(value):
    ancestors = set()

    def visit(item):
        if item is None or type(item) in (bool, int, str):
            return
        if type(item) is float:
            if not math.isfinite(item):
                raise ValueError("value must be finite JSON")
            return
        if type(item) not in (dict, list):
            raise ValueError("value must contain only JSON types")
        identity = id(item)
        if identity in ancestors:
            raise ValueError("value must be acyclic JSON")
        ancestors.add(identity)
        try:
            if type(item) is dict:
                for key, child in item.items():
                    if type(key) is not str:
                        raise ValueError("JSON keys must be strings")
                    visit(child)
            else:
                for child in item:
                    visit(child)
        finally:
            ancestors.remove(identity)

    try:
        visit(value)
        return json.dumps(value, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    except (RecursionError, OverflowError) as exc:
        raise ValueError("JSON value too deeply nested") from exc


@dataclass(frozen=True, init=False)
class ValidationResult:
    """Explicit outcome and JSON feedback, returned by a trusted validator.

    ``feedback`` is returned as a fresh copy on every access.
    """

    status: str
    _feedback: str = field(repr=False)

    def __init__(self, status: str, feedback=None):
        if type(status) is not str or status not in ("passed", "continue", "blocked"):
            raise ValueError("invalid validation status")
        encoded = _encode(feedback)
        object.__setattr__(self, "status", status)
        object.__setattr__(self, "_feedback", encoded)

    @property
    def feedback(self):
        return json.loads(self._feedback)


@dataclass(frozen=True, init=False)
class ValidationContext:
    """Frozen execution identity and snapshots of response and artifacts.

    Each access to response or artifacts returns a fresh JSON copy. Artifacts
    must be a mapping of artifact names to committed JSON values, supplied by
    the host from the current invocation. ``session`` may be None.
    """

    role: str
    instance: str
    run: str
    problem: str
    round: int
    session: str | None
    _response: str = field(repr=False)
    _artifacts: str = field(repr=False)

    def __init__(self, *, role, instance, run, problem, round, session, response, artifacts):
        for name, value in (("role", role), ("instance", instance), ("run", run), ("problem", problem)):
            if type(value) is not str or not value:
                raise ValueError(f"{name} must be a nonempty string")
            object.__setattr__(self, name, value)
        if type(round) is not int or round < 0:
            raise ValueError("round must be a nonnegative integer")
        if session is not None and (type(session) is not str or not session):
            raise ValueError("session must be a nonempty string or None")
        if type(artifacts) is not dict:
            raise ValueError("artifacts must be a JSON object")
        object.__setattr__(self, "round", round)
        object.__setattr__(self, "session", session)
        object.__setattr__(self, "_response", _encode(response))
        object.__setattr__(self, "_artifacts", _encode(artifacts))

    @property
    def response(self):
        return json.loads(self._response)

    @property
    def artifacts(self):
        return json.loads(self._artifacts)


_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,127}\Z", re.ASCII)


class ValidatorRegistry:
    """Host-owned registry of named, trusted validation callables."""

    def __init__(self):
        self._validators: dict[str, Callable[[ValidationContext], ValidationResult]] = {}

    def register(self, name: str, validator: Callable[[ValidationContext], ValidationResult]):
        if type(name) is not str or not _NAME.fullmatch(name) or not callable(validator):
            raise ValueError("invalid validator name or callable")
        if name in self._validators:
            raise ValueError("validator already registered")
        self._validators[name] = validator

    def contains(self, name: str) -> bool:
        return type(name) is str and name in self._validators

    def validate(self, name: str, context: ValidationContext) -> ValidationResult:
        if type(name) is not str or not _NAME.fullmatch(name) or name not in self._validators:
            raise ValidatorExecutionError("validator_not_registered")
        if type(context) is not ValidationContext:
            raise ValidatorExecutionError("invalid_validation_context")
        try:
            result = self._validators[name](context)
        except Exception:
            raise ValidatorExecutionError("validator_execution_failed") from None
        if type(result) is not ValidationResult:
            raise ValidatorExecutionError("invalid_validator_result")
        return result
