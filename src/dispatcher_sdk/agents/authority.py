"""Compare host-captured dynamic-call admission to a public Kernel effect.

This comparison does not itself check that the execution is still live or
atomically bind the later dispatch to Kernel authority. A caller must obtain
and use the record through the public Kernel interface and provide any needed
fencing at the dispatch boundary. Recovery decisions are never live admission.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import json
import math

from dispatcher_sdk.execution_kernel.contracts import EffectRecord


_EFFECT_NAME = "agent.call.admission"


def _canonical(value):
    ancestors = set()

    def check(item):
        if item is None or type(item) in (bool, int, str):
            return
        if type(item) is float:
            if not math.isfinite(item):
                raise ValueError("expected finite JSON")
            return
        if type(item) not in (dict, list):
            raise ValueError("expected JSON values")
        identity = id(item)
        if identity in ancestors:
            raise ValueError("expected acyclic JSON")
        ancestors.add(identity)
        try:
            if type(item) is dict:
                for key, child in item.items():
                    if type(key) is not str:
                        raise ValueError("JSON object keys must be strings")
                    check(child)
            else:
                for child in item:
                    check(child)
        finally:
            ancestors.remove(identity)

    try:
        check(value)
        return json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    except (RecursionError, OverflowError) as exc:
        raise ValueError("JSON value is too deeply nested") from exc


@dataclass(frozen=True, init=False)
class AdmissionOrigin:
    """Immutable identity and JSON snapshots captured by the trusted host.

    ``classify(record)`` returns ``pending`` for a matching prepared/performing
    effect, ``admitted`` for an ordinary matching commit, ``rejected`` for an
    identity/content mismatch, and ``unknown`` for missing, malformed,
    indeterminate, not-applied, or recovery-resolved evidence. Only admitted
    is suitable for considering dispatch, subject to the caller's live fence.
    """

    effect_id: str
    execution_id: str
    lease_id: str
    attempt: int
    fence: int
    _request: str = field(repr=False)
    _response: str = field(repr=False)

    def __init__(self, *, effect_id, execution_id, lease_id, attempt, fence, request, response):
        for label, value in (("effect_id", effect_id), ("execution_id", execution_id), ("lease_id", lease_id)):
            if type(value) is not str or not value:
                raise ValueError(f"{label} must be a nonempty string")
            object.__setattr__(self, label, value)
        for label, value in (("attempt", attempt), ("fence", fence)):
            if type(value) is not int or value < 1:
                raise ValueError(f"{label} must be a positive integer")
            object.__setattr__(self, label, value)
        object.__setattr__(self, "_request", _canonical(request))
        object.__setattr__(self, "_response", _canonical(response))

    @property
    def request(self):
        return json.loads(self._request)

    @property
    def response(self):
        return json.loads(self._response)

    def classify(self, record: EffectRecord | None) -> str:
        if not isinstance(record, EffectRecord):
            return "unknown"
        if (record.effect_id != self.effect_id or record.execution_id != self.execution_id
                or record.lease_id != self.lease_id or record.attempt != self.attempt
                or record.fence != self.fence or record.name != _EFFECT_NAME):
            return "rejected"
        try:
            if _canonical(record.request) != self._request:
                return "rejected"
            if any(value is not None for value in (record.recovery_id, record.recovery_decision, record.resolved_at)):
                return "unknown"
            if record.state in ("prepared", "performing"):
                return "pending"
            if record.state != "committed" or record.indeterminate_at is not None:
                return "unknown"
            return "admitted" if _canonical(record.response) == self._response else "rejected"
        except (TypeError, ValueError):
            return "unknown"
