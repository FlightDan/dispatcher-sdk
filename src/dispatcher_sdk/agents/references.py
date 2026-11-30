"""Explicit, scoped references to agent results and artifacts."""
from dataclasses import dataclass
import re

_IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_-]*"
_REF = re.compile(rf"^(?P<agent>{_IDENTIFIER})\.(?P<member>output|status|progress|tags|artifacts\.(?P<artifact>{_IDENTIFIER}))$")


@dataclass(frozen=True)
class AgentRef:
    agent: str
    member: str

    def __post_init__(self) -> None:
        if not isinstance(self.agent, str) or not re.fullmatch(_IDENTIFIER, self.agent) or not isinstance(self.member, str) or self.member not in {"output", "status", "progress", "tags"}:
            raise ValueError("invalid agent reference")

    @classmethod
    def parse(cls, value: str) -> "AgentRef":
        if not isinstance(value, str):
            raise ValueError("reference must be a string")
        match = _REF.fullmatch(value)
        if not match or match.group("artifact"):
            raise ValueError(f"invalid agent reference: {value!r}")
        return cls(match.group("agent"), match.group("member"))

    def __str__(self) -> str:
        return f"{self.agent}.{self.member}"


@dataclass(frozen=True)
class ArtifactRef:
    agent: str
    name: str

    def __post_init__(self) -> None:
        if not isinstance(self.agent, str) or not re.fullmatch(_IDENTIFIER, self.agent) or not isinstance(self.name, str) or not re.fullmatch(_IDENTIFIER, self.name):
            raise ValueError("invalid artifact reference")

    @classmethod
    def parse(cls, value: str) -> "ArtifactRef":
        if not isinstance(value, str):
            raise ValueError("reference must be a string")
        match = _REF.fullmatch(value)
        if not match or not match.group("artifact"):
            raise ValueError(f"invalid artifact reference: {value!r}")
        return cls(match.group("agent"), match.group("artifact"))

    def __str__(self) -> str:
        return f"{self.agent}.artifacts.{self.name}"
