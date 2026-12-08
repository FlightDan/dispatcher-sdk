"""Immutable Triad handoff contracts, Snapshot, unified Decision, and policy types."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, field
import math
from pathlib import Path
from typing import Any, Callable, Generic, Literal, TypeVar

from ._schema import (
    ContractError,
    SchemaValidationError,
    WorkflowError,
    compile_schema,
    synthesize_mock,
    validate_schema,
)

T = TypeVar("T")

VALID_DECISION_ACTIONS = frozenset({"ok", "rework", "retry", "wait", "waive", "escalate", "abort"})
_MEDIA_TYPES = {
    ".json": "application/json",
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/markdown; charset=utf-8",
    ".log": "text/plain; charset=utf-8",
    ".xml": "application/xml",
    ".yaml": "application/yaml",
    ".yml": "application/yaml",
    ".jar": "application/java-archive",
    ".zip": "application/zip",
    ".gz": "application/gzip",
    ".png": "image/png",
    ".html": "text/html; charset=utf-8",
}


class TriadBoundaryError(ContractError, PermissionError):
    """Raised when code attempts forbidden arbitrary workspace access outside the Immutable Triad."""


class UndeclaredArtifactError(ContractError, KeyError):
    """Raised when accessing or producing an artifact not declared in the whitelist."""


class DirtyWorkspaceError(ContractError):
    """Raised when an ephemeral workspace contains forbidden or undeclared dirty files at settlement."""

    def __init__(self, message: str, *, dirty_paths: Sequence[str] = ()) -> None:
        self.dirty_paths = tuple(dirty_paths)
        super().__init__(message)


class InvalidReworkTargetError(ContractError):
    """Raised when a decision requests rework on an unreachable, non-reworkable, or unknown target."""


class GitMergeConflictError(WorkflowError, RuntimeError):
    """Raised when merging multiple Git commit snapshots encounters conflicts."""

    def __init__(self, message: str, *, conflicts: Sequence[str] = ()) -> None:
        self.conflicts = tuple(conflicts)
        super().__init__(message)


class CircuitBreakerTrippedError(WorkflowError, RuntimeError):
    """Raised or surfaced when a converge loop exceeds its CircuitBreakerPolicy bounds."""

    def __init__(self, message: str, *, report: dict[str, Any] | None = None) -> None:
        self.report = dict(report or {})
        super().__init__(message)


class WorkflowExecutionError(WorkflowError, RuntimeError):
    """Raised when a workflow fails or is aborted."""

    def __init__(
        self,
        message: str,
        *,
        ticket_id: str | None = None,
        error_type: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.ticket_id = ticket_id
        self.error_type = error_type
        self.details = dict(details or {})
        super().__init__(message)


def _guess_media_type(rel_path: str | None, kind: str = "file") -> str:
    if kind == "json":
        return "application/json"
    if kind == "text":
        return "text/plain; charset=utf-8"
    if rel_path:
        suffix = Path(rel_path).suffix.lower()
        if suffix in _MEDIA_TYPES:
            return _MEDIA_TYPES[suffix]
    return "application/octet-stream"


@dataclass(frozen=True, slots=True)
class ArtifactDecl:
    """Whitelist declaration for an artifact exported by a Role or Step."""

    name: str
    path: str
    required: bool = True
    media_type: str | None = None
    kind: Literal["file", "text", "json", "bytes"] = "file"
    include_in_git: bool = False

    @classmethod
    def normalize_map(cls, raw: Mapping[str, Any] | None) -> dict[str, ArtifactDecl]:
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            raise ContractError("declared_artifacts must be a mapping")
        out: dict[str, ArtifactDecl] = {}
        for name, spec in raw.items():
            if not isinstance(name, str) or not name.strip():
                raise ContractError("declared artifact name must be a non-empty string")
            if isinstance(spec, ArtifactDecl):
                if spec.name != name:
                    raise ContractError(f"artifact declaration name mismatch: {name!r} != {spec.name!r}")
                out[name] = spec
            elif isinstance(spec, str):
                out[name] = cls(name=name, path=spec, media_type=_guess_media_type(spec))
            elif isinstance(spec, Mapping):
                rel_path = spec.get("path")
                if not isinstance(rel_path, str) or not rel_path.strip():
                    raise ContractError(f"declared_artifacts[{name!r}].path must be a non-empty relative path")
                kind = str(spec.get("kind", spec.get("type", "file")))
                if kind not in {"file", "text", "json", "bytes"}:
                    raise ContractError(f"unsupported declared artifact kind {kind!r}")
                media = spec.get("media_type") or _guess_media_type(rel_path, kind)
                out[name] = cls(
                    name=name,
                    path=rel_path,
                    required=bool(spec.get("required", True)),
                    media_type=str(media),
                    kind=kind,  # type: ignore[arg-type]
                    include_in_git=bool(spec.get("include_in_git", False)),
                )
            else:
                raise ContractError(f"invalid artifact declaration for {name!r}")
        return out


@dataclass(frozen=True, slots=True)
class ArtifactHandle:
    """Immutable content-addressed reference to a declared Artifact stored in `.sdk/blobs/`."""

    name: str
    sha256: str
    size_bytes: int
    media_type: str = "application/octet-stream"
    source_path: str | None = None
    kind: str = "file"
    _blob_store: Any = field(default=None, repr=False, compare=False)

    def bind_store(self, blob_store: Any) -> ArtifactHandle:
        return ArtifactHandle(
            name=self.name,
            sha256=self.sha256,
            size_bytes=self.size_bytes,
            media_type=self.media_type,
            source_path=self.source_path,
            kind=self.kind,
            _blob_store=blob_store,
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (
            self.__class__,
            (self.name, self.sha256, self.size_bytes, self.media_type, self.source_path, self.kind, None),
        )

    def read_bytes(self) -> bytes:
        if self._blob_store is None:
            raise ContractError(f"artifact {self.name!r} is detached from a BlobStore")
        return self._blob_store.get_bytes(self)

    def read_text(self, encoding: str = "utf-8") -> str:
        return self.read_bytes().decode(encoding)

    def read_json(self) -> Any:
        import json

        return json.loads(self.read_text(encoding="utf-8"))

    def materialize(self, dest_path: str | Path, *, read_only: bool = True) -> Path:
        if self._blob_store is None:
            raise ContractError(f"artifact {self.name!r} is detached from a BlobStore")
        return self._blob_store.materialize(self, Path(dest_path), read_only=read_only)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "media_type": self.media_type,
            "source_path": self.source_path,
            "kind": self.kind,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any], *, blob_store: Any = None) -> ArtifactHandle:
        return cls(
            name=str(payload["name"]),
            sha256=str(payload["sha256"]),
            size_bytes=int(payload["size_bytes"]),
            media_type=str(payload.get("media_type", "application/octet-stream")),
            source_path=payload.get("source_path"),
            kind=str(payload.get("kind", "file")),
            _blob_store=blob_store,
        )


class ArtifactMap(Mapping[str, ArtifactHandle]):
    """Read-only whitelist mapping of declared artifacts."""

    __slots__ = ("_items", "_declared_names")

    def __init__(
        self,
        items: Mapping[str, ArtifactHandle] | None = None,
        *,
        declared_names: Sequence[str] | None = None,
    ) -> None:
        self._items: dict[str, ArtifactHandle] = dict(items or {})
        self._declared_names = frozenset(declared_names if declared_names is not None else self._items.keys())

    def __getitem__(self, name: str) -> ArtifactHandle:
        if name not in self._items:
            if name not in self._declared_names:
                raise UndeclaredArtifactError(
                    f"artifact {name!r} is not declared in whitelist {sorted(self._declared_names)!r}"
                )
            raise UndeclaredArtifactError(f"declared optional artifact {name!r} was not produced")
        return self._items[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, name: object) -> bool:
        return name in self._items

    def __repr__(self) -> str:
        return f"ArtifactMap({self._items!r})"

    def to_dict(self) -> dict[str, dict[str, Any]]:
        return {k: v.to_dict() for k, v in self._items.items()}

    def __getstate__(self) -> tuple[dict[str, ArtifactHandle], frozenset[str]]:
        return (self._items, self._declared_names)

    def __setstate__(self, state: tuple[dict[str, ArtifactHandle], frozenset[str]]) -> None:
        self._items, self._declared_names = state


@dataclass(frozen=True, slots=True)
class GitCommitRef:
    """Immutable Git commit pair `(base_sha, head_sha)` inside the Run-shared bare Git store."""

    repo_id: str
    base_sha: str
    head_sha: str
    ref_name: str | None = None
    changed_paths: tuple[str, ...] = ()
    _git_store: Any = field(default=None, repr=False, compare=False)

    def bind_store(self, git_store: Any) -> GitCommitRef:
        return GitCommitRef(
            repo_id=self.repo_id,
            base_sha=self.base_sha,
            head_sha=self.head_sha,
            ref_name=self.ref_name,
            changed_paths=self.changed_paths,
            _git_store=git_store,
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (
            self.__class__,
            (self.repo_id, self.base_sha, self.head_sha, self.ref_name, self.changed_paths, None),
        )

    def read_bytes(self, rel_path: str) -> bytes:
        if self._git_store is None:
            raise ContractError("GitCommitRef is detached from a GitStore")
        return self._git_store.read_bytes(self.head_sha, rel_path)

    def read_file(self, rel_path: str, *, encoding: str = "utf-8") -> str:
        return self.read_bytes(rel_path).decode(encoding)

    def list_files(self, rel_path: str = "") -> list[str]:
        if self._git_store is None:
            raise ContractError("GitCommitRef is detached from a GitStore")
        return self._git_store.list_files(self.head_sha, rel_path)

    def changed_files(self) -> tuple[str, ...]:
        if self.changed_paths or self._git_store is None:
            return self.changed_paths
        return self._git_store.changed_paths(self.base_sha, self.head_sha)

    def to_dict(self) -> dict[str, Any]:
        return {
            "repo_id": self.repo_id,
            "base_sha": self.base_sha,
            "head_sha": self.head_sha,
            "ref_name": self.ref_name,
            "changed_paths": list(self.changed_paths),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any], *, git_store: Any = None) -> GitCommitRef:
        return cls(
            repo_id=str(payload["repo_id"]),
            base_sha=str(payload["base_sha"]),
            head_sha=str(payload["head_sha"]),
            ref_name=payload.get("ref_name"),
            changed_paths=tuple(payload.get("changed_paths") or ()),
            _git_store=git_store,
        )


class Snapshot(Generic[T]):
    """Immutable Triad Snapshot: Schema-validated ``data``, whitelist ``artifacts``, and ``git_commit``."""

    __slots__ = (
        "ticket_id",
        "rev",
        "role",
        "instance_key",
        "_data",
        "artifacts",
        "git_commit",
        "session_id",
        "invocation_id",
        "input_lineage",
        "waived",
    )

    def __init__(
        self,
        *,
        ticket_id: str,
        rev: int,
        role: str,
        instance_key: str | None = None,
        data: T,
        artifacts: ArtifactMap | Mapping[str, ArtifactHandle] | None = None,
        git_commit: GitCommitRef | None = None,
        session_id: str | None = None,
        invocation_id: str | None = None,
        input_lineage: Sequence[tuple[str, int]] = (),
        waived: bool = False,
        declared_artifact_names: Sequence[str] | None = None,
    ) -> None:
        self.ticket_id = ticket_id
        self.rev = int(rev)
        self.role = role
        self.instance_key = instance_key
        self._data = deepcopy(data)
        self.artifacts = (
            artifacts if isinstance(artifacts, ArtifactMap) else ArtifactMap(artifacts, declared_names=declared_artifact_names)
        )
        self.git_commit = git_commit
        self.session_id = session_id
        self.invocation_id = invocation_id
        self.input_lineage = tuple((str(tid), int(r)) for tid, r in input_lineage)
        self.waived = bool(waived)

    @property
    def data(self) -> T:
        return deepcopy(self._data)

    @property
    def workspace(self) -> Any:
        raise TriadBoundaryError(
            "External access to ephemeral workspaces is forbidden; use immutable snapshot.data, "
            "snapshot.artifacts[name], or snapshot.git_commit."
        )

    @property
    def workspace_path(self) -> Any:
        raise TriadBoundaryError(
            "External access to ephemeral workspace paths is forbidden; use immutable snapshot.data, "
            "snapshot.artifacts[name], or snapshot.git_commit."
        )

    def __getitem__(self, key: str) -> Any:
        raise TriadBoundaryError(
            f"Direct workspace/path indexing snapshot[{key!r}] is forbidden; access "
            "snapshot.data, snapshot.artifacts[name], or snapshot.git_commit instead."
        )

    def to_triad_ref(self) -> dict[str, Any]:
        return {
            "_sdk_triad_snapshot": True,
            "ticket_id": self.ticket_id,
            "rev": self.rev,
            "role": self.role,
            "instance_key": self.instance_key,
            "data": self.data,
            "artifacts": self.artifacts.to_dict(),
            "git_commit": None if self.git_commit is None else self.git_commit.to_dict(),
            "session_id": self.session_id,
            "waived": self.waived,
        }

    def __repr__(self) -> str:
        return (
            f"Snapshot(ticket_id={self.ticket_id!r}, rev={self.rev}, role={self.role!r}, "
            f"artifacts={list(self.artifacts)!r}, git_commit={self.git_commit!r})"
        )

    def __getstate__(self) -> dict[str, Any]:
        return {slot: getattr(self, slot) for slot in self.__slots__}

    def __setstate__(self, state: dict[str, Any]) -> None:
        for slot, val in state.items():
            setattr(self, slot, val)


@dataclass(frozen=True, slots=True)
class Decision:
    """Unified decision receipt shared by Reviewer `decide()` and branch-scoped Fault Supervisors."""

    action: Literal["ok", "rework", "retry", "wait", "waive", "escalate", "abort"]
    target: Any = None
    instructions: str | None = None
    wait_key: str | None = None
    fallback_data: Any = None
    report: dict[str, Any] | None = None
    reason: str | None = None
    progress_metric: float | int | None = None
    data: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.action not in VALID_DECISION_ACTIONS:
            raise ContractError(f"unsupported decision action {self.action!r}")

    @classmethod
    def ok(
        cls,
        reason: str | None = None,
        *,
        data: dict[str, Any] | None = None,
        progress_metric: float | int | None = None,
    ) -> Decision:
        return cls(action="ok", reason=reason, data=data, progress_metric=progress_metric)

    @classmethod
    def rework(
        cls,
        target: Any,
        instructions: str = "",
        *,
        progress_metric: float | int | None = None,
        reason: str | None = None,
    ) -> Decision:
        if target is None or (isinstance(target, str) and not target.strip()):
            raise InvalidReworkTargetError("rework decision requires a non-empty target")
        return cls(
            action="rework",
            target=target,
            instructions=instructions,
            progress_metric=progress_metric,
            reason=reason,
        )

    @classmethod
    def retry(cls, instructions: str = "", *, target: Any = None, reason: str | None = None) -> Decision:
        return cls(action="retry", target=target, instructions=instructions, reason=reason)

    @classmethod
    def wait(cls, wait_key: str, *, reason: str | None = None) -> Decision:
        if not isinstance(wait_key, str) or not wait_key.strip():
            raise ContractError("wait decision requires a non-empty wait_key")
        return cls(action="wait", wait_key=wait_key, reason=reason)

    @classmethod
    def waive(cls, fallback_data: Any = None, *, target: Any = None, reason: str | None = None) -> Decision:
        return cls(action="waive", target=target, fallback_data=fallback_data, reason=reason)

    @classmethod
    def escalate(cls, report: dict[str, Any] | None = None, *, reason: str | None = None) -> Decision:
        return cls(action="escalate", report=report, reason=reason)

    @classmethod
    def abort(cls, reason: str = "aborted", *, report: dict[str, Any] | None = None) -> Decision:
        return cls(action="abort", reason=reason, report=report)

    def to_dict(self) -> dict[str, Any]:
        target_val: str | None = None
        if self.target is not None:
            tid = getattr(self.target, "ticket_id", None)
            if isinstance(tid, str) and tid:
                target_val = tid
            elif getattr(self.target, "instance_key", None) is not None and hasattr(self.target, "name"):
                target_val = f"{self.target.name}[{self.target.instance_key}]"
            elif hasattr(self.target, "name"):
                target_val = str(self.target.name)
            else:
                target_val = str(self.target)
        return {
            "action": self.action,
            "target": target_val,
            "instructions": self.instructions,
            "wait_key": self.wait_key,
            "fallback_data": self.fallback_data,
            "report": self.report,
            "reason": self.reason,
            "progress_metric": self.progress_metric,
            "data": self.data,
        }

    @classmethod
    def coerce(cls, raw: Any) -> Decision:
        if isinstance(raw, Decision):
            return raw
        if isinstance(raw, Snapshot):
            raw = raw.data
        if isinstance(raw, bool):
            if raw is True:
                return cls.ok()
            raise ContractError("boolean False cannot specify a rework target; return Decision.rework(target, ...)")
        if isinstance(raw, Mapping):
            action = raw.get("action")
            if not isinstance(action, str) or action not in VALID_DECISION_ACTIONS:
                raise ContractError(f"invalid or missing decision action in {raw!r}")
            return cls(
                action=action,  # type: ignore[arg-type]
                target=raw.get("target"),
                instructions=raw.get("instructions"),
                wait_key=raw.get("wait_key"),
                fallback_data=raw.get("fallback_data"),
                report=raw.get("report"),
                reason=raw.get("reason"),
                progress_metric=raw.get("progress_metric"),
                data=raw.get("data"),
            )
        raise ContractError(f"cannot coerce {type(raw).__name__} into Decision")


@dataclass(frozen=True, slots=True)
class CircuitBreakerPolicy:
    """Convergence loop safety bounds."""

    max_rounds: int | None = None
    max_stagnant_rounds: int | None = None
    max_rounds_per_target: int | None = None
    metric_goal: Literal["minimize", "maximize"] = "minimize"
    progress_metric: Callable[..., float | int] | None = None

    def __post_init__(self) -> None:
        for name in ("max_rounds", "max_stagnant_rounds", "max_rounds_per_target"):
            val = getattr(self, name)
            if val is not None and (type(val) is not int or val < 1):
                raise ContractError(f"{name} must be a positive integer or None")
        if self.metric_goal not in ("minimize", "maximize"):
            raise ContractError("metric_goal must be 'minimize' or 'maximize'")


@dataclass(frozen=True, slots=True)
class SupervisionPolicy:
    """Branch-scoped fault supervision and periodic inspection policy."""

    supervisor: Any
    every_assignments: int | None = None
    max_retries: int = 1
    deadline: float | None = None

    def __post_init__(self) -> None:
        if self.supervisor is None:
            raise ContractError("SupervisionPolicy requires a supervisor role or callable")
        if self.every_assignments is not None and (
            type(self.every_assignments) is not int or self.every_assignments < 1
        ):
            raise ContractError("every_assignments must be a positive integer or None")
        if type(self.max_retries) is not int or self.max_retries < 0:
            raise ContractError("max_retries must be a non-negative integer")
        if self.deadline is not None and (
            type(self.deadline) not in (int, float) or not math.isfinite(self.deadline) or self.deadline <= 0
        ):
            raise ContractError("deadline must be a finite positive timestamp or None")


__all__ = [
    "ArtifactDecl",
    "ArtifactHandle",
    "ArtifactMap",
    "CircuitBreakerPolicy",
    "CircuitBreakerTrippedError",
    "ContractError",
    "Decision",
    "DirtyWorkspaceError",
    "GitCommitRef",
    "GitMergeConflictError",
    "InvalidReworkTargetError",
    "SchemaValidationError",
    "Snapshot",
    "SupervisionPolicy",
    "TriadBoundaryError",
    "UndeclaredArtifactError",
    "VALID_DECISION_ACTIONS",
    "WorkflowError",
    "WorkflowExecutionError",
    "_guess_media_type",
    "compile_schema",
    "synthesize_mock",
    "validate_schema",
]
