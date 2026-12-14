"""Triad encoding/decoding utilities, replay suspension signal, and reactive Ticket proxy."""

from __future__ import annotations

import asyncio
from collections.abc import Generator, Mapping, Sequence
import contextvars
from dataclasses import fields, is_dataclass
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from ..workspace.git_store import normalize_relative_path
from .contracts import (
    ArtifactHandle,
    ContractError,
    GitCommitRef,
    Snapshot,
    TriadBoundaryError,
    WorkflowError,
)

if TYPE_CHECKING:
    from ._dsl import WorkflowContext

T = TypeVar("T")
_ACTIVE_CTX: contextvars.ContextVar[WorkflowContext | None] = contextvars.ContextVar("dispatcher_wf_ctx", default=None)


class _SuspendWorkflow(Exception):
    """Internal control-flow signal suspending replay cleanly until pending tickets settle."""

    def __init__(self, waiting_ticket_ids: Sequence[str] = ()) -> None:
        self.waiting_ticket_ids = tuple(waiting_ticket_ids)
        super().__init__("suspend workflow replay")


def _require_ctx() -> WorkflowContext:
    ctx = _ACTIVE_CTX.get()
    if ctx is None:
        raise ContractError("Role / Step / Subworkflow must be invoked inside an active @workflow or @subworkflow")
    return ctx


def _run_awaitable_sync(awaitable: Any) -> Any:
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(awaitable)
    finally:
        loop.close()


def _extract_tickets_and_encode(value: Any, *, lineage: list[tuple[str, int]]) -> Any:
    if isinstance(value, Ticket):
        pair = (value.ticket_id, int(value.rev))
        if pair not in lineage:
            lineage.append(pair)
        return {"__sdk_ticket__": value.ticket_id, "rev": int(value.rev)}
    if isinstance(value, Snapshot):
        if value.fault is not None:
            raise value.fault
        pair = (value.ticket_id, int(value.rev))
        if pair not in lineage:
            lineage.append(pair)
        return {"__sdk_snapshot__": value.ticket_id, "rev": int(value.rev)}
    if getattr(value, "fault", None) is not None:
        raise value.fault
    if isinstance(value, ArtifactHandle):
        return {"__sdk_artifact__": value.to_dict()}
    if isinstance(value, GitCommitRef):
        return {"__sdk_git_commit__": value.to_dict()}
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: _extract_tickets_and_encode(getattr(value, f.name), lineage=lineage) for f in fields(value)}
    if isinstance(value, (list, tuple)):
        return [_extract_tickets_and_encode(item, lineage=lineage) for item in value]
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise ContractError(f"workflow input mapping keys must be strings, got {type(k).__name__}")
            out[k] = _extract_tickets_and_encode(v, lineage=lineage)
        return out
    return value


def _encode_subworkflow_output(
    value: Any,
    *,
    lineage: list[tuple[str, int]],
    artifacts: dict[str, ArtifactHandle],
    git_commits: list[GitCommitRef],
) -> Any:
    if isinstance(value, Snapshot):
        if value.fault is not None:
            raise value.fault
        pair = (value.ticket_id, int(value.rev))
        if pair not in lineage:
            lineage.append(pair)
        for name, handle in value.artifacts.items():
            artifacts.setdefault(name, handle)
        if value.git_commit is not None:
            git_commits.append(value.git_commit)
        return value.data
    if getattr(value, "fault", None) is not None:
        raise value.fault
    if isinstance(value, ArtifactHandle):
        artifacts.setdefault(value.name, value)
        return value.to_dict()
    if isinstance(value, GitCommitRef):
        git_commits.append(value)
        return value.to_dict()
    if is_dataclass(value) and not isinstance(value, type):
        return {
            f.name: _encode_subworkflow_output(
                getattr(value, f.name), lineage=lineage, artifacts=artifacts, git_commits=git_commits
            )
            for f in fields(value)
        }
    if isinstance(value, (list, tuple)):
        return [
            _encode_subworkflow_output(x, lineage=lineage, artifacts=artifacts, git_commits=git_commits) for x in value
        ]
    if isinstance(value, Mapping):
        return {
            str(k): _encode_subworkflow_output(v, lineage=lineage, artifacts=artifacts, git_commits=git_commits)
            for k, v in value.items()
        }
    return value


def _materialize_runtime_inputs(
    value: Any,
    *,
    snapshots_by_tid: Mapping[str, Snapshot[Any]],
    for_agent_json: bool,
    blob_store: Any = None,
    git_store: Any = None,
) -> Any:
    if isinstance(value, Mapping):
        if "__sdk_ticket__" in value and set(value) == {"__sdk_ticket__", "rev"}:
            tid = str(value["__sdk_ticket__"])
            snap = snapshots_by_tid.get(tid)
            if snap is None:
                raise WorkflowError(f"upstream ticket {tid!r} snapshot is missing")
            return snap.to_agent_ref() if for_agent_json else snap
        if "__sdk_snapshot__" in value and set(value) == {"__sdk_snapshot__", "rev"}:
            tid = str(value["__sdk_snapshot__"])
            snap = snapshots_by_tid.get(tid)
            if snap is None:
                raise WorkflowError(f"upstream ticket {tid!r} snapshot is missing")
            return snap.to_agent_ref() if for_agent_json else snap
        if "_sdk_triad_snapshot" in value:
            tid = str(value["ticket_id"])
            snap = snapshots_by_tid.get(tid)
            if for_agent_json:
                return snap.to_agent_ref() if snap is not None else dict(value)
            return snap if snap is not None else value
        if "__sdk_artifact__" in value and set(value) == {"__sdk_artifact__"}:
            ah = ArtifactHandle.from_dict(value["__sdk_artifact__"], blob_store=blob_store)
            return ah.to_dict() if for_agent_json else ah
        if "__sdk_git_commit__" in value and set(value) == {"__sdk_git_commit__"}:
            gc = GitCommitRef.from_dict(value["__sdk_git_commit__"], git_store=git_store)
            return gc.to_dict() if for_agent_json else gc
        return {
            k: _materialize_runtime_inputs(
                v,
                snapshots_by_tid=snapshots_by_tid,
                for_agent_json=for_agent_json,
                blob_store=blob_store,
                git_store=git_store,
            )
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            _materialize_runtime_inputs(
                v,
                snapshots_by_tid=snapshots_by_tid,
                for_agent_json=for_agent_json,
                blob_store=blob_store,
                git_store=git_store,
            )
            for v in value
        ]
    return value


def _collect_git_commits(value: Any, out: list[GitCommitRef]) -> None:
    if isinstance(value, Snapshot):
        if value.git_commit is not None:
            out.append(value.git_commit)
    elif isinstance(value, GitCommitRef):
        out.append(value)
    elif isinstance(value, list):
        for item in value:
            _collect_git_commits(item, out)
    elif isinstance(value, Mapping):
        if "_sdk_triad_snapshot" in value and value.get("git_commit"):
            out.append(GitCommitRef.from_dict(value["git_commit"]))
        elif "__sdk_git_commit__" in value:
            out.append(GitCommitRef.from_dict(value["__sdk_git_commit__"]))
        else:
            for item in value.values():
                _collect_git_commits(item, out)


def _collect_artifacts(value: Any, out: dict[str, ArtifactHandle]) -> None:
    if isinstance(value, Snapshot):
        for k, h in value.artifacts.items():
            out.setdefault(k, h)
    elif isinstance(value, ArtifactHandle):
        out.setdefault(value.name, value)
    elif isinstance(value, list):
        for item in value:
            _collect_artifacts(item, out)
    elif isinstance(value, Mapping):
        if "_sdk_triad_snapshot" in value and isinstance(value.get("artifacts"), Mapping):
            for k, raw in value["artifacts"].items():
                out.setdefault(str(k), ArtifactHandle.from_dict(raw))
        elif "__sdk_artifact__" in value:
            h = ArtifactHandle.from_dict(value["__sdk_artifact__"])
            out.setdefault(h.name, h)
        else:
            for item in value.values():
                _collect_artifacts(item, out)


def _unwrap_for_input_schema(value: Any) -> Any:
    if isinstance(value, Snapshot):
        return value.data
    if isinstance(value, ArtifactHandle):
        return value.to_dict()
    if isinstance(value, GitCommitRef):
        return value.to_dict()
    if isinstance(value, Mapping):
        return {str(k): _unwrap_for_input_schema(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_unwrap_for_input_schema(v) for v in value]
    return value


def _normalize_consumed(consumed: Mapping[str, str] | Sequence[str] | None) -> dict[str, str]:
    if consumed is None:
        return {}
    if isinstance(consumed, Mapping):
        return {str(k): normalize_relative_path(v) for k, v in consumed.items()}
    return {str(k): f".sdk/inputs/{k}" for k in consumed}


class Ticket(Generic[T]):
    """Durable, versioned reactive handle to an asynchronous Role, Step, or Subworkflow invocation."""

    __slots__ = ("_ctx", "ticket_id", "rev", "role", "instance_key", "kind", "reworkable")

    def __init__(
        self,
        *,
        ctx: WorkflowContext,
        ticket_id: str,
        rev: int,
        role: str,
        instance_key: str | None,
        kind: str,
        reworkable: bool,
    ) -> None:
        self._ctx = ctx
        self.ticket_id = ticket_id
        self.rev = int(rev)
        self.role = role
        self.instance_key = instance_key
        self.kind = kind
        self.reworkable = reworkable

    def __await__(self) -> Generator[Any, None, Snapshot[T]]:
        snap = self._ctx._resolve_ticket(self)
        if False:
            yield None
        return snap

    def __getitem__(self, key: str) -> Any:
        raise TriadBoundaryError(
            f"Direct indexing ticket[{key!r}] is forbidden; `await ticket` first and read "
            "snapshot.data, snapshot.artifacts[name], or snapshot.git_commit."
        )

    def __repr__(self) -> str:
        return f"Ticket({self.ticket_id!r}, rev={self.rev})"


def _rebind_triad_refs(value: Any, blobs: Any, git: Any) -> Any:
    if isinstance(value, ArtifactHandle):
        return value.bind_store(blobs)
    if isinstance(value, GitCommitRef):
        return value.bind_store(git)
    if isinstance(value, Snapshot):
        if value.git_commit is not None:
            value.git_commit = value.git_commit.bind_store(git)
        for k, v in list(value.artifacts._items.items()):
            value.artifacts._items[k] = v.bind_store(blobs)
        return value
    if isinstance(value, list):
        return [_rebind_triad_refs(x, blobs, git) for x in value]
    if isinstance(value, tuple):
        return tuple(_rebind_triad_refs(x, blobs, git) for x in value)
    if isinstance(value, dict):
        return {k: _rebind_triad_refs(v, blobs, git) for k, v in value.items()}
    return value


__all__ = [
    "Ticket",
    "_ACTIVE_CTX",
    "_SuspendWorkflow",
    "_collect_artifacts",
    "_collect_git_commits",
    "_encode_subworkflow_output",
    "_extract_tickets_and_encode",
    "_materialize_runtime_inputs",
    "_normalize_consumed",
    "_rebind_triad_refs",
    "_require_ctx",
    "_run_awaitable_sync",
    "_unwrap_for_input_schema",
]
