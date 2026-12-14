"""DSL primitives: Role, StepContext, @step, @subworkflow, and @workflow."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import functools
import inspect
from pathlib import Path
import time
from typing import Any, Literal, cast

from ..core.errors import StepTimeoutError
from ..core.process_guard import ExecResult, run_supervised_subprocess
from ..workspace.blobs import BlobStore
from ..workspace.git_store import BuildCacheMount, GitStore
from ._triad_codec import (
    _ACTIVE_CTX,
    Ticket,
    _normalize_consumed,
    _require_ctx,
    _run_awaitable_sync,
)
from .contracts import (
    ArtifactDecl,
    ArtifactHandle,
    ContractError,
    SupervisionPolicy,
    TriadBoundaryError,
    UndeclaredArtifactError,
    WorkflowExecutionError,
)


_UNSET: Any = object()


class Role:
    """Declarative Agent role handle with immutable Triad input/output/artifact/Git contracts."""

    def __init__(
        self,
        name: str,
        *,
        input_schema: Any = None,
        output_schema: Any = None,
        declared_artifacts: Mapping[str, Any] | None = None,
        consumed_artifacts: Mapping[str, str] | Sequence[str] | None = None,
        produces_git_commit: bool = False,
        requires_git_commit: bool = False,
        writable_paths: Sequence[str] | None = None,
        forbidden_paths: Sequence[str] | None = None,
        ignored_paths: Sequence[str] | None = None,
        reworkable: bool = True,
        session_mode: str = "keyed",
        agent_config: Mapping[str, Any] | None = None,
        sync_settled_peers_on_rework: bool = False,
        rework_conflict_policy: Literal["auto_by_cause", "prefer_self", "prefer_upstream", "fail"] = "auto_by_cause",
        cache_mounts: Sequence[BuildCacheMount] | Callable[[], Sequence[BuildCacheMount]] | None = None,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise ContractError("Role name must be a non-empty string")
        if session_mode not in ("keyed", "new"):
            raise ContractError("session_mode must be 'keyed' or 'new'")
        self.name = name
        self.input_schema = input_schema
        self.output_schema = output_schema
        self.declared_artifacts = ArtifactDecl.normalize_map(declared_artifacts)
        self.consumed_artifacts = _normalize_consumed(consumed_artifacts)
        self.produces_git_commit = bool(produces_git_commit)
        self.requires_git_commit = bool(requires_git_commit)
        self.writable_paths = None if writable_paths is None else tuple(writable_paths)
        self.forbidden_paths = tuple(forbidden_paths or ())
        self.ignored_paths = tuple(ignored_paths or ())
        self.reworkable = bool(reworkable)
        self.session_mode = session_mode
        self.agent_config = dict(agent_config or {})
        if type(sync_settled_peers_on_rework) is not bool:
            raise ContractError("sync_settled_peers_on_rework must be a boolean")
        if rework_conflict_policy not in ("auto_by_cause", "prefer_self", "prefer_upstream", "fail"):
            raise ContractError(f"invalid rework_conflict_policy {rework_conflict_policy!r}")
        self.sync_settled_peers_on_rework = sync_settled_peers_on_rework
        self.rework_conflict_policy = rework_conflict_policy
        session = self.agent_config.get("session", {})
        if not isinstance(session, Mapping):
            raise ContractError("session must be a mapping")
        for key in ("max_rounds", "max_bytes", "max_messages"):
            value = session.get(key)
            if value is not None and (type(value) is not int or value < 1):
                raise ContractError(f"session.{key} must be a positive integer or None")
        self._cache_mounts: tuple[BuildCacheMount, ...] | Callable[[], Sequence[BuildCacheMount]] = (
            cache_mounts if callable(cache_mounts) else tuple(cache_mounts or ())
        )
        self._phase_contracts: dict[str, Role] = {}

    @property
    def cache_mounts(self) -> tuple[BuildCacheMount, ...]:
        return tuple(self._cache_mounts()) if callable(self._cache_mounts) else self._cache_mounts

    def for_instance(self, instance_key: str | None) -> Role:
        if instance_key and instance_key in self._phase_contracts:
            return self._phase_contracts[instance_key]
        return self

    def bind_phase(
        self,
        instance_key: str,
        *,
        input_schema: Any = _UNSET,
        output_schema: Any = _UNSET,
        declared_artifacts: Any = _UNSET,
        consumed_artifacts: Any = _UNSET,
        produces_git_commit: Any = _UNSET,
        requires_git_commit: Any = _UNSET,
        writable_paths: Any = _UNSET,
        forbidden_paths: Any = _UNSET,
        ignored_paths: Any = _UNSET,
        reworkable: Any = _UNSET,
        session_mode: Any = _UNSET,
        sync_settled_peers_on_rework: Any = _UNSET,
        rework_conflict_policy: Any = _UNSET,
        cache_mounts: Any = _UNSET,
    ) -> BoundRole:
        if not isinstance(instance_key, str) or not instance_key.strip():
            raise ContractError("Role phase instance key must be a non-empty string")
        phase_role = Role(
            self.name,
            input_schema=self.input_schema if input_schema is _UNSET else input_schema,
            output_schema=self.output_schema if output_schema is _UNSET else output_schema,
            declared_artifacts=self.declared_artifacts if declared_artifacts is _UNSET else declared_artifacts,
            consumed_artifacts=self.consumed_artifacts if consumed_artifacts is _UNSET else consumed_artifacts,
            produces_git_commit=self.produces_git_commit if produces_git_commit is _UNSET else bool(produces_git_commit),
            requires_git_commit=self.requires_git_commit if requires_git_commit is _UNSET else bool(requires_git_commit),
            writable_paths=self.writable_paths if writable_paths is _UNSET else writable_paths,
            forbidden_paths=self.forbidden_paths if forbidden_paths is _UNSET else forbidden_paths,
            ignored_paths=self.ignored_paths if ignored_paths is _UNSET else ignored_paths,
            reworkable=self.reworkable if reworkable is _UNSET else bool(reworkable),
            session_mode=self.session_mode if session_mode is _UNSET else str(session_mode),
            agent_config=self.agent_config,
            sync_settled_peers_on_rework=(self.sync_settled_peers_on_rework
                                          if sync_settled_peers_on_rework is _UNSET else sync_settled_peers_on_rework),
            rework_conflict_policy=self.rework_conflict_policy if rework_conflict_policy is _UNSET else rework_conflict_policy,
            cache_mounts=self._cache_mounts if cache_mounts is _UNSET else cache_mounts,
        )
        self._phase_contracts[instance_key] = phase_role
        return BoundRole(self, instance_key)

    def __getitem__(self, instance_key: str) -> BoundRole:
        if not isinstance(instance_key, str) or not instance_key.strip():
            raise ContractError("Role instance key must be a non-empty string")
        return BoundRole(self, instance_key)

    def __call__(self, *args: Any, **kwargs: Any) -> Ticket[Any]:
        return _require_ctx()._spawn_role_or_step(self, None, args, kwargs)

    def __repr__(self) -> str:
        return f"Role({self.name!r})"


class BoundRole:
    """Role bound to a persistent key (`coder['auth']`) preserving session continuity across reworks."""

    def __init__(self, role: Role, instance_key: str) -> None:
        self.role = role
        self.instance_key = instance_key

    @property
    def name(self) -> str:
        return self.role.name

    def __call__(self, *args: Any, **kwargs: Any) -> Ticket[Any]:
        return _require_ctx()._spawn_role_or_step(self.role, self.instance_key, args, kwargs)

    def __repr__(self) -> str:
        return f"BoundRole({self.role.name!r}, key={self.instance_key!r})"


class StepContext:
    """Controlled execution context passed to `@step` functions that request `ctx`."""

    def __init__(
        self,
        *,
        ticket_id: str,
        rev: int,
        workspace: Path,
        blobs: BlobStore,
        git: GitStore,
        base_sha: str | None,
        rework_feedback: dict[str, Any] | None,
        session_id: str | None,
        declared_artifacts: Mapping[str, ArtifactDecl],
        decision_context: dict[str, Any] | None = None,
        role: str = "",
        ticket_kind: str = "task",
        instance_key: str | None = None,
        timeout_seconds: float | None = None,
        cancel_check: Callable[[], bool] | None = None,
    ) -> None:
        self.ticket_id = ticket_id
        self.rev = rev
        self.workspace = Path(workspace).resolve()
        self.blobs = blobs
        self.git = git
        self.base_sha = base_sha
        self.rework_feedback = rework_feedback
        self.session_id = session_id
        self.decision_context = decision_context
        self.role = role
        self.ticket_kind = ticket_kind
        self.instance_key = instance_key
        self.timeout_seconds = timeout_seconds
        self._cancel_check = cancel_check
        self._deadline: float | None = None if timeout_seconds is None else time.monotonic() + float(timeout_seconds)
        self._declared_artifacts = declared_artifacts
        self._published_artifacts: dict[str, ArtifactHandle] = {}
        self._bound_session_id: str | None = session_id

    def bind_session(self, session_id: str) -> None:
        if not isinstance(session_id, str) or not session_id.strip():
            raise ContractError("session_id must be a non-empty string")
        self._bound_session_id = session_id

    def publish_artifact(self, name: str, value: Any) -> ArtifactHandle:
        if name not in self._declared_artifacts:
            raise UndeclaredArtifactError(
                f"cannot publish undeclared artifact {name!r}; allowed={sorted(self._declared_artifacts)!r}"
            )
        decl = self._declared_artifacts[name]
        if isinstance(value, (bytes, bytearray)):
            handle = self.blobs.put_bytes(
                bytes(value), name=name, media_type=decl.media_type, source_path=decl.path, kind=decl.kind
            )
        elif isinstance(value, str):
            handle = self.blobs.put_text(
                value, name=name, media_type=decl.media_type or "text/plain; charset=utf-8", source_path=decl.path
            )
        else:
            handle = self.blobs.put_json(value, name=name, source_path=decl.path)
        self._published_artifacts[name] = handle
        return handle

    def exec(
        self,
        cmd: str | Sequence[str],
        *,
        timeout: float | None = 300.0,
        cwd: str | Path | None = None,
        env: Mapping[str, str] | None = None,
        check: bool = True,
        shell: bool = False,
    ) -> ExecResult:
        """Execute a deterministic command inside the confined workspace with env isolation and tree reaping."""
        if timeout is not None and timeout <= 0:
            raise StepTimeoutError("ctx.exec timeout must be positive", reaped=True, timed_out=True)

        work_dir = self.workspace
        if cwd is not None:
            candidate = Path(cwd)
            resolved = (candidate if candidate.is_absolute() else (self.workspace / candidate)).resolve()
            try:
                resolved.relative_to(self.workspace)
            except ValueError as exc:
                raise TriadBoundaryError(
                    f"ctx.exec cwd {str(cwd)!r} escapes step workspace {str(self.workspace)!r}"
                ) from exc
            work_dir = resolved

        eff_timeout: float | None = timeout
        if self._deadline is not None:
            rem = self._deadline - time.monotonic()
            if rem <= 0:
                raise StepTimeoutError(
                    f"@step {self.role!r} exceeded timeout_seconds={self.timeout_seconds}",
                    reaped=True,
                    timed_out=True,
                )
            eff_timeout = rem if eff_timeout is None else min(eff_timeout, rem)

        res = run_supervised_subprocess(
            cmd,
            cwd=work_dir,
            timeout_seconds=eff_timeout,
            env=env,
            shell=shell,
            cancel_check=self._cancel_check,
        )
        if res.timed_out:
            raise StepTimeoutError(f"ctx.exec timed out after {eff_timeout}s", reaped=res.reaped, timed_out=True)
        if res.cancelled:
            raise WorkflowExecutionError("ctx.exec cancelled", ticket_id=self.ticket_id, error_type="Cancelled")
        if check and res.returncode != 0:
            raise WorkflowExecutionError(
                f"ctx.exec exited with code {res.returncode}: {res.stderr.strip() or res.stdout.strip()}",
                ticket_id=self.ticket_id,
                error_type="ExecFailed",
                details={"returncode": res.returncode, "stdout": res.stdout, "stderr": res.stderr},
            )
        return res


class StepHandle:
    """Declarative deterministic or workspace-backed Python step callable returning a `Ticket`."""

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        input_schema: Any = None,
        output_schema: Any = None,
        declared_artifacts: Mapping[str, Any] | None = None,
        consumed_artifacts: Mapping[str, str] | Sequence[str] | None = None,
        produces_git_commit: bool = False,
        requires_git_commit: bool = False,
        writable_paths: Sequence[str] | None = None,
        forbidden_paths: Sequence[str] | None = None,
        ignored_paths: Sequence[str] | None = None,
        reworkable: bool = False,
        session_mode: str = "keyed",
        timeout_seconds: float | None = None,
        isolate_process: bool = False,
        cache_mounts: Sequence[BuildCacheMount] | Callable[[], Sequence[BuildCacheMount]] | None = None,
    ) -> None:
        if session_mode not in ("keyed", "new"):
            raise ContractError("session_mode must be 'keyed' or 'new'")
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ContractError("@step timeout_seconds must be positive")
        self.fn = fn
        self.name = name or fn.__name__
        self.input_schema = input_schema
        self.output_schema = output_schema
        self.declared_artifacts = ArtifactDecl.normalize_map(declared_artifacts)
        self.consumed_artifacts = _normalize_consumed(consumed_artifacts)
        self.produces_git_commit = bool(produces_git_commit)
        self.requires_git_commit = bool(requires_git_commit)
        self.writable_paths = None if writable_paths is None else tuple(writable_paths)
        self.forbidden_paths = tuple(forbidden_paths or ())
        self.ignored_paths = tuple(ignored_paths or ())
        self.reworkable = bool(reworkable)
        self.session_mode = session_mode
        self.timeout_seconds = timeout_seconds
        self.isolate_process = bool(isolate_process)
        self._cache_mounts: tuple[BuildCacheMount, ...] | Callable[[], Sequence[BuildCacheMount]] = (
            cache_mounts if callable(cache_mounts) else tuple(cache_mounts or ())
        )
        self._wants_ctx = self._detect_wants_ctx(fn)
        functools.update_wrapper(self, fn)

    @property
    def cache_mounts(self) -> tuple[BuildCacheMount, ...]:
        return tuple(self._cache_mounts()) if callable(self._cache_mounts) else self._cache_mounts

    @staticmethod
    def _detect_wants_ctx(fn: Callable[..., Any]) -> bool:
        try:
            params = list(inspect.signature(fn).parameters.values())
        except (ValueError, TypeError):
            return False
        if not params:
            return False
        first = params[0]
        if first.name in ("ctx", "step_ctx") or first.annotation is StepContext:
            return True
        return isinstance(first.annotation, str) and (
            first.annotation == "StepContext" or first.annotation.endswith(".StepContext")
        )

    def __getitem__(self, instance_key: str) -> BoundStep:
        if not isinstance(instance_key, str) or not instance_key.strip():
            raise ContractError("Step instance key must be a non-empty string")
        return BoundStep(self, instance_key)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        ctx = _ACTIVE_CTX.get()
        if ctx is not None:
            return ctx._spawn_role_or_step(self, None, args, kwargs)
        result = self.fn(*args, **kwargs)
        return _run_awaitable_sync(result) if inspect.isawaitable(result) else result

    def invoke_direct(self, step_ctx: StepContext, *args: Any, **kwargs: Any) -> Any:
        result = self.fn(step_ctx, *args, **kwargs) if self._wants_ctx else self.fn(*args, **kwargs)
        return _run_awaitable_sync(result) if inspect.isawaitable(result) else result


class BoundStep:
    """Step bound to an explicit instance key."""

    def __init__(self, step_handle: StepHandle, instance_key: str) -> None:
        self.step_handle = step_handle
        self.instance_key = instance_key

    @property
    def name(self) -> str:
        return self.step_handle.name

    def __call__(self, *args: Any, **kwargs: Any) -> Ticket[Any]:
        return _require_ctx()._spawn_role_or_step(self.step_handle, self.instance_key, args, kwargs)


def step(
    fn: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    input_schema: Any = None,
    output_schema: Any = None,
    declared_artifacts: Mapping[str, Any] | None = None,
    consumed_artifacts: Mapping[str, str] | Sequence[str] | None = None,
    produces_git_commit: bool = False,
    requires_git_commit: bool = False,
    writable_paths: Sequence[str] | None = None,
    forbidden_paths: Sequence[str] | None = None,
    ignored_paths: Sequence[str] | None = None,
    reworkable: bool = False,
    session_mode: str = "keyed",
    timeout_seconds: float | None = None,
    isolate_process: bool = False,
    cache_mounts: Sequence[BuildCacheMount] | Callable[[], Sequence[BuildCacheMount]] | None = None,
) -> Any:
    """Decorator defining a `@step` with Triad contracts, optional timeout, and optional process isolation."""

    def wrap(target: Callable[..., Any]) -> StepHandle:
        return StepHandle(
            target,
            name=name,
            input_schema=input_schema,
            output_schema=output_schema,
            declared_artifacts=declared_artifacts,
            consumed_artifacts=consumed_artifacts,
            produces_git_commit=produces_git_commit,
            requires_git_commit=requires_git_commit,
            writable_paths=writable_paths,
            forbidden_paths=forbidden_paths,
            ignored_paths=ignored_paths,
            reworkable=reworkable,
            session_mode=session_mode,
            timeout_seconds=timeout_seconds,
            isolate_process=isolate_process,
            cache_mounts=cache_mounts,
        )

    return wrap(fn) if fn is not None else wrap


class SubworkflowDefinition:
    """Reusable concurrent `@subworkflow` definition returning a `Ticket` inside workflows."""

    def __init__(self, fn: Callable[..., Any], *, name: str | None = None) -> None:
        if not inspect.iscoroutinefunction(fn):
            raise ContractError("@subworkflow requires an async def function")
        self.fn = fn
        self.name = name or fn.__name__
        functools.update_wrapper(self, fn)

    def __call__(self, *args: Any, **kwargs: Any) -> Ticket[Any]:
        return _require_ctx()._spawn_subworkflow(self, args, kwargs)


def subworkflow(fn: Callable[..., Any] | None = None, *, name: str | None = None) -> Any:
    """Decorator marking an `async def` function as a concurrent durable subworkflow."""

    def wrap(target: Callable[..., Any]) -> SubworkflowDefinition:
        return SubworkflowDefinition(target, name=name)

    return wrap(fn) if fn is not None else wrap


class WorkflowDefinition:
    """Top-level `@workflow` definition."""

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        supervision: SupervisionPolicy | None = None,
        roles: Sequence[Role | StepHandle] | Mapping[str, Role | StepHandle] | None = None,
    ) -> None:
        if not inspect.iscoroutinefunction(fn):
            raise ContractError("@workflow requires an async def function")
        self.fn = fn
        self.name = name or fn.__name__
        self.supervision = supervision
        self.roles = roles
        self.accepts_request = self._detect_accepts_request(fn)
        functools.update_wrapper(cast(Any, self), fn)

    @staticmethod
    def _detect_accepts_request(fn: Callable[..., Any]) -> bool:
        try:
            params = list(inspect.signature(fn).parameters.values())
        except (ValueError, TypeError):
            return True
        if any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params):
            return True
        pos = [
            p
            for p in params
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        return len(pos) >= 2

    def run(
        self,
        request: Any = None,
        *,
        state_dir: str | Path,
        database_url: str | None = None,
        run_id: str | None = None,
        handlers: Mapping[str, Callable[..., Any]] | None = None,
        adapter: Any = None,
        agent_app: Any = None,
        max_workers: int = 8,
        raise_on_park: bool = False,
        enable_dbos: bool = True,
    ) -> Any:
        from .engine import WorkflowEngine

        engine = WorkflowEngine(
            state_dir=state_dir,
            database_url=database_url,
            handlers=handlers,
            adapter=adapter,
            agent_app=agent_app,
            max_workers=max_workers,
            enable_dbos=enable_dbos,
        )
        try:
            return engine.run(self, request, run_id=run_id, raise_on_park=raise_on_park)
        finally:
            engine.close()


def workflow(
    fn: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    supervision: SupervisionPolicy | None = None,
    roles: Sequence[Role | StepHandle] | Mapping[str, Role | StepHandle] | None = None,
) -> Any:
    """Decorator marking an `async def` function as a durable reactive workflow."""

    def wrap(target: Callable[..., Any]) -> WorkflowDefinition:
        return WorkflowDefinition(target, name=name, supervision=supervision, roles=roles)

    return wrap(fn) if fn is not None else wrap


__all__ = [
    "BoundRole",
    "BoundStep",
    "Role",
    "StepContext",
    "StepHandle",
    "SubworkflowDefinition",
    "WorkflowDefinition",
    "step",
    "subworkflow",
    "workflow",
]
