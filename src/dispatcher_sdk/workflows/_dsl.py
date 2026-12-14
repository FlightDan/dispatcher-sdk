"""WorkflowContext and ConvergeTurn replay runtime for the Pythonic workflow DSL."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any, NoReturn, TypeVar, overload

from ..core.errors import digest
from ._definitions import definitions_for
from ._dsl_core import (
    BoundRole, BoundStep, Role, StepContext, StepHandle,
    SubworkflowDefinition, WorkflowDefinition, step, subworkflow, workflow,
)
from ._triad_codec import (
    _ACTIVE_CTX, Ticket, _collect_artifacts, _collect_git_commits,
    _encode_subworkflow_output, _extract_tickets_and_encode, _materialize_runtime_inputs,
    _run_awaitable_sync, _SuspendWorkflow, _unwrap_for_input_schema,
)
from ._turn_control import (
    ReviewVerdict,
    apply_decision,
    dispatch_fault,
    park_workflow,
    review_turn,
    supervise_fault,
)
from ._user_state import (
    DurableCounter, DurableVar, SnapshotBatch, TicketFaultError,
    resolve_single_ticket, resolve_ticket_batch,
)
from .contracts import (
    CircuitBreakerPolicy, CircuitBreakerTrippedError, ContractError, Decision,
    Snapshot, validate_schema,
)

T = TypeVar("T")


class ConvergeTurn:
    """Active turn yielded by `for turn in ctx.converge(...):`."""

    def __init__(
        self,
        *,
        ctx: WorkflowContext,
        loop_key: str,
        round_num: int,
        max_rounds: int | None = None,
        circuit_breaker: CircuitBreakerPolicy | None,
        converged: bool = False,
        frozen: bool = False,
    ) -> None:
        self._ctx = ctx
        self.loop_key = loop_key
        self.round = round_num
        self.max_rounds = max_rounds
        self.circuit_breaker = circuit_breaker
        self.converged = converged
        self.frozen = frozen
        self._had_ok = False
        self._had_non_ok = False
        self._last_inputs_digest: str | None = None

    async def review(
        self,
        reviewer: Role | BoundRole | StepHandle | BoundStep,
        *args: Any,
        allow_rework: bool = True,
        allow_audit: bool | None = None,
        progress_metric: float | int | None = None,
        **kwargs: Any,
    ) -> ReviewVerdict:
        """Spawn/resolve reviewer ticket and return its ReviewVerdict without auto-applying."""
        return review_turn(
            self,
            reviewer,
            *args,
            allow_rework=allow_rework,
            allow_audit=allow_audit,
            progress_metric=progress_metric,
            **kwargs,
        )

    async def supervise(self, fault: TicketFaultError | None, *, supervisor: Any = None) -> Decision:
        """Invoke branch-fault supervision on an inline ``TicketFaultError`` and return its Decision."""
        return supervise_fault(self._ctx, fault, supervisor=supervisor, loop_key=self.loop_key)

    async def apply(self, decision: ReviewVerdict | Decision, *, fault: TicketFaultError | None = None) -> bool:
        """Atomically commit pending state mutations and apply a ReviewVerdict or supervisor Decision."""
        return apply_decision(self._ctx, decision, fault=fault, turn=self)

    async def dispatch_fault(self, fault: TicketFaultError | None, *, supervisor: Any = None) -> NoReturn:
        """Supervise an inline fault and atomically apply the resulting recovery Decision."""
        dispatch_fault(self._ctx, fault, supervisor=supervisor, turn=self)

    async def park(
        self,
        reason: str,
        *,
        report: Mapping[str, Any] | None = None,
        decision: ReviewVerdict | Decision | None = None,
        fault: TicketFaultError | None = None,
    ) -> NoReturn:
        """Atomically commit state mutations, park the workflow as action-required, and suspend."""
        park_workflow(
            self._ctx,
            reason,
            report=report,
            loop_key=self.loop_key,
            round_num=self.round,
            decision=decision,
            fault=fault,
        )

    async def decide(
        self,
        reviewer: Role | BoundRole | StepHandle | BoundStep,
        *args: Any,
        progress_metric: float | int | None = None,
        **kwargs: Any,
    ) -> bool:
        """Execute/await reviewer decision with auto-derived reachable rework targets."""
        verdict = await self.review(reviewer, *args, progress_metric=progress_metric, **kwargs)
        return await self.apply(verdict)


class WorkflowContext:
    """Execution and deterministic replay context passed to `@workflow` and `@subworkflow` functions."""

    def __init__(
        self,
        engine: Any,
        *,
        run_id: str,
        scope_path: str = "root",
        owner_loop_key: str | None = None,
    ) -> None:
        self.engine = engine
        self.run_id = run_id
        self.scope_path = scope_path
        self._loop_stack: list[str] = [owner_loop_key] if owner_loop_key else []
        self._frozen_stack: list[bool] = []
        self._call_counts: dict[str, int] = {}
        self._seen_loops: set[str] = set()
        self._suspended_in_pass = False
        self._needs_immediate_replay = False
        self._resolved_lineage: list[tuple[str, int]] = []
        self._state_overlay: dict[str, Any] = {}
        self._inline_faults_depth = 0
        self._reopen_epoch_cache: int | None = None

    @property
    def reopen_epoch(self) -> int:
        if self._reopen_epoch_cache is None:
            self._reopen_epoch_cache = int(self.engine.store.get_reopen_epoch(self.run_id))
        return self._reopen_epoch_cache

    @overload
    def var(self, name: str, *, reset_on_reopen: bool = False) -> DurableVar[Any]: ...

    @overload
    def var(self, name: str, initial: T, *, reset_on_reopen: bool = False) -> DurableVar[T]: ...

    def var(self, name: str, initial: Any = None, *, reset_on_reopen: bool = False) -> DurableVar[Any]:
        """Declare a replay-safe durable workflow variable backed by transactional ``wf_effects``."""
        return DurableVar(self, name, initial, reset_on_reopen=reset_on_reopen)

    def counter(self, name: str, initial: int = 0, *, reset_on_reopen: bool = False) -> DurableCounter:
        """Declare a replay-safe transactional integer counter backed by ``wf_effects``."""
        return DurableCounter(self, name, initial, reset_on_reopen=reset_on_reopen)

    @contextmanager
    def inline_faults(self, enabled: bool = True) -> Iterator[None]:
        """Capture step/role faults inline on awaited ``Snapshot.ok`` / ``Snapshot.fault`` inside scope."""
        if enabled:
            self._inline_faults_depth += 1
        try:
            yield
        finally:
            if enabled:
                self._inline_faults_depth -= 1

    async def supervise(self, fault: TicketFaultError | None, *, supervisor: Any = None) -> Decision:
        return supervise_fault(self, fault, supervisor=supervisor, loop_key=self.owner_loop_key)

    async def apply(self, decision: ReviewVerdict | Decision, *, fault: TicketFaultError | None = None) -> bool:
        return apply_decision(self, decision, fault=fault)

    async def dispatch_fault(self, fault: TicketFaultError | None, *, supervisor: Any = None) -> NoReturn:
        dispatch_fault(self, fault, supervisor=supervisor)

    async def park(
        self,
        reason: str,
        *,
        report: Mapping[str, Any] | None = None,
        loop_key: str | None = None,
        round_num: int | None = None,
        decision: ReviewVerdict | Decision | None = None,
        fault: TicketFaultError | None = None,
    ) -> NoReturn:
        park_workflow(
            self,
            reason,
            report=report,
            loop_key=loop_key,
            round_num=round_num,
            decision=decision,
            fault=fault,
        )

    @property
    def owner_loop_key(self) -> str | None:
        return self._loop_stack[-1] if self._loop_stack else None

    @property
    def is_frozen_replay(self) -> bool:
        return any(self._frozen_stack)

    def _next_ticket_id(self, name: str, instance_key: str | None) -> str:
        scope = (
            self.owner_loop_key
            if (self.owner_loop_key is not None and self.owner_loop_key.startswith(self.scope_path))
            else self.scope_path
        )
        base = f"{scope}/{name}[{instance_key}]" if instance_key is not None else f"{scope}/{name}"
        idx = self._call_counts.get(base, 0)
        self._call_counts[base] = idx + 1
        return base if idx == 0 else f"{base}#{idx}"

    def _spawn_role_or_step(
        self,
        callable_obj: Role | StepHandle,
        instance_key: str | None,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Ticket[Any]:
        definitions_for(self.run_id).callables[callable_obj.name] = callable_obj
        eff_callable = callable_obj.for_instance(instance_key) if isinstance(callable_obj, Role) else callable_obj
        ticket_id = self._next_ticket_id(callable_obj.name, instance_key)
        lineage: list[tuple[str, int]] = []
        encoded_args = [_extract_tickets_and_encode(a, lineage=lineage) for a in args]
        encoded_kwargs = {k: _extract_tickets_and_encode(v, lineage=lineage) for k, v in kwargs.items()}

        if eff_callable.input_schema is not None and not lineage:
            candidate = (
                encoded_args[0]
                if len(encoded_args) == 1 and not encoded_kwargs
                else (encoded_kwargs if not encoded_args else {"args": encoded_args, "kwargs": encoded_kwargs})
            )
            validate_schema(candidate, eff_callable.input_schema, path=f"{callable_obj.name}.input")

        if self.is_frozen_replay:
            existing = self.engine.store.get_ticket(self.run_id, ticket_id)
            if existing is not None and existing["state"] == "settled" and existing["settled_rev"] > 0:
                return Ticket(
                    ctx=self,
                    ticket_id=ticket_id,
                    rev=existing["settled_rev"],
                    role=callable_obj.name,
                    instance_key=instance_key,
                    kind="role" if isinstance(callable_obj, Role) else "step",
                    reworkable=eff_callable.reworkable,
                )

        inp_digest = digest(
            {
                "role": callable_obj.name,
                "instance_key": instance_key,
                "args": encoded_args,
                "kwargs": encoded_kwargs,
                "lineage": [[tid, r] for tid, r in lineage],
            }
        )
        role_payload: dict[str, Any] = {"args": encoded_args, "kwargs": encoded_kwargs}
        if self._inline_faults_depth > 0:
            role_payload["_sdk_inline_fault"] = True
        row, action = self.engine.store.register_or_invalidate_ticket(
            run_id=self.run_id,
            ticket_id=ticket_id,
            scope_path=self.scope_path,
            role=callable_obj.name,
            instance_key=instance_key,
            kind="role" if isinstance(callable_obj, Role) else "step",
            reworkable=eff_callable.reworkable,
            owner_loop_key=self.owner_loop_key,
            input_digest=inp_digest,
            input_lineage=[[tid, r] for tid, r in lineage],
            payload=role_payload,
        )
        if action == "invalidated" and self.owner_loop_key is not None:
            loop_row = self.engine.store.get_or_create_loop(self.run_id, self.owner_loop_key)
            if loop_row["state"] == "converged":
                self.engine.store.reopen_loop(self.run_id, self.owner_loop_key)
        return Ticket(
            ctx=self,
            ticket_id=ticket_id,
            rev=row["current_rev"],
            role=callable_obj.name,
            instance_key=instance_key,
            kind=row["kind"],
            reworkable=bool(row["reworkable"]),
        )

    def _spawn_decision_ticket(
        self,
        *,
        ticket_id: str | None = None,
        role_obj: Role | StepHandle,
        instance_key: str | None,
        loop_key: str,
        round_num: int,
        max_rounds: int | None,
        breaker: CircuitBreakerPolicy | None = None,
        decision_key: str,
        inputs_digest: str,
        allowed_targets: list[dict[str, Any]],
        lineage: list[tuple[str, int]],
        encoded_args: list[Any],
        encoded_kwargs: dict[str, Any],
        allow_rework: bool = True,
    ) -> Ticket[Any]:
        definitions_for(self.run_id).callables[role_obj.name] = role_obj
        base_name = f"{role_obj.name}[{instance_key}]" if instance_key is not None else role_obj.name
        ticket_id = ticket_id or f"{loop_key}/{base_name}"
        inp_digest = digest(
            {
                "role": role_obj.name,
                "instance_key": instance_key,
                "round": round_num,
                "decision_key": decision_key,
                "args": encoded_args,
                "kwargs": encoded_kwargs,
                "lineage": [[tid, r] for tid, r in lineage],
            }
        )
        dec_payload: dict[str, Any] = {
            "args": encoded_args,
            "kwargs": encoded_kwargs,
            "_sdk_decision_context": {
                "decision_key": decision_key,
                "loop_key": loop_key,
                "round": round_num,
                "max_rounds": max_rounds,
                "max_rounds_per_target": None if breaker is None else breaker.max_rounds_per_target,
                "max_stagnant_rounds": None if breaker is None else breaker.max_stagnant_rounds,
                "has_progress_metric": bool(breaker is not None and breaker.progress_metric is not None),
                "can_rework": bool(allow_rework),
                "inputs_digest": inputs_digest,
                "allowed_rework_targets": allowed_targets,
                "allowed_actions": ["ok", "rework", "retry", "wait", "waive", "escalate", "abort"],
            },
        }
        if self._inline_faults_depth > 0:
            dec_payload["_sdk_inline_fault"] = True
        row, _ = self.engine.store.register_or_invalidate_ticket(
            run_id=self.run_id,
            ticket_id=ticket_id,
            scope_path=self.scope_path,
            role=role_obj.name,
            instance_key=instance_key,
            kind="decision",
            reworkable=False,
            owner_loop_key=loop_key,
            input_digest=inp_digest,
            input_lineage=[[tid, r] for tid, r in lineage],
            payload=dec_payload,
        )
        return Ticket(
            ctx=self,
            ticket_id=ticket_id,
            rev=row["current_rev"],
            role=role_obj.name,
            instance_key=instance_key,
            kind="decision",
            reworkable=False,
        )

    def _spawn_subworkflow(
        self,
        subwf: SubworkflowDefinition,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Ticket[Any]:
        definitions_for(self.run_id).subworkflows[subwf.name] = subwf
        ticket_id = self._next_ticket_id(f"subworkflow:{subwf.name}", None)
        lineage: list[tuple[str, int]] = []
        encoded_args = [_extract_tickets_and_encode(a, lineage=lineage) for a in args]
        encoded_kwargs = {k: _extract_tickets_and_encode(v, lineage=lineage) for k, v in kwargs.items()}
        if self.is_frozen_replay:
            existing = self.engine.store.get_ticket(self.run_id, ticket_id)
            if existing is not None and existing["state"] == "settled" and existing["settled_rev"] > 0:
                return Ticket(
                    ctx=self,
                    ticket_id=ticket_id,
                    rev=existing["settled_rev"],
                    role=subwf.name,
                    instance_key=None,
                    kind="subworkflow",
                    reworkable=False,
                )
        inp_digest = digest(
            {
                "subworkflow": subwf.name,
                "args": encoded_args,
                "kwargs": encoded_kwargs,
                "lineage": [[tid, r] for tid, r in lineage],
            }
        )
        row, action = self.engine.store.register_or_invalidate_ticket(
            run_id=self.run_id,
            ticket_id=ticket_id,
            scope_path=self.scope_path,
            role=subwf.name,
            instance_key=None,
            kind="subworkflow",
            reworkable=False,
            owner_loop_key=self.owner_loop_key,
            input_digest=inp_digest,
            input_lineage=[[tid, r] for tid, r in lineage],
            payload={"args": encoded_args, "kwargs": encoded_kwargs},
        )
        if action == "invalidated" and self.owner_loop_key is not None:
            loop_row = self.engine.store.get_or_create_loop(self.run_id, self.owner_loop_key)
            if loop_row["state"] == "converged":
                self.engine.store.reopen_loop(self.run_id, self.owner_loop_key)
        return Ticket(
            ctx=self,
            ticket_id=ticket_id,
            rev=row["current_rev"],
            role=subwf.name,
            instance_key=None,
            kind="subworkflow",
            reworkable=False,
        )

    def _resolve_ticket(self, ticket: Ticket[Any]) -> Snapshot[Any]:
        return resolve_single_ticket(self, ticket)

    async def all(self, tickets: Sequence[Ticket[Any]]) -> SnapshotBatch[Any]:
        return resolve_ticket_batch(self, tickets)

    def effect(self, key: str, fn: Callable[[], Any]) -> Any:
        from ._effects import perform_effect
        return perform_effect(self, key, fn)

    def converge(
        self,
        name: str,
        *,
        max_rounds: int | None = None,
        max_stagnant_rounds: int | None = None,
        max_rounds_per_target: int | None = None,
        metric_goal: str = "minimize",
        progress_metric: Callable[..., float | int] | None = None,
        freeze_on_converge: bool = False,
        inline_faults: bool = False,
    ) -> Iterator[ConvergeTurn]:
        if not isinstance(name, str) or not name.strip():
            raise ContractError("converge loop name must be a non-empty string")
        loop_key = f"{self.scope_path}/converge:{name}"
        if loop_key in self._seen_loops:
            raise ContractError(f"duplicate converge loop name {name!r} in scope {self.scope_path!r}")
        self._seen_loops.add(loop_key)
        # A reopened workflow may migrate a previously bounded loop to application counters.
        loop_row = self.engine.store._load_loop(
            self.run_id, loop_key, max_rounds=max_rounds,
            declare_unbounded=inline_faults and max_rounds is None and self.reopen_epoch > 0,
        )
        persisted_max = loop_row.get("max_rounds")
        if max_rounds is not None and persisted_max is not None:
            eff_max_rounds: int | None = max(int(max_rounds), int(persisted_max))
        elif persisted_max is not None:
            eff_max_rounds = int(persisted_max)
        else:
            eff_max_rounds = max_rounds
        breaker = (
            CircuitBreakerPolicy(
                max_rounds=eff_max_rounds,
                max_stagnant_rounds=max_stagnant_rounds,
                max_rounds_per_target=max_rounds_per_target,
                metric_goal=metric_goal,  # type: ignore[arg-type]
                progress_metric=progress_metric,
            )
            if any(x is not None for x in (eff_max_rounds, max_stagnant_rounds, max_rounds_per_target, progress_metric))
            else None
        )
        if loop_row["state"] == "tripped":
            self._suspended_in_pass = True
            raise _SuspendWorkflow()

        is_converged = loop_row["state"] == "converged"
        round_num = (
            int(loop_row["converged_round"] or loop_row["current_round"])
            if is_converged
            else int(loop_row["current_round"])
        )
        turn = ConvergeTurn(
            ctx=self,
            loop_key=loop_key,
            round_num=round_num,
            max_rounds=eff_max_rounds,
            circuit_breaker=breaker,
            converged=is_converged,
            frozen=is_converged and freeze_on_converge,
        )
        self._loop_stack.append(loop_key)
        self._frozen_stack.append(is_converged and freeze_on_converge)
        if inline_faults:
            self._inline_faults_depth += 1
        saved_counts = dict(self._call_counts)
        try:
            yield turn
        finally:
            if inline_faults:
                self._inline_faults_depth -= 1
            self._frozen_stack.pop()
            self._loop_stack.pop()
            for k, v in saved_counts.items():
                self._call_counts.setdefault(k, v)
            if not self._suspended_in_pass and turn._had_ok and not turn._had_non_ok:
                self.engine.store.mark_loop_converged(
                    self.run_id, loop_key, turn.round, input_digest=turn._last_inputs_digest
                )


__all__ = [
    "BoundRole", "BoundStep", "ConvergeTurn", "DurableCounter", "DurableVar", "ReviewVerdict",
    "Role", "SnapshotBatch", "StepContext", "StepHandle", "SubworkflowDefinition", "Ticket",
    "TicketFaultError", "WorkflowContext", "WorkflowDefinition", "_ACTIVE_CTX", "_SuspendWorkflow",
    "_collect_artifacts", "_collect_git_commits", "_encode_subworkflow_output",
    "_extract_tickets_and_encode", "_materialize_runtime_inputs", "_run_awaitable_sync",
    "_unwrap_for_input_schema", "step", "subworkflow", "workflow",
]
