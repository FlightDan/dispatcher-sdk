"""WorkflowContext and ConvergeTurn replay runtime for the Pythonic workflow DSL."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from typing import Any

from ..core.errors import digest
from ._definitions import definitions_for
from ._dsl_core import (
    BoundRole,
    BoundStep,
    Role,
    StepContext,
    StepHandle,
    SubworkflowDefinition,
    WorkflowDefinition,
    step,
    subworkflow,
    workflow,
)
from ._triad_codec import (
    _ACTIVE_CTX,
    Ticket,
    _collect_artifacts,
    _collect_git_commits,
    _encode_subworkflow_output,
    _extract_tickets_and_encode,
    _materialize_runtime_inputs,
    _run_awaitable_sync,
    _SuspendWorkflow,
    _unwrap_for_input_schema,
)
from .contracts import (
    CircuitBreakerPolicy,
    CircuitBreakerTrippedError,
    ContractError,
    Decision,
    Snapshot,
    validate_schema,
)
from .convergence import apply_unified_decision, collect_reachable_rework_targets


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

    async def decide(
        self,
        reviewer: Role | BoundRole | StepHandle | BoundStep,
        *args: Any,
        progress_metric: float | int | None = None,
        **kwargs: Any,
    ) -> bool:
        """Execute/await reviewer decision with auto-derived reachable rework targets."""
        if isinstance(reviewer, BoundRole):
            role_obj: Role | StepHandle = reviewer.role
            inst_key: str | None = reviewer.instance_key
        elif isinstance(reviewer, BoundStep):
            role_obj = reviewer.step_handle
            inst_key = reviewer.instance_key
        elif isinstance(reviewer, (Role, StepHandle)):
            role_obj = reviewer
            inst_key = None
        else:
            raise ContractError(f"turn.decide reviewer must be Role/BoundRole/StepHandle/BoundStep, got {reviewer!r}")

        reviewer_label = f"{role_obj.name}[{inst_key}]" if inst_key is not None else role_obj.name
        dec_ticket_id = self._ctx._next_ticket_id(role_obj.name, inst_key)
        expected_base = f"{self.loop_key}/{reviewer_label}"
        suffix = dec_ticket_id[len(expected_base) :] if dec_ticket_id.startswith(expected_base) else ""
        lineage: list[tuple[str, int]] = []
        encoded_args = [_extract_tickets_and_encode(a, lineage=lineage) for a in args]
        encoded_kwargs = {k: _extract_tickets_and_encode(v, lineage=lineage) for k, v in kwargs.items()}
        inputs_digest = digest(
            {
                "role": role_obj.name,
                "instance_key": inst_key,
                "args": encoded_args,
                "kwargs": encoded_kwargs,
                "lineage": [[tid, r] for tid, r in lineage],
            }
        )
        self._last_inputs_digest = inputs_digest

        store = self._ctx.engine.store
        tickets_by_id = {r["ticket_id"]: r for r in store.list_tickets(self._ctx.run_id)}
        allowed_map = collect_reachable_rework_targets(tickets_by_id, [tid for tid, _ in lineage])
        allowed_targets = [
            {
                "ticket_id": tid,
                "role": r["role"],
                "instance_key": r["instance_key"],
                "selector": f"{r['role']}[{r['instance_key']}]" if r["instance_key"] else r["role"],
            }
            for tid, r in allowed_map.items()
        ]

        base_key = f"{self.loop_key}:r{self.round}:{reviewer_label}{suffix}"
        decision_key = base_key
        existing_dec = store.get_decision(self._ctx.run_id, decision_key)

        if existing_dec is not None and existing_dec["applied"] and existing_dec["action"] == "wait":
            wait_idx = 0
            while existing_dec is not None and existing_dec["applied"] and existing_dec["action"] == "wait":
                w_key = existing_dec.get("wait_key")
                wait_row = store.get_wait(self._ctx.run_id, w_key) if w_key else None
                if wait_row is None or wait_row["state"] == "open":
                    self._had_non_ok = True
                    self._ctx._suspended_in_pass = True
                    raise _SuspendWorkflow([existing_dec["reviewer_ticket_id"]])
                wait_idx += 1
                decision_key = f"{base_key}:w{wait_idx}"
                existing_dec = store.get_decision(self._ctx.run_id, decision_key)

        if existing_dec is not None and existing_dec["applied"]:
            if not self.frozen and existing_dec["action"] in ("ok", "waive"):
                existing_trow = store.get_ticket(self._ctx.run_id, existing_dec["reviewer_ticket_id"])
                saved_dctx = (existing_trow or {}).get("payload", {}).get("_sdk_decision_context") or {}
                accepts_waiver_lineage = False
                if existing_dec["action"] == "waive":
                    found, expected_lineage = store.get_effect(self._ctx.run_id, f"__waiver_lineage__:{decision_key}")
                    accepts_waiver_lineage = found and expected_lineage == [[tid, rev] for tid, rev in lineage]
                if (saved_dctx.get("inputs_digest") is not None
                    and saved_dctx["inputs_digest"] != inputs_digest and not accepts_waiver_lineage):
                    self.round = store.reopen_loop(self._ctx.run_id, self.loop_key, force_bump=True)
                    self.converged = False
                    decision_key = f"{self.loop_key}:r{self.round}:{reviewer_label}{suffix}"
                    existing_dec = store.get_decision(self._ctx.run_id, decision_key)
            if existing_dec is not None and existing_dec["applied"]:
                if existing_dec["action"] in ("ok", "waive"):
                    self._had_ok = True
                    return True
                self._had_non_ok = True
                return False

        ticket = self._ctx._spawn_decision_ticket(
            ticket_id=dec_ticket_id,
            role_obj=role_obj,
            instance_key=inst_key,
            loop_key=self.loop_key,
            round_num=self.round,
            max_rounds=self.max_rounds,
            breaker=self.circuit_breaker,
            decision_key=decision_key,
            inputs_digest=inputs_digest,
            allowed_targets=allowed_targets,
            lineage=lineage,
            encoded_args=encoded_args,
            encoded_kwargs=encoded_kwargs,
        )
        snap = self._ctx._resolve_ticket(ticket)
        dec = Decision.coerce(snap.data)
        metric = progress_metric if progress_metric is not None else dec.progress_metric
        if metric is None and self.circuit_breaker is not None and self.circuit_breaker.progress_metric is not None:
            input_snaps = [
                self._ctx.engine._hydrate_snapshot(s)
                for tid, r in lineage
                if (s := store.get_snapshot(self._ctx.run_id, tid, r)) is not None
            ]
            metric = self.circuit_breaker.progress_metric(dec, input_snaps)
        if metric is not None and dec.progress_metric is None:
            dec = Decision(
                action=dec.action,
                target=dec.target,
                instructions=dec.instructions,
                wait_key=dec.wait_key,
                fallback_data=dec.fallback_data,
                report=dec.report,
                reason=dec.reason,
                progress_metric=metric,
                data=dec.data,
            )

        if dec.action == "escalate":
            from ._escalation_audit import maybe_audit_review_escalation

            dec = maybe_audit_review_escalation(
                self._ctx.engine,
                run_id=self._ctx.run_id,
                ticket_id=ticket.ticket_id,
                role_name=role_obj.name,
                instance_key=inst_key,
                rev=int(ticket.rev),
                loop_key=self.loop_key,
                round_num=self.round,
                max_rounds=self.max_rounds,
                decision_key=decision_key,
                dec=dec,
                allowed_meta=allowed_targets,
                tickets_by_id=tickets_by_id,
            )

        try:
            outcome = apply_unified_decision(
                store,
                run_id=self._ctx.run_id,
                decision_key=decision_key,
                source_kind="review",
                reviewer_ticket_id=ticket.ticket_id,
                decision=dec,
                allowed_target_ids=allowed_map.keys(),
                loop_key=self.loop_key,
                round_num=self.round,
                breaker=self.circuit_breaker,
                callables=definitions_for(self._ctx.run_id).callables,
                mark_converged=False,
            )
        except CircuitBreakerTrippedError:
            self._had_non_ok = True
            self._ctx._suspended_in_pass = True
            raise _SuspendWorkflow()

        if outcome.get("replacement_rev") is not None:
            self._ctx._suspended_in_pass = True
            self._ctx._needs_immediate_replay = True
            raise _SuspendWorkflow()
        if outcome["action"] in ("ok", "waive"):
            self._had_ok = True
            return True
        self._had_non_ok = True
        self._ctx._suspended_in_pass = True
        if outcome["action"] == "retry":
            self._ctx._needs_immediate_replay = True
        raise _SuspendWorkflow()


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
        ticket_id = self._next_ticket_id(callable_obj.name, instance_key)
        lineage: list[tuple[str, int]] = []
        encoded_args = [_extract_tickets_and_encode(a, lineage=lineage) for a in args]
        encoded_kwargs = {k: _extract_tickets_and_encode(v, lineage=lineage) for k, v in kwargs.items()}

        if callable_obj.input_schema is not None and not lineage:
            candidate = (
                encoded_args[0]
                if len(encoded_args) == 1 and not encoded_kwargs
                else (encoded_kwargs if not encoded_args else {"args": encoded_args, "kwargs": encoded_kwargs})
            )
            validate_schema(candidate, callable_obj.input_schema, path=f"{callable_obj.name}.input")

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
                    reworkable=callable_obj.reworkable,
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
        row, action = self.engine.store.register_or_invalidate_ticket(
            run_id=self.run_id,
            ticket_id=ticket_id,
            scope_path=self.scope_path,
            role=callable_obj.name,
            instance_key=instance_key,
            kind="role" if isinstance(callable_obj, Role) else "step",
            reworkable=callable_obj.reworkable,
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
            payload={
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
                    "inputs_digest": inputs_digest,
                    "allowed_rework_targets": allowed_targets,
                    "allowed_actions": ["ok", "rework", "retry", "wait", "waive", "escalate", "abort"],
                },
            },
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
        row = self.engine.store.get_ticket(self.run_id, ticket.ticket_id)
        if row is None or row["settled_rev"] < ticket.rev or row["state"] != "settled":
            self._suspended_in_pass = True
            raise _SuspendWorkflow([ticket.ticket_id])
        snap_row = self.engine.store.get_snapshot(self.run_id, ticket.ticket_id, ticket.rev)
        if snap_row is None:
            self._suspended_in_pass = True
            raise _SuspendWorkflow([ticket.ticket_id])
        pair = (ticket.ticket_id, int(ticket.rev))
        if pair not in self._resolved_lineage:
            self._resolved_lineage.append(pair)
        if row["settled_rev"] == ticket.rev and row["current_rev"] == ticket.rev:
            self.engine.store.record_trace(
                self.run_id,
                "ticket_cache_hit",
                ticket_id=ticket.ticket_id,
                rev=ticket.rev,
                payload={"role": row["role"], "instance_key": row["instance_key"]},
            )
        return self.engine._hydrate_snapshot(snap_row)

    async def all(self, tickets: Sequence[Ticket[Any]]) -> list[Snapshot[Any]]:
        missing: list[str] = []
        results: list[Snapshot[Any]] = []
        for t in tickets:
            try:
                results.append(self._resolve_ticket(t))
            except _SuspendWorkflow as susp:
                missing.extend(susp.waiting_ticket_ids)
        if missing:
            self._suspended_in_pass = True
            raise _SuspendWorkflow(missing)
        return results

    def effect(self, key: str, fn: Callable[[], Any]) -> Any:
        if not isinstance(key, str) or not key.strip():
            raise ContractError("effect key must be a non-empty string")
        scoped_key = f"{self.scope_path}:{key}"
        found, cached = self.engine.store.get_effect(self.run_id, scoped_key)
        if found:
            return cached
        val = fn()
        validated = validate_schema(val, None, path=f"effect.{key}")
        return self.engine.store.put_effect(self.run_id, scoped_key, validated)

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
    ) -> Iterator[ConvergeTurn]:
        if not isinstance(name, str) or not name.strip():
            raise ContractError("converge loop name must be a non-empty string")
        loop_key = f"{self.scope_path}/converge:{name}"
        if loop_key in self._seen_loops:
            raise ContractError(f"duplicate converge loop name {name!r} in scope {self.scope_path!r}")
        self._seen_loops.add(loop_key)
        loop_row = self.engine.store.get_or_create_loop(self.run_id, loop_key, max_rounds=max_rounds)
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
        saved_counts = dict(self._call_counts)
        try:
            yield turn
        finally:
            self._frozen_stack.pop()
            self._loop_stack.pop()
            for k, v in saved_counts.items():
                self._call_counts.setdefault(k, v)
            if not self._suspended_in_pass and turn._had_ok and not turn._had_non_ok:
                self.engine.store.mark_loop_converged(
                    self.run_id, loop_key, turn.round, input_digest=turn._last_inputs_digest
                )


__all__ = [
    "BoundRole",
    "BoundStep",
    "ConvergeTurn",
    "Role",
    "StepContext",
    "StepHandle",
    "SubworkflowDefinition",
    "Ticket",
    "WorkflowContext",
    "WorkflowDefinition",
    "_ACTIVE_CTX",
    "_SuspendWorkflow",
    "_collect_artifacts",
    "_collect_git_commits",
    "_encode_subworkflow_output",
    "_extract_tickets_and_encode",
    "_materialize_runtime_inputs",
    "_run_awaitable_sync",
    "_unwrap_for_input_schema",
    "step",
    "subworkflow",
    "workflow",
]
