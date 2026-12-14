"""Execution, replay and explicit reconciliation of durable workflow effects."""
from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ..agents._execution_owner import invocation_execution_owner
from ..core.errors import RecoveryRequiredError, WorkspaceBusyError, canonical_json
from ..recovery import RecoveryOperation, RecoveryOutcome, _effect_key, lookup
from .contracts import ContractError, validate_schema

if TYPE_CHECKING:
    from ._dsl import WorkflowContext


def perform_effect(ctx: WorkflowContext, key: str, fn: Callable[[], Any]) -> Any:
    if not isinstance(key, str) or not key.strip():
        raise ContractError("effect key must be a non-empty string")
    scoped_key = f"{ctx.scope_path}:{key}"
    logical_key = canonical_json([ctx.run_id, scoped_key])
    if getattr(ctx.engine.store._local, "tx_conn", None) is not None:
        raise ContractError("effect needs a committed claim before invoking user code")
    try:
        with invocation_execution_owner(ctx.engine.db, "effect:" + logical_key):
            return _perform_effect(ctx, scoped_key, logical_key, fn)
    except WorkspaceBusyError as exc:
        raise RecoveryRequiredError("another worker owns this effect", intent_key=logical_key) from exc


def _perform_effect(ctx: WorkflowContext, scoped_key: str, logical_key: str, fn: Callable[[], Any]) -> Any:
    owner = uuid4().hex
    state, saved = ctx.engine.store.claim_effect(ctx.run_id, scoped_key, owner)
    if state == "completed":
        return saved
    if state == "pending":
        operation = RecoveryOperation("effect", logical_key, ctx.run_id, scoped_key, generation=saved)
        outcome = lookup(ctx.engine.reconciler, operation)
        if outcome.status == "retry":
            ctx.engine.store.reclaim_effect(ctx.run_id, scoped_key, saved, owner)
            state = "claimed"
        else:
            owner = saved
    if state == "claimed":
        token = _effect_key.set(logical_key)
        try:
            try:
                value = fn()
            except Exception as exc:
                raise RecoveryRequiredError(f"effect callback raised before settlement: {exc}", intent_key=logical_key) from exc
            value = validate_schema(value, None, path=f"effect.{scoped_key}")
        finally:
            _effect_key.reset(token)
        outcome = RecoveryOutcome("succeeded", result=value)
    result = ctx.engine.store.finish_effect(ctx.run_id, scoped_key, outcome, owner=owner)
    if outcome.status == "failed":
        raise ContractError(outcome.error or "external effect failed")
    return result
