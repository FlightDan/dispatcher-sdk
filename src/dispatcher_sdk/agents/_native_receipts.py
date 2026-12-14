"""Durable adapter receipts. Large results use private immutable receipt files."""

from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
import time
from typing import Any
from uuid import UUID, uuid4

import sqlalchemy as sa

from ..core._atomic_file import publish_exclusive
from ..core.db import DatabaseManager, IntentRecord, sdk_intents, sdk_kv_meta, upsert_row
from ..core.errors import AdapterError, RecoveryRequiredError
from ..recovery import Reconciler, RecoveryOperation, RecoveryOutcome, lookup, verified_retry
from .ports import RuntimeResult

_FORMAT = "sdk.native-result.v1"


def success(result: RuntimeResult) -> dict[str, Any]:
    return {"format": _FORMAT, "result": asdict(result)}


def failure(code: str, message: str) -> dict[str, Any]:
    return {"format": _FORMAT, "error": {"code": code, "message": message}}


def encode(state_dir: Path, receipt: Any, *, artifacts: dict[str, Any] | None = None) -> Any:
    if isinstance(receipt, RuntimeResult):
        receipt = success(receipt)
    if not isinstance(receipt, dict) or receipt.get("format") != _FORMAT:
        return receipt
    if artifacts:
        receipt = {**receipt, "artifacts": dict(artifacts)}
    data = json.dumps(receipt, ensure_ascii=False, allow_nan=False).encode("utf-8")
    if len(data) < 8192:
        return receipt
    directory = state_dir / "native-receipts"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    name = uuid4().hex
    publish_exclusive(directory / name, data)
    return {"format": _FORMAT, "file": name}


def _decode(db: DatabaseManager, record: IntentRecord, receipt: Any, artifacts: dict[str, Any] | None = None) -> RuntimeResult:
    try:
        if receipt.get("format") != _FORMAT:
            raise ValueError("incomplete legacy receipt")
        if "file" in receipt:
            name = UUID(receipt["file"]).hex
            receipt = json.loads((db.target.state_dir / "native-receipts" / name).read_bytes())
        if "error" in receipt:
            error = receipt["error"]
            raise AdapterError(error["message"], code=error["code"])
        result = RuntimeResult(**receipt["result"])
        if artifacts is not None:
            artifacts.update(receipt.get("artifacts", {}))
        return result
    except (OSError, ValueError, TypeError, AttributeError, KeyError) as exc:
        raise RecoveryRequiredError(f"unreadable native result for {record.intent_key!r}: {exc}",
                                    intent_key=record.intent_key) from exc


def quarantine_legacy_direct(db: DatabaseManager, key: str, invocation_id: str, step_key: str, attempt: int) -> None:
    with db.connect() as reader:
        legacy = reader.scalar(sa.select(sdk_kv_meta.c.v).where(
            sdk_kv_meta.c.namespace == "legacy_direct_ticket", sdk_kv_meta.c.k == invocation_id))
    if legacy is None:
        return
    now = time.time()
    with db.begin() as conn:
        upsert_row(conn, sdk_intents, values={
            "intent_key": key, "invocation_id": invocation_id, "step_key": step_key,
            "attempt": attempt, "fence": attempt, "state": "recovery_required",
            "payload_json": {"reason": "pre-upgrade ticket had volatile native intents"},
            "created_at": now, "updated_at": now,
        }, conflict_cols=("intent_key",), update_cols=())


def resolve_native(db: DatabaseManager, record: IntentRecord, outcome: RecoveryOutcome) -> None:
    if outcome.status == "succeeded":
        result = outcome.result if isinstance(outcome.result, RuntimeResult) else RuntimeResult(outcome.result)
        doc = success(result)
    elif outcome.status == "failed":
        doc = failure("reconciled_failure", outcome.error or "external operation failed")
    else:
        raise ValueError("a confirmed external outcome is required")
    receipt = encode(db.target.state_dir, doc)
    with db.begin() as conn:
        current = conn.execute(sa.select(sdk_intents).where(sdk_intents.c.intent_key == record.intent_key)
                               .with_for_update()).mappings().one()
        if (current["state"], current["attempt"], current["fence"]) != (record.state, record.attempt, record.fence):
            raise RecoveryRequiredError("native operation changed during reconciliation", intent_key=record.intent_key)
        if record.state == "completed":
            try:
                _decode(db, record, record.result)
            except RecoveryRequiredError:
                pass
            else:
                raise ValueError("a complete native result is immutable")
            existing = conn.scalar(sa.select(sdk_kv_meta.c.v).where(
                sdk_kv_meta.c.namespace == "native_reconciled", sdk_kv_meta.c.k == record.intent_key))
            if existing is not None:
                raise ValueError("native operation already has a reconciled result")
            # Preserve the original terminal receipt for inspection.
            upsert_row(conn, sdk_kv_meta, values={"namespace": "native_reconciled", "k": record.intent_key,
                       "v": json.dumps(receipt), "updated_at": time.time()}, conflict_cols=("namespace", "k"), update_cols=())
        elif record.state in ("recovery_required", "indeterminate"):
            conn.execute(sa.update(sdk_intents).where(sdk_intents.c.intent_key == record.intent_key)
                         .values(state="completed", result_json=receipt, updated_at=time.time()))
        else:
            raise RecoveryRequiredError("native operation is not awaiting reconciliation", intent_key=record.intent_key)


def replay_native(db: DatabaseManager, key: str, run_id: str, callback: Reconciler | None,
                  artifacts: dict[str, Any] | None = None) -> RuntimeResult | None:
    record = db.get_intent(key)
    if record is None or record.state in ("not_launched", "performing", "retry_authorized"):
        return None
    if record.state == "completed":
        with db.connect() as conn:
            extra = conn.scalar(sa.select(sdk_kv_meta.c.v).where(
                sdk_kv_meta.c.namespace == "native_reconciled", sdk_kv_meta.c.k == key))
        try:
            return _decode(db, record, json.loads(extra) if extra is not None else record.result, artifacts)
        except RecoveryRequiredError:
            if callback is None:
                raise
    operation = RecoveryOperation("native", key, run_id, record.step_key, record.invocation_id, record.result,
                                  generation=f"{record.attempt}:{record.fence}")
    outcome = lookup(callback, operation)
    if verified_retry(outcome, operation):
        if record.state not in ("indeterminate", "recovery_required"):
            raise RecoveryRequiredError("a completed native operation cannot be retried", intent_key=key)
        with db.begin() as conn:
            changed = conn.execute(sa.update(sdk_intents).where(
                sdk_intents.c.intent_key == key, sdk_intents.c.attempt == record.attempt,
                sdk_intents.c.fence == record.fence, sdk_intents.c.state == record.state,
            ).values(state="retry_authorized", fence=record.fence + 1,
                     payload_json={"retry_basis": outcome.result.basis, "verified_generation": operation.generation}, updated_at=time.time()))
            if changed.rowcount != 1:
                raise RecoveryRequiredError("native recovery generation changed", intent_key=key)
        return None
    resolve_native(db, record, outcome)
    return replay_native(db, key, run_id, None, artifacts)


def reconcile_invocation(app: Any, invocation_id: str, *, requeue: bool, resolved_key: str | None = None) -> bool:
    """Apply read-only external evidence, then resume the original SDK invocation."""
    from ..core.db import sdk_invocations
    row = app.get_invocation(invocation_id)
    if row is None or row["state"] != "recovery_required" or (row.get("error") or {}).get("type") == "InvocationCleanupPending":
        return False
    with app.db.connect() as conn:
        keys = list(conn.scalars(sa.select(sdk_intents.c.intent_key).where(
            sdk_intents.c.invocation_id == invocation_id, sdk_intents.c.state.in_(("indeterminate", "recovery_required", "retry_authorized")),
        )))
    legacy = (row.get("error") or {}).get("intent_key")
    if legacy and legacy not in keys:
        keys.append(legacy)
    if resolved_key and resolved_key not in keys:
        keys.append(resolved_key)
    if not keys:
        return False
    for key in keys:
        try:
            if replay_native(app.db, key, row["run_id"], app.reconciler) is None:
                rec = app.db.get_intent(key)
                if rec is None or rec.state not in ("not_launched", "retry_authorized"):
                    return False
        except RecoveryRequiredError:
            return False
        except AdapterError:
            pass  # The persisted failure is replayed through the normal adapter boundary.
    with app.db.begin() as conn:
        values: dict[str, Any] = {"state": "queued" if requeue else "running", "updated_at": time.time(),
                                  "error_json": None}
        if requeue:
            values["metadata_json"] = {**row["metadata"], "_sdk_internal_recovery_dispatch": uuid4().hex}
        restored = conn.execute(sa.update(sdk_invocations).where(
            sdk_invocations.c.invocation_id == invocation_id, sdk_invocations.c.state == "recovery_required",
            sdk_invocations.c.cancel_requested == 0,
        ).values(**values))
        return restored.rowcount == 1


def resolve_app_native(app: Any, key: str, outcome: RecoveryOutcome) -> None:
    from ._execution_owner import invocation_execution_owner
    from ._lifecycle import ensure_invocation_enqueued

    record = app.db.get_intent(key)
    if record is None or app.get_invocation(record.invocation_id) is None:
        raise KeyError(key)
    with invocation_execution_owner(app.db, record.invocation_id):
        resolve_native(app.db, record, outcome)
        ready = reconcile_invocation(app, record.invocation_id, requeue=True, resolved_key=key)
    if ready:
        ensure_invocation_enqueued(app, record.invocation_id)


def reconcile_app_receipts(app: Any) -> None:
    from ._execution_owner import invocation_execution_owner
    from ..core.db import sdk_invocations
    from ..core.errors import WorkspaceBusyError

    receipt = sa.select(sdk_intents.c.intent_key).where(
        sdk_intents.c.invocation_id == sdk_invocations.c.invocation_id,
        sdk_intents.c.state.in_(("completed", "retry_authorized")),
    ).order_by(sdk_intents.c.created_at.desc()).limit(1).scalar_subquery()
    with app.db.connect() as conn:
        candidates = conn.execute(sa.select(sdk_invocations.c.invocation_id, receipt).where(
            sdk_invocations.c.application_key == app.application_key, sdk_invocations.c.cancel_requested == 0,
            sa.or_(sdk_invocations.c.state == "recovery_required",
                   sa.and_(sdk_invocations.c.state == "running", receipt.is_not(None))),
        )).all()
    for iid, key in candidates:
        try:
            with invocation_execution_owner(app.db, iid):
                # A worker may die after committing its native receipt while the
                # enclosing SDK invocation and physical DBOS job still say running.
                if key is not None:
                    with app.db.begin() as conn:
                        conn.execute(sa.update(sdk_invocations).where(
                            sdk_invocations.c.invocation_id == iid, sdk_invocations.c.state == "running",
                            sdk_invocations.c.cancel_requested == 0,
                        ).values(state="recovery_required", error_json={"type": "RecoveryRequiredError",
                                 "intent_key": key}, updated_at=time.time()))
                reconcile_invocation(app, iid, requeue=True)
        except WorkspaceBusyError:
            continue
