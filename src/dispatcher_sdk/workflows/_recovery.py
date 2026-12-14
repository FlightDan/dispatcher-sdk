"""Workflow control operations that may cross execution-owner boundaries."""
from __future__ import annotations

from collections.abc import Sequence
import json
from pathlib import Path
import time
from typing import Any

import sqlalchemy as sa
from ..core.db import DatabaseManager, sdk_invocations
from ..core.errors import canonical_json
from ..agents._execution_owner import invocation_execution_owner
from ..recovery import Reconciler
from ..recovery import RecoveryOutcome
from .store import WorkflowStore


class WorkflowRecovery:
    store: WorkflowStore
    db: DatabaseManager
    agent_app: Any
    reconciler: Reconciler | None
    sdk_dir: Path
    blobs: Any

    def _resume_parked_operation(self, run: dict[str, Any]) -> None:
        if run["status"] != "parked_action_required":
            return
        report = run["parked_report"] or {}
        kind = report.get("type")
        if kind not in ("InvocationCleanupPending", "RecoveryRequiredError"):
            return
        rid = run["run_id"]
        with self.store.run_transaction(rid, control=True) as conn:
            current = self.store.get_run(rid)
            if current["revision"] != run["revision"] or current["status"] != run["status"]:
                return
            if kind == "InvocationCleanupPending":
                ids = report["invocation_ids"]
                if conn.scalar(sa.select(sdk_invocations.c.invocation_id).where(
                    sdk_invocations.c.invocation_id.in_(ids),
                    sdk_invocations.c.state.in_(("queued", "running", "recovery_required")),
                ).limit(1)) is not None:
                    return
            elif report.get("ticket_id"):
                if report.get("invocation_id"):
                    row = conn.execute(sa.select(sdk_invocations.c.state, sdk_invocations.c.error_json)
                        .where(sdk_invocations.c.invocation_id == report["invocation_id"])).one_or_none()
                    if row is None or row.state in ("queued", "running", "recovery_required"):
                        return
                    if row.state not in ("succeeded", "resolved_succeeded"):
                        error = row.error_json or {"type": row.state}
                        self.store.set_ticket_state(rid, report["ticket_id"], "failed", error=error)
                        self.store.update_run_status(rid, "failed", error=error, allowed_from=(run["status"],))
                        return
                self.store.set_ticket_state(rid, report["ticket_id"], "pending")
            self.store.update_run_status(rid, "running", allowed_from=("parked_action_required",))

    def cancel_run(self, run_id: str, *, reason: str = "cancelled", wait: bool = False, timeout: float = 10.0) -> dict[str, Any]:
        def notify(ids: Sequence[str]) -> None:
            if self.agent_app is None:
                return
            for iid in ids:
                self.agent_app._signal_cancel(iid)
            if wait:
                deadline = time.monotonic() + max(0.0, timeout)
                for iid in ids:
                    while time.monotonic() < deadline:
                        row = self.agent_app.get_invocation(iid)
                        if row is None or row["state"] not in ("queued", "running"):
                            break
                        time.sleep(0.02)
        return self.store.cancel_run(run_id, reason=reason, notify=notify)

    def resolve_effect(self, run_id: str, scoped_key: str, outcome: RecoveryOutcome) -> Any:
        """Supply external evidence for a pending effect, using the reported step key."""
        with invocation_execution_owner(self.db, "effect:" + canonical_json([run_id, scoped_key])):
            return self.store.finish_effect(run_id, scoped_key, outcome)

    def resolve_native(self, intent_key: str, outcome: RecoveryOutcome) -> None:
        from ..agents._native_receipts import resolve_native

        record = self.db.get_intent(intent_key)
        if record is None:
            raise KeyError(intent_key)
        resolve_native(self.db, record, outcome)


    def gc_blobs(self) -> int:
        """Collect online under the same catalog lock as publishers, with fresh durable references."""
        def live() -> set[str]:
            from ._store_control import artifact_digests
            refs: set[str] = set()
            for path in (self.sdk_dir / "settlements").glob("*.json"):
                try:
                    refs.update(artifact_digests(json.loads(path.read_bytes())))
                except FileNotFoundError:
                    pass
            return refs | self.store.live_blob_digests()
        with self.blobs.catalog.access():
            return int(self.blobs._collect(live))
