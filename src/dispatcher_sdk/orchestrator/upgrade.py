"""Safe live upgrade of paused or active managed Orchestrator Runs."""

from __future__ import annotations

import json
import math
from pathlib import Path
import time
from typing import Any, Mapping, Sequence

from ..content import decode_value
from ..execution_kernel._registry import handler_revision
from ..execution_kernel._sqlite_execution import _sync_unentered_limits_envelope
from ..execution_kernel.contracts import ExecutionCommandV2, RetryPolicy
from ..execution_kernel.errors import CASConflictError, ExecutionNotFoundError
from .contracts import (
    TERMINAL,
    CommandConflict,
    CommandReceiptExpired,
    OrchestrationError,
    RevisionConflict,
    canonical,
    clone,
    digest,
    identifier,
    integer,
)


_ALLOWED_TASK_UPDATE_FIELDS = frozenset(
    {"payload", "timeout_seconds", "handler_id", "handler_contract_version", "retry_policy", "deadline_at"}
)


class UpgradeRunMixin:
    """First-class controlled live upgrade for managed Orchestrator Runs."""

    def upgrade_run(
        self,
        run_id: str,
        *,
        request_id: str,
        expected_run_revision: int,
        expected_control_epoch: int,
        mode: str = "drain",
        timeout_seconds: float = 30.0,
        task_updates: Mapping[str, Mapping[str, Any]] | None = None,
        resume: bool = True,
    ) -> dict[str, Any]:
        """Pause (if active), rebind pending/unleased tasks to current handlers, and resume.

        Safe against concurrent workers: only ``planned``, unmaterialized
        ``pending_dispatch``, or unleased Kernel ``queued`` (attempt=0) tasks
        are rebound to the runtime's current ``handler-v1:`` revisions and
        optional ``task_updates``. Replay with the same ``request_id`` is
        idempotent.
        """
        identifier(run_id, "run_id")
        identifier(request_id, "request_id")
        integer(expected_run_revision, "expected_run_revision")
        integer(expected_control_epoch, "expected_control_epoch")
        if mode not in {"drain", "interrupt"}:
            raise OrchestrationError("upgrade_run mode must be 'drain' or 'interrupt'")
        if (
            type(timeout_seconds) not in (int, float)
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0
        ):
            raise OrchestrationError("timeout_seconds must be finite and positive")
        if type(resume) is not bool:
            raise OrchestrationError("resume must be a boolean")
        normalized_updates: dict[str, dict[str, Any]] = {}
        if task_updates is not None:
            if not isinstance(task_updates, Mapping):
                raise OrchestrationError("task_updates must be a mapping")
            for tid, spec in task_updates.items():
                identifier(tid, "task_id")
                if not isinstance(spec, Mapping):
                    raise OrchestrationError(f"task_updates[{tid!r}] must be a mapping")
                unknown = set(spec) - _ALLOWED_TASK_UPDATE_FIELDS
                if unknown:
                    raise OrchestrationError(f"unsupported task update fields: {sorted(unknown)}")
                clean: dict[str, Any] = {}
                for field, value in spec.items():
                    if field == "retry_policy":
                        if isinstance(value, RetryPolicy):
                            clean[field] = value.to_dict()
                        elif isinstance(value, Mapping):
                            clean[field] = RetryPolicy.from_dict(dict(value)).to_dict()
                        else:
                            raise OrchestrationError("retry_policy update must be RetryPolicy or mapping")
                    elif field == "payload":
                        clean[field] = clone(value)
                    else:
                        clean[field] = value
                normalized_updates[tid] = clean
        fingerprint = digest(
            {
                "kind": "managed_upgrade",
                "run_id": run_id,
                "mode": mode,
                "task_updates": normalized_updates,
                "resume": resume,
            }
        )
        with self._readonly() as connection:
            self._assert_not_disposed(connection, run_id)
            receipt = connection.execute(
                "SELECT digest,response FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                (run_id, request_id),
            ).fetchone()
            if receipt is None:
                if (
                    connection.execute(
                        "SELECT 1 FROM sdk_retention_times WHERE category='expired_command' AND record_key=?",
                        (canonical([run_id, request_id]),),
                    ).fetchone()
                    is not None
                ):
                    raise CommandReceiptExpired(run_id, request_id)
                upgraded_rows = connection.execute(
                    "SELECT revision,payload FROM sdk_events WHERE run_id=? AND kind='managed.upgraded' "
                    "ORDER BY sequence DESC",
                    (run_id,),
                ).fetchall()
                upgraded_event_revision: int | None = None
                ev_payload: dict[str, Any] | None = None
                for urow in upgraded_rows:
                    decoded = decode_value(connection, urow["payload"])
                    if isinstance(decoded, dict) and decoded.get("request_id") == request_id:
                        upgraded_event_revision = int(urow["revision"])
                        ev_payload = decoded
                        break
                pause_receipt_row = connection.execute(
                    "SELECT digest,response FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                    (run_id, f"{request_id}:pause"),
                ).fetchone()
            else:
                if receipt["digest"] != fingerprint:
                    raise CommandConflict("managed upgrade request_id already has different content")
                return json.loads(receipt["response"])

        if ev_payload is not None:
            assert upgraded_event_revision is not None
            ev_digest = ev_payload.get("digest")
            if ev_digest is not None and ev_digest != fingerprint:
                raise CommandConflict("managed upgrade request_id already has different content")
            upgraded_revision = upgraded_event_revision
            paused_epoch = int(ev_payload["control_epoch"])
            upgraded_tasks = list(ev_payload["upgraded_tasks"])
            generation = int(ev_payload["generation"])
            if not resume:
                response = {
                    "run_id": run_id,
                    "control_state": "paused",
                    "control_epoch": paused_epoch,
                    "generation": generation,
                    "run_revision": upgraded_revision,
                    "upgraded_tasks": upgraded_tasks,
                }
            else:
                resumed = self._request_managed_control(
                    run_id,
                    request_id=f"{request_id}:resume",
                    kind="resume",
                    expected_run_revision=upgraded_revision,
                    expected_control_epoch=paused_epoch,
                )
                response = {
                    "run_id": run_id,
                    "control_state": resumed["control_state"],
                    "control_epoch": int(resumed["control_epoch"]),
                    "generation": int(resumed["generation"]),
                    "run_revision": int(resumed["run_revision"]),
                    "upgraded_tasks": upgraded_tasks,
                }
            with self._transaction() as connection:
                existing = connection.execute(
                    "SELECT digest,response FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                    (run_id, request_id),
                ).fetchone()
                if existing is not None:
                    if existing["digest"] != fingerprint:
                        raise CommandConflict("managed upgrade request_id already has different content")
                    return json.loads(existing["response"])
                if (
                    connection.execute(
                        "SELECT 1 FROM sdk_retention_times WHERE category='expired_command' AND record_key=?",
                        (canonical([run_id, request_id]),),
                    ).fetchone()
                    is not None
                ):
                    raise CommandReceiptExpired(run_id, request_id)
                connection.execute(
                    "INSERT INTO sdk_managed_commands(run_id,request_id,digest,response) VALUES(?,?,?,?)",
                    (run_id, request_id, fingerprint, canonical(response)),
                )
            return response

        if self.runtime is None:
            raise OrchestrationError("upgrade_run requires an attached Runtime")

        same_store_kernel = (
            getattr(self.kernel, "db_path", None) is not None
            and str(Path(self.kernel.db_path).resolve()) == self.db_path
        )
        control = self.get_managed_control(run_id)
        run_state = self.get_run(run_id)
        if run_state["state"] != "running":
            raise OrchestrationError("terminal Run cannot be upgraded")
        with self._readonly() as connection:
            active_recovery = self._active_recovery(connection, run_id)
            if active_recovery is not None:
                raise OrchestrationError(
                    f"Run recovery {active_recovery['recovery_id']} is still activating"
                )
            kernel_queued_unleased: dict[str, bool] = {}
            if same_store_kernel:
                for tid, task in run_state["tasks"].items():
                    att = task["attempts"][-1]
                    if att["state"] == "queued":
                        eid = att["command"]["execution_id"]
                        krow = connection.execute(
                            "SELECT state,attempt,lease_owner FROM kernel_executions WHERE execution_id=?",
                            (eid,),
                        ).fetchone()
                        kernel_queued_unleased[tid] = (
                            krow is None
                            or (
                                krow["state"] == "queued"
                                and int(krow["attempt"]) == 0
                                and krow["lease_owner"] is None
                            )
                        )
        if not same_store_kernel:
            can_rebind_split = callable(getattr(self.kernel, "_rebind_unleased_queued_command", None))
            for tid, task in run_state["tasks"].items():
                att = task["attempts"][-1]
                if att["state"] == "queued":
                    eid = att["command"]["execution_id"]
                    try:
                        ks = self.kernel.get(eid)
                        kernel_queued_unleased[tid] = (
                            can_rebind_split
                            and ks.state == "queued"
                            and int(ks.attempt) == 0
                            and ks.lease is None
                        )
                    except ExecutionNotFoundError:
                        kernel_queued_unleased[tid] = True
        for tid in normalized_updates:
            if tid not in run_state["tasks"]:
                raise OrchestrationError(f"unknown managed task {tid!r}")
        for tid, task in run_state["tasks"].items():
            att = task["attempts"][-1]
            update = normalized_updates.get(tid)
            upgradeable_precheck = (
                att["state"] == "planned"
                or att["state"] == "pending_dispatch"
                or (att["state"] == "queued" and kernel_queued_unleased.get(tid, False))
            )
            if not upgradeable_precheck:
                if update is not None:
                    raise OrchestrationError(
                        f"task {tid!r} cannot be upgraded in state {att['state']!r}"
                    )
                continue
            cmd = dict(att["command"])
            if update is not None:
                cmd.update(update)
            try:
                new_binding = handler_revision(
                    self.runtime.handlers,
                    cmd["handler_id"],
                    cmd["handler_contract_version"],
                )
            except KeyError as exc:
                raise OrchestrationError(
                    f"runtime lacks handler {(cmd['handler_id'], cmd['handler_contract_version'])!r}"
                ) from exc
            cmd["registry_revision"] = new_binding
            try:
                ExecutionCommandV2.from_dict(cmd)
            except Exception as exc:
                raise OrchestrationError(f"invalid upgraded command for {tid!r}: {exc}") from exc

        pause_recovery = False
        pause_recovery_resp: dict[str, Any] | None = None
        if pause_receipt_row is not None:
            pause_fp = digest(
                {"kind": "pause", "run_id": run_id, "mode": mode, "drain_execution_ids": []}
            )
            if pause_receipt_row["digest"] != pause_fp:
                raise CommandConflict("managed upgrade request_id already has different content")
            pause_recovery_resp = json.loads(pause_receipt_row["response"])
            pause_epoch = int(pause_recovery_resp["control_epoch"])
            pause_baseline_revision = int(pause_recovery_resp.get("run_revision", expected_run_revision))
            control_matches = (
                expected_control_epoch == pause_epoch - 1
                and expected_run_revision == pause_baseline_revision
                and (
                    (control["control_state"] == "pausing" and int(control["control_epoch"]) == pause_epoch)
                    or (
                        control["control_state"] == "paused"
                        and int(control["control_epoch"]) in {pause_epoch, pause_epoch + 1}
                    )
                )
            )
            if control_matches:
                if run_state["revision"] == expected_run_revision:
                    pause_recovery = True
                elif int(run_state["revision"]) > expected_run_revision:
                    with self._readonly() as connection:
                        later_history = connection.execute(
                            "SELECT DISTINCT section FROM sdk_run_history WHERE run_id=? AND revision>?",
                            (run_id, expected_run_revision),
                        ).fetchall()
                        later_events = connection.execute(
                            "SELECT revision, kind FROM sdk_events WHERE run_id=? AND revision>?",
                            (run_id, expected_run_revision),
                        ).fetchall()
                    allowed_history = {"attempt"}
                    allowed_events = {
                        "execution.observed",
                        "delivery.failed",
                        "managed.pause.requested",
                        "managed.paused",
                    }
                    current_rev = int(run_state["revision"])
                    observed_revs = {
                        int(row["revision"])
                        for row in later_events
                        if expected_run_revision < int(row["revision"]) <= current_rev
                    }
                    if (
                        all(row["section"] in allowed_history for row in later_history)
                        and bool(later_events)
                        and len(observed_revs) == current_rev - expected_run_revision
                        and all(row["kind"] in allowed_events for row in later_events)
                    ):
                        pause_recovery = True

        def settle_pause_epoch(pause_epoch: int, drain_execution_ids: Sequence[str] = ()) -> tuple[int, int]:
            deadline = time.monotonic() + float(timeout_seconds)
            if mode == "interrupt":
                try:
                    self.flush(limit=100)
                except Exception:
                    pass
            while True:
                for eid in drain_execution_ids:
                    try:
                        ks = self.kernel.get(eid)
                    except Exception:
                        continue
                    if ks.state in TERMINAL:
                        try:
                            self.sync_execution(eid)
                        except Exception:
                            pass
                if mode == "interrupt":
                    with self._readonly() as connection:
                        pending_cleanup = [
                            str(row[0])
                            for row in connection.execute(
                                "SELECT execution_id FROM sdk_managed_cleanup_obligations "
                                "WHERE run_id=? AND control_epoch=? AND state='pending'",
                                (run_id, pause_epoch),
                            ).fetchall()
                        ]
                    for eid in pending_cleanup:
                        try:
                            ks = self.kernel.get(eid)
                        except Exception:
                            continue
                        if ks.state in TERMINAL:
                            try:
                                self._confirm_managed_cleanup_from_runtime(
                                    run_id, eid, control_epoch=pause_epoch
                                )
                            except Exception:
                                pass
                            try:
                                self.sync_execution(eid)
                            except Exception:
                                pass
                try:
                    self.reconcile_dispatch_permits(run_id)
                except Exception:
                    pass
                try:
                    settled = self._settle_managed_pause(run_id, expected_control_epoch=pause_epoch)
                    settled_epoch = int(settled["control_epoch"])
                    break
                except OrchestrationError:
                    if time.monotonic() >= deadline:
                        raise
                    if mode == "interrupt":
                        try:
                            self.flush(limit=100)
                        except Exception:
                            pass
                    time.sleep(0.02)
            return settled_epoch, self.get_run(run_id)["revision"]

        paused_epoch = expected_control_epoch
        current_revision = expected_run_revision
        if pause_recovery:
            assert pause_recovery_resp is not None
            pause_epoch = int(pause_recovery_resp["control_epoch"])
            if control["control_state"] == "pausing":
                paused_epoch, current_revision = settle_pause_epoch(
                    pause_epoch, pause_recovery_resp.get("drain_execution_ids", ())
                )
            else:
                paused_epoch = int(control["control_epoch"])
                current_revision = run_state["revision"]
        elif control["control_state"] == "active":
            if run_state["revision"] != expected_run_revision or control["control_epoch"] != expected_control_epoch:
                raise RevisionConflict("managed Run observation changed")
            pause_resp = self._request_managed_control(
                run_id,
                request_id=f"{request_id}:pause",
                kind="pause",
                expected_run_revision=expected_run_revision,
                expected_control_epoch=expected_control_epoch,
                mode=mode,
            )
            paused_epoch, current_revision = settle_pause_epoch(
                int(pause_resp["control_epoch"]), pause_resp.get("drain_execution_ids", ())
            )
        elif control["control_state"] == "pausing":
            if run_state["revision"] != expected_run_revision or control["control_epoch"] != expected_control_epoch:
                raise RevisionConflict("managed Run observation changed")
            paused_epoch, current_revision = settle_pause_epoch(int(control["control_epoch"]))
        else:
            if run_state["revision"] != expected_run_revision or control["control_epoch"] != expected_control_epoch:
                raise RevisionConflict("managed Run observation changed")

        upgraded_tasks: list[str] = []
        with self._transaction() as connection:
            receipt = connection.execute(
                "SELECT digest,response FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                (run_id, request_id),
            ).fetchone()
            if receipt is not None:
                if receipt["digest"] != fingerprint:
                    raise CommandConflict("managed upgrade request_id already has different content")
                return json.loads(receipt["response"])
            if (
                connection.execute(
                    "SELECT 1 FROM sdk_retention_times WHERE category='expired_command' AND record_key=?",
                    (canonical([run_id, request_id]),),
                ).fetchone()
                is not None
            ):
                raise CommandReceiptExpired(run_id, request_id)
            ctrl_row = connection.execute(
                "SELECT control_state,control_epoch,generation FROM sdk_managed_runs WHERE run_id=?",
                (run_id,),
            ).fetchone()
            if ctrl_row is None:
                raise OrchestrationError("unknown managed Run")
            if ctrl_row["control_state"] != "paused" or ctrl_row["control_epoch"] != paused_epoch:
                raise RevisionConflict("managed control state changed during upgrade")
            state = self._load(connection, run_id)
            if state["state"] != "running":
                raise OrchestrationError("terminal Run cannot be upgraded")
            active_recovery = self._active_recovery(connection, run_id)
            if active_recovery is not None:
                raise OrchestrationError(
                    f"Run recovery {active_recovery['recovery_id']} is still activating"
                )
            if state["revision"] != current_revision:
                raise RevisionConflict("managed Run revision changed during upgrade")
            for tid in normalized_updates:
                if tid not in state["tasks"]:
                    raise OrchestrationError(f"unknown managed task {tid!r}")
            outbox_rows = connection.execute(
                "SELECT sequence,payload FROM sdk_outbox WHERE run_id=? AND delivered=0",
                (run_id,),
            ).fetchall()
            outbox_by_eid: dict[str, list[tuple[int, dict[str, Any]]]] = {}
            for ob in outbox_rows:
                parsed = json.loads(ob["payload"])
                if isinstance(parsed, dict) and parsed.get("kind") == "dispatch" and "execution_id" in parsed:
                    outbox_by_eid.setdefault(parsed["execution_id"], []).append((int(ob["sequence"]), parsed))
            changes: set[tuple[str, str]] = set()
            split_kernel_rebinds: list[tuple[str, str, ExecutionCommandV2]] = []
            can_rebind_split = callable(getattr(self.kernel, "_rebind_unleased_queued_command", None))
            for tid, task in state["tasks"].items():
                idx = len(task["attempts"]) - 1
                att = task["attempts"][idx]
                eid = att["command"]["execution_id"]
                update = normalized_updates.get(tid)
                krow = None
                split_needs_rebind = False
                upgradeable = False
                if att["state"] == "planned":
                    upgradeable = True
                elif att["state"] in {"pending_dispatch", "queued"}:
                    if same_store_kernel:
                        krow = connection.execute(
                            "SELECT state,attempt,lease_owner FROM kernel_executions WHERE execution_id=?",
                            (eid,),
                        ).fetchone()
                        if krow is None:
                            upgradeable = True
                        elif (
                            krow["state"] == "queued"
                            and int(krow["attempt"]) == 0
                            and krow["lease_owner"] is None
                        ):
                            upgradeable = True
                    else:
                        try:
                            ks = self.kernel.get(eid)
                            if (
                                can_rebind_split
                                and ks.state == "queued"
                                and int(ks.attempt) == 0
                                and ks.lease is None
                            ):
                                upgradeable = True
                                split_needs_rebind = True
                        except ExecutionNotFoundError:
                            upgradeable = True
                if not upgradeable:
                    if update is not None:
                        raise OrchestrationError(
                            f"task {tid!r} cannot be upgraded in state {att['state']!r}"
                        )
                    continue
                cmd = dict(att["command"])
                if update is not None:
                    cmd.update(update)
                try:
                    new_binding = handler_revision(
                        self.runtime.handlers,
                        cmd["handler_id"],
                        cmd["handler_contract_version"],
                    )
                except KeyError as exc:
                    raise OrchestrationError(
                        f"runtime lacks handler {(cmd['handler_id'], cmd['handler_contract_version'])!r}"
                    ) from exc
                cmd["registry_revision"] = new_binding
                try:
                    validated_obj = ExecutionCommandV2.from_dict(cmd)
                    validated = validated_obj.to_dict()
                except Exception as exc:
                    raise OrchestrationError(f"invalid upgraded command for {tid!r}: {exc}") from exc
                if canonical(validated) == canonical(att["command"]):
                    continue
                att["command"] = validated
                encoded_cmd = canonical(validated)
                changes.add(("attempt", canonical([tid, idx])))
                connection.execute(
                    "UPDATE sdk_executions SET command=? WHERE execution_id=?",
                    (encoded_cmd, eid),
                )
                for seq, payload in outbox_by_eid.get(eid, ()):
                    payload["command"] = validated
                    connection.execute(
                        "UPDATE sdk_outbox SET payload=? WHERE sequence=?",
                        (canonical(payload), seq),
                    )
                if krow is not None:
                    res = connection.execute(
                        "UPDATE kernel_executions SET command_json=?, registry_revision=? "
                        "WHERE execution_id=? AND state='queued' AND attempt=0 AND lease_owner IS NULL",
                        (encoded_cmd, validated["registry_revision"], eid),
                    )
                    if res.rowcount != 1:
                        raise RevisionConflict(f"task {tid!r} was claimed during upgrade")
                    try:
                        _sync_unentered_limits_envelope(connection, eid, validated_obj)
                    except CASConflictError as exc:
                        raise RevisionConflict(f"task {tid!r} was claimed during upgrade") from exc
                elif split_needs_rebind:
                    split_kernel_rebinds.append((tid, eid, validated_obj))
                upgraded_tasks.append(tid)
            for tid, eid, validated_obj in split_kernel_rebinds:
                try:
                    self.kernel._rebind_unleased_queued_command(eid, validated_obj)
                except CASConflictError as exc:
                    raise RevisionConflict(f"task {tid!r} was claimed during upgrade") from exc
            upgraded_tasks.sort()
            state["revision"] += 1
            self._save(connection, state, changes=changes, _skip_unchanged_roots=True)
            upgraded_revision = int(state["revision"])
            event_payload = {
                "request_id": request_id,
                "digest": fingerprint,
                "upgraded_tasks": upgraded_tasks,
                "control_epoch": paused_epoch,
                "generation": ctrl_row["generation"],
            }
            self._event(connection, state, "managed.upgraded", event_payload)
            final_control_state = "paused"
            final_epoch = paused_epoch
            response = {
                "run_id": run_id,
                "control_state": final_control_state,
                "control_epoch": final_epoch,
                "generation": ctrl_row["generation"],
                "run_revision": upgraded_revision,
                "upgraded_tasks": upgraded_tasks,
            }
            if not resume:
                connection.execute(
                    "INSERT INTO sdk_managed_commands(run_id,request_id,digest,response) VALUES(?,?,?,?)",
                    (run_id, request_id, fingerprint, canonical(response)),
                )
                return response

        resumed = self._request_managed_control(
            run_id,
            request_id=f"{request_id}:resume",
            kind="resume",
            expected_run_revision=upgraded_revision,
            expected_control_epoch=paused_epoch,
        )
        response = {
            "run_id": run_id,
            "control_state": resumed["control_state"],
            "control_epoch": int(resumed["control_epoch"]),
            "generation": int(resumed["generation"]),
            "run_revision": int(resumed["run_revision"]),
            "upgraded_tasks": upgraded_tasks,
        }
        with self._transaction() as connection:
            existing = connection.execute(
                "SELECT digest,response FROM sdk_managed_commands WHERE run_id=? AND request_id=?",
                (run_id, request_id),
            ).fetchone()
            if existing is None:
                if (
                    connection.execute(
                        "SELECT 1 FROM sdk_retention_times WHERE category='expired_command' AND record_key=?",
                        (canonical([run_id, request_id]),),
                    ).fetchone()
                    is not None
                ):
                    raise CommandReceiptExpired(run_id, request_id)
                connection.execute(
                    "INSERT INTO sdk_managed_commands(run_id,request_id,digest,response) VALUES(?,?,?,?)",
                    (run_id, request_id, fingerprint, canonical(response)),
                )
            else:
                if existing["digest"] != fingerprint:
                    raise CommandConflict("managed upgrade request_id already has different content")
                return json.loads(existing["response"])
        return response
