"""Metadata-only AgentApp activity recorded under the handler's original lease."""

from __future__ import annotations

import re
import time

from .._inspection import InspectionBudgetExceeded
from ..execution_kernel import ExecutionNotFoundError
from ..observability import ActivityRecorder, ObservationIdentity


_SOURCES = ("session", "proxy", "opencode", "tools")
_LABEL = re.compile(r"[A-Za-z0-9_.:/-]{1,192}\Z")
_LABELS = ("session_id", "turn_id", "tool_call_id", "bridge_call_id", "part_id", "message_id",
           "tool_name", "outcome")


class NativeActivity:
    def __init__(self, activity, *, mirror=None):
        self._activity = activity
        self._mirror = mirror if isinstance(mirror, ActivityRecorder) and mirror is not activity else None
        self.session_id = None
        self.cycle = 0

    @classmethod
    def for_handler(cls, activity, *, mirror=None):
        return cls(activity, mirror=mirror) if isinstance(activity, ActivityRecorder) else None

    def begin(self):
        self.cycle += 1
        self.session_id = None
        self.phase("session", "cycle_started")

    def source(self, source, state, reason=None):
        if source in _SOURCES and state in {"observed", "unknown", "closed"}:
            details = {"source": source, "source_state": state}
            if type(self.session_id) is str and _LABEL.fullmatch(self.session_id):
                details["session_id"] = self.session_id
            if type(reason) is str and _LABEL.fullmatch(reason):
                details["reason"] = reason
            self._emit(details)

    def phase(self, source, phase, **fields):
        if source not in _SOURCES or type(phase) is not str or not _LABEL.fullmatch(phase):
            return
        details = {"source": source, "phase": phase}
        fields.setdefault("session_id", self.session_id)
        for key in _LABELS:
            value = fields.get(key)
            if type(value) is str and _LABEL.fullmatch(value):
                details[key] = value
        count = fields.get("byte_count")
        if type(count) is int and 0 <= count < 2**63:
            details["byte_count"] = count
        self._emit(details)

    def _emit(self, details):
        payload = {"cycle": self.cycle, **details}
        self._activity._native_activity(payload)
        if self._mirror is not None:
            try:
                self._mirror._native_activity(dict(payload))
            except Exception:
                pass


def inspect_native_activity(app, invocation_id, timeout):
    if type(timeout) not in (float, int) or not 0 < timeout < float("inf"):
        raise ValueError("timeout must be finite and positive")
    deadline = time.monotonic() + timeout
    report = {
        "invocation_id": invocation_id, "run_id": None, "request_id": None, "deadline": None,
        "execution_id": None, "attempt": None, "fence": None,
        "last_confirmed": None, "events": [], "history_truncated": False,
        "collection_gaps": None, "last_collection_at": None,
        "sources": {name: {"state": "unknown", "reason": "no_evidence", "last_confirmed": None}
                    for name in _SOURCES},
        "tool_bridge_correlation": "unknown",
    }
    journal = app.runtime.observation_journal
    kernel = app.runtime.kernel
    try:
        with app.store._caller_control_deadline(deadline):
            row = app.store.get(invocation_id)
        report.update(run_id=row["run_id"], request_id=row["request_id"], deadline=row["deadline"])
        if row["command"] is None:
            return report
        execution_id = row["command"]["execution_id"]
        report["execution_id"] = execution_id
        attempt, fence = kernel._observe_execution_generation(execution_id, deadline=deadline)
        report.update(attempt=attempt, fence=fence)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return _unavailable(report, "observation_query_timeout")
        if journal is None:
            return _unavailable(report, "observation_unavailable")
        identity = ObservationIdentity(execution_id, attempt, fence)
        captured = journal._native_activity_events(identity, timeout=remaining)
        current_attempt, current_fence = kernel._observe_execution_generation(execution_id, deadline=deadline)
        if (current_attempt, current_fence) != (attempt, fence):
            report.update(attempt=current_attempt, fence=current_fence)
            return _unavailable(report, "generation_changed")
        summaries = captured.pop("summaries")
        collector_state = captured.pop("collector_state")
        collector_replaced = captured.pop("collector_replaced")
        report.update(captured)
    except ExecutionNotFoundError:
        # Keep the usual unknown-invocation contract. A staged dispatch can
        # exist in Agent storage before the Kernel accepts its execution.
        return _unavailable(report, "execution_not_accepted")
    except KeyError:
        raise
    except (InspectionBudgetExceeded, TimeoutError):
        return _unavailable(report, "observation_query_timeout")
    except Exception:
        reason = ("observation_query_timeout" if time.monotonic() >= deadline
                  else "observation_query_unavailable")
        return _unavailable(report, reason)

    events = [event for event in report["events"] if _valid_event(event)]
    latest = [event for event in summaries if _valid_event(event)]
    invalid_events = len(events) != len(report["events"]) or len(latest) != len(summaries)
    if invalid_events:
        report.update(events=events, history_truncated=True)
    checkpoints = latest or events
    cycle = max((event["cycle"] for event in checkpoints), default=None)
    for event in sorted(checkpoints, key=lambda event: event["sequence"]):
        if event["cycle"] != cycle:
            continue
        source = report["sources"][event["source"]]
        if event.get("source_state") in ("observed", "closed", "unknown"):
            source.update(state=event["source_state"], reason=event.get("reason"))
        if "phase" in event:
            source["last_confirmed"] = report["last_confirmed"] = event
    # A prior observed source does not prove continuity after a lost capture
    # batch or Runtime restart. Retain its last event as a historical fact.
    live = None
    if app._resources_lock.acquire(blocking=False):
        try:
            owner = app._local_resource_owners.get(invocation_id)
            live = (owner is not None and (owner[0]["execution_id"], owner[0]["attempt"], owner[0]["fence"]) ==
                    (identity.execution_id, identity.attempt, identity.fence))
        finally:
            app._resources_lock.release()
    last_collection = report["last_collection_at"]
    stale = last_collection is None or not 0 <= time.time() - last_collection <= journal.options.process_freshness
    if invalid_events:
        reason = "invalid_collection_event"
    elif report["collection_gaps"]:
        reason = "collection_gap"
    elif collector_replaced:
        reason = "collector_replaced"
    elif live is None:
        reason = "collector_query_unavailable"
    elif not live or collector_state != "active":
        reason = "collector_inactive"
    else:
        reason = "collection_stale" if stale else None
    for source in report["sources"].values():
        if source["state"] == "observed" and reason is not None:
            source.update(state="unknown", reason=reason)
    return report


def _valid_event(event):
    return (type(event.get("cycle")) is int and event.get("source") in _SOURCES
            and type(event.get("sequence")) is int)


def _unavailable(report, reason):
    for source in report["sources"].values():
        source["reason"] = reason
    return report
