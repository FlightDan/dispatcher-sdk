"""SQLAlchemy schema definitions for SDK control-plane and workflow triad tables."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
from typing import Any, Literal

import sqlalchemy as sa
from sqlalchemy.engine import Engine, ExceptionContext

from .errors import MAX_DB_HANDLE_BYTES, canonical_json

metadata = sa.MetaData()


def _raise_handle_limit(
    raw: str,
    *,
    label: str,
    max_bytes: int,
    inclusive_limit: bool,
    oversize_error: Literal["value", "contract"],
) -> None:
    size = len(raw.encode("utf-8"))
    too_large = size > max_bytes if inclusive_limit else size >= max_bytes
    if not too_large:
        return
    if inclusive_limit:
        msg = f"{label} exceeds maximum serialized byte limit ({size} > {max_bytes})"
    else:
        msg = (
            f"{label} exceeds <16 KiB database handle limit ({size} >= {max_bytes}); "
            "offload large payloads to CAS ArtifactHandle or bare Git"
        )
    if oversize_error == "contract":
        from ..workflows._schema import ContractError

        raise ContractError(msg)
    raise ValueError(msg)


class CanonicalJSON(sa.TypeDecorator[Any]):
    """SQLAlchemy JSON-over-Text type with canonical encoding and optional byte-limit enforcement."""

    impl = sa.Text
    cache_ok = True

    def __init__(
        self,
        label: str = "database JSON handle",
        *,
        max_bytes: int | None = None,
        inclusive_limit: bool = False,
        oversize_error: Literal["value", "contract"] = "value",
        encode_none: bool = False,
        strict: bool = True,
        container_type: type[Any] | None = None,
    ) -> None:
        super().__init__()
        self.label = label
        self.max_bytes = max_bytes
        self.inclusive_limit = inclusive_limit
        self.oversize_error: Literal["value", "contract"] = oversize_error
        self.encode_none = encode_none
        self.strict = strict
        self.container_type = container_type

    def _encode(self, value: Any) -> str:
        if self.strict:
            return canonical_json(value)
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)

    def validate_and_encode(self, value: Any) -> str | None:
        if value is None:
            if not self.encode_none:
                return None
            raw = "null"
        elif self.container_type is not None and isinstance(value, str):
            parsed = json.loads(value)
            if not isinstance(parsed, self.container_type):
                raise ValueError(f"{self.label} must decode to {self.container_type.__name__}")
            raw = self._encode(parsed)
        else:
            if self.container_type is dict and isinstance(value, Mapping) and type(value) is not dict:
                value = dict(value)
            elif (
                self.container_type is list
                and isinstance(value, Sequence)
                and not isinstance(value, (str, bytes, bytearray, list))
            ):
                value = list(value)
            if self.container_type is not None and not isinstance(value, self.container_type):
                raise ValueError(f"{self.label} must be a {self.container_type.__name__}")
            raw = self._encode(value)
        if self.max_bytes is not None:
            _raise_handle_limit(
                raw,
                label=self.label,
                max_bytes=self.max_bytes,
                inclusive_limit=self.inclusive_limit,
                oversize_error=self.oversize_error,
            )
        return raw

    def process_bind_param(self, value: Any, dialect: Any) -> str | None:
        _ = dialect
        try:
            return self.validate_and_encode(value)
        except (ValueError, TypeError, RecursionError) as exc:
            setattr(exc, "_sdk_column_validation", True)
            raise

    def process_result_value(self, value: str | None, dialect: Any) -> Any:
        _ = dialect
        if value is None:
            return None
        return json.loads(value)


class BoundedJSONText(sa.TypeDecorator[str]):
    """SQLAlchemy Text column storing pre-encoded JSON strings with byte-limit enforcement."""

    impl = sa.Text
    cache_ok = True

    def __init__(
        self,
        label: str = "database JSON handle",
        *,
        max_bytes: int | None = None,
        oversize_error: Literal["value", "contract"] = "value",
    ) -> None:
        super().__init__()
        self.label = label
        self.max_bytes = max_bytes
        self.oversize_error: Literal["value", "contract"] = oversize_error

    def validate_raw(self, value: Any) -> str | None:
        if value is None:
            return None
        raw = value if isinstance(value, str) else canonical_json(value)
        if self.max_bytes is not None:
            _raise_handle_limit(
                raw,
                label=self.label,
                max_bytes=self.max_bytes,
                inclusive_limit=False,
                oversize_error=self.oversize_error,
            )
        return raw

    def process_bind_param(self, value: Any, dialect: Any) -> str | None:
        _ = dialect
        try:
            return self.validate_raw(value)
        except (ValueError, TypeError, RecursionError) as exc:
            setattr(exc, "_sdk_column_validation", True)
            raise


@sa.event.listens_for(Engine, "handle_error")
def _unwrap_sdk_column_validation_error(ctx: ExceptionContext) -> BaseException | None:
    """Expose domain validation errors (ValueError/ContractError/etc.) instead of SQLAlchemy StatementError."""
    orig = ctx.original_exception
    if orig is not None and getattr(orig, "_sdk_column_validation", False):
        return orig
    return None


def validate_column_value(column: sa.Column[Any], value: Any) -> str | None:
    """Validate and encode a value against a CanonicalJSON or BoundedJSONText column."""
    col_type = column.type
    if isinstance(col_type, CanonicalJSON):
        return col_type.validate_and_encode(value)
    if isinstance(col_type, BoundedJSONText):
        return col_type.validate_raw(value)
    raise TypeError(f"unsupported column type {type(col_type)!r}")

    def process_result_value(self, value: str | None, dialect: Any) -> str | None:
        _ = dialect
        return value

sdk_kv_meta = sa.Table(
    "sdk_kv_meta",
    metadata,
    sa.Column("namespace", sa.Text(), nullable=False),
    sa.Column("k", sa.Text(), nullable=False),
    sa.Column("v", sa.Text(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("namespace", "k"),
)

sdk_intents = sa.Table(
    "sdk_intents",
    metadata,
    sa.Column("intent_key", sa.Text(), primary_key=True),
    sa.Column("invocation_id", sa.Text(), nullable=False),
    sa.Column("step_key", sa.Text(), nullable=False),
    sa.Column("attempt", sa.Integer(), nullable=False),
    sa.Column("fence", sa.Integer(), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("payload_json", CanonicalJSON("intent payload", max_bytes=MAX_DB_HANDLE_BYTES), nullable=True),
    sa.Column("result_json", CanonicalJSON("intent result", max_bytes=MAX_DB_HANDLE_BYTES), nullable=True),
    sa.Column(
        "error_json",
        CanonicalJSON("intent error", max_bytes=MAX_DB_HANDLE_BYTES, container_type=dict),
        nullable=True,
    ),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

sdk_budgets = sa.Table(
    "sdk_budgets",
    metadata,
    sa.Column("scope_id", sa.Text(), primary_key=True),
    sa.Column("parent_scope_id", sa.Text(), nullable=True),
    sa.Column("root_run_id", sa.Text(), nullable=False),
    sa.Column("limits_json", CanonicalJSON("budget limits", container_type=dict), nullable=False),
    sa.Column("used_json", CanonicalJSON("budget used", container_type=dict), nullable=False),
    sa.Column("reserved_json", CanonicalJSON("budget reserved", container_type=dict), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

sdk_permissions = sa.Table(
    "sdk_permissions",
    metadata,
    sa.Column("agent", sa.Text(), primary_key=True),
    sa.Column("generation", sa.Integer(), nullable=False),
    sa.Column("denied", sa.Integer(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

sdk_permission_decisions = sa.Table(
    "sdk_permission_decisions",
    metadata,
    sa.Column("request_id", sa.Text(), primary_key=True),
    sa.Column("agent", sa.Text(), nullable=False),
    sa.Column("action", sa.Text(), nullable=False),
    sa.Column("reason", sa.Text(), nullable=True),
    sa.Column("content_json", CanonicalJSON("permission content", container_type=dict), nullable=False),
    sa.Column("receipt_json", CanonicalJSON("permission receipt", container_type=dict), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
)

sdk_sessions = sa.Table(
    "sdk_sessions",
    metadata,
    sa.Column("session_key", sa.Text(), primary_key=True),
    sa.Column("agent", sa.Text(), nullable=False),
    sa.Column("instance_key", sa.Text(), nullable=True),
    sa.Column("native_session_id", sa.Text(), nullable=False),
    sa.Column("config_epoch", sa.Text(), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("messages_json", CanonicalJSON("session messages", strict=False, container_type=list), nullable=False),
    sa.Column("metadata_json", CanonicalJSON("session metadata", strict=False, container_type=dict), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

sdk_knowledge = sa.Table(
    "sdk_knowledge",
    metadata,
    sa.Column("name", sa.Text(), nullable=False),
    sa.Column("version", sa.Integer(), nullable=False),
    sa.Column(
        "value_json",
        CanonicalJSON("knowledge value", max_bytes=256 * 1024, inclusive_limit=True, encode_none=True),
        nullable=False,
    ),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("name", "version"),
)

sdk_invocations = sa.Table(
    "sdk_invocations",
    metadata,
    sa.Column("invocation_id", sa.Text(), primary_key=True),
    sa.Column("request_id", sa.Text(), nullable=True, unique=True),
    sa.Column("application_key", sa.Text(), nullable=False, server_default=""),
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("agent", sa.Text(), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("parent_invocation_id", sa.Text(), nullable=True),
    sa.Column("session_id", sa.Text(), nullable=True),
    sa.Column("input_json", BoundedJSONText("invocation input", max_bytes=MAX_DB_HANDLE_BYTES), nullable=False),
    sa.Column("output_json", BoundedJSONText("invocation output", max_bytes=MAX_DB_HANDLE_BYTES), nullable=True),
    sa.Column(
        "artifacts_json",
        CanonicalJSON("invocation artifact handles", strict=False, max_bytes=MAX_DB_HANDLE_BYTES, container_type=dict),
        nullable=False,
    ),
    sa.Column("error_json", CanonicalJSON("invocation error", strict=False, container_type=dict), nullable=True),
    sa.Column("metadata_json", CanonicalJSON("invocation metadata", strict=False, container_type=dict), nullable=False),
    sa.Column("cancel_requested", sa.Integer(), nullable=False),
    sa.Column("deadline", sa.Float(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

run_cancel_targets = sa.Table(
    "run_cancel_targets", metadata,
    sa.Column("run_id", sa.Text(), primary_key=True),
    sa.Column("reopen_epoch", sa.BigInteger(), primary_key=True),
    sa.Column("invocation_id", sa.Text(), primary_key=True),
)

session_turns = sa.Table(
    "sdk_session_turns", metadata,
    sa.Column("session_id", sa.Text(), primary_key=True),
    sa.Column("owner", sa.Text()),
    sa.Column("generation", sa.BigInteger(), nullable=False, server_default="0"),
)

sdk_mailbox = sa.Table(
    "sdk_mailbox",
    metadata,
    sa.Column("msg_id", sa.Text(), primary_key=True),
    sa.Column("claim_token", sa.Text()),
    sa.Column("target_key", sa.Text(), nullable=False),
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("invocation_id", sa.Text(), nullable=False),
    sa.Column("payload_json", CanonicalJSON("mailbox payload", max_bytes=MAX_DB_HANDLE_BYTES, encode_none=True), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
)

state_trigger_outbox = sa.Table(
    "state_trigger_outbox",
    metadata,
    sa.Column("request_id", sa.Text(), primary_key=True),
    sa.Column("source_invocation_id", sa.Text(), nullable=False),
    sa.Column("source_run_id", sa.Text(), nullable=False),
    sa.Column("target_role", sa.Text(), nullable=False),
    sa.Column("session_key", sa.Text(), nullable=True),
    sa.Column("payload_json", BoundedJSONText("state trigger payload", max_bytes=MAX_DB_HANDLE_BYTES), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("target_invocation_id", sa.Text(), nullable=True),
    sa.Column("error_json", BoundedJSONText("state trigger error", max_bytes=MAX_DB_HANDLE_BYTES), nullable=True),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

wf_runs = sa.Table(
    "wf_runs",
    metadata,
    sa.Column("run_id", sa.Text(), primary_key=True),
    sa.Column("workflow_name", sa.Text(), nullable=False),
    sa.Column("status", sa.Text(), nullable=False),
    sa.Column(
        "request_json",
        CanonicalJSON("workflow request", max_bytes=MAX_DB_HANDLE_BYTES, oversize_error="contract", encode_none=True),
        nullable=True,
    ),
    sa.Column(
        "result_json",
        CanonicalJSON("workflow result", strict=False, max_bytes=MAX_DB_HANDLE_BYTES, oversize_error="contract"),
        nullable=True,
    ),
    sa.Column("error_json", CanonicalJSON("workflow error", strict=False, container_type=dict), nullable=True),
    sa.Column(
        "parked_report_json",
        CanonicalJSON("workflow parked_report", strict=False, container_type=dict),
        nullable=True,
    ),
    sa.Column("revision", sa.Integer(), nullable=False),
    sa.Column("driver_owner", sa.Text(), nullable=True),
    sa.Column("driver_epoch", sa.BigInteger(), nullable=False, server_default="0"),
    sa.Column("reopen_epoch", sa.BigInteger(), nullable=False, server_default="0"),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

wf_tickets = sa.Table(
    "wf_tickets",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("ticket_id", sa.Text(), nullable=False),
    sa.Column("scope_path", sa.Text(), nullable=False),
    sa.Column("role", sa.Text(), nullable=False),
    sa.Column("instance_key", sa.Text(), nullable=True),
    sa.Column("kind", sa.Text(), nullable=False),
    sa.Column("reworkable", sa.Integer(), nullable=False),
    sa.Column("owner_loop_key", sa.Text(), nullable=True),
    sa.Column("current_rev", sa.Integer(), nullable=False),
    sa.Column("settled_rev", sa.Integer(), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("input_digest", sa.Text(), nullable=False),
    sa.Column(
        "input_lineage_json",
        CanonicalJSON("ticket input_lineage", strict=False, container_type=list),
        nullable=False,
    ),
    sa.Column(
        "payload_json",
        CanonicalJSON(
            "ticket payload",
            strict=False,
            max_bytes=MAX_DB_HANDLE_BYTES,
            oversize_error="contract",
            container_type=dict,
        ),
        nullable=False,
    ),
    sa.Column(
        "rework_feedback_json",
        CanonicalJSON("ticket rework_feedback", strict=False, container_type=dict),
        nullable=True,
    ),
    sa.Column("last_session_id", sa.Text(), nullable=True),
    sa.Column("last_invocation_id", sa.Text(), nullable=True),
    sa.Column("last_head_sha", sa.Text(), nullable=True),
    sa.Column("error_json", CanonicalJSON("ticket error", strict=False, container_type=dict), nullable=True),
    sa.Column("updated_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("run_id", "ticket_id"),
)

wf_snapshots = sa.Table(
    "wf_snapshots",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("ticket_id", sa.Text(), nullable=False),
    sa.Column("rev", sa.Integer(), nullable=False),
    sa.Column("role", sa.Text(), nullable=False),
    sa.Column("instance_key", sa.Text(), nullable=True),
    sa.Column("input_digest", sa.Text(), nullable=False),
    sa.Column(
        "input_lineage_json",
        CanonicalJSON("snapshot input_lineage", strict=False, container_type=list),
        nullable=False,
    ),
    sa.Column(
        "data_json",
        CanonicalJSON(
            "snapshot data",
            strict=False,
            max_bytes=MAX_DB_HANDLE_BYTES,
            oversize_error="contract",
            encode_none=True,
        ),
        nullable=False,
    ),
    sa.Column(
        "artifacts_json",
        CanonicalJSON(
            "snapshot artifact handles",
            strict=False,
            max_bytes=MAX_DB_HANDLE_BYTES,
            oversize_error="contract",
            container_type=dict,
        ),
        nullable=False,
    ),
    sa.Column("git_commit_json", CanonicalJSON("snapshot git_commit", strict=False, container_type=dict), nullable=True),
    sa.Column("session_id", sa.Text(), nullable=True),
    sa.Column("invocation_id", sa.Text(), nullable=True),
    sa.Column("waived", sa.Integer(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("run_id", "ticket_id", "rev"),
)

wf_converge_loops = sa.Table(
    "wf_converge_loops",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("loop_key", sa.Text(), nullable=False),
    sa.Column("current_round", sa.Integer(), nullable=False),
    sa.Column("max_rounds", sa.Integer(), nullable=True),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("converged_round", sa.Integer(), nullable=True),
    sa.Column("input_digest", sa.Text(), nullable=True),
    sa.Column("stagnant_rounds", sa.Integer(), nullable=False),
    sa.Column("best_metric_json", CanonicalJSON("loop best_metric", strict=False), nullable=True),
    sa.Column(
        "target_rework_counts_json",
        CanonicalJSON("loop target_rework_counts", strict=False, container_type=dict),
        nullable=False,
    ),
    sa.Column("tripped_reason", sa.Text(), nullable=True),
    sa.Column(
        "blocker_report_json",
        CanonicalJSON("loop blocker_report", strict=False, container_type=dict),
        nullable=True,
    ),
    sa.PrimaryKeyConstraint("run_id", "loop_key"),
)

wf_decisions = sa.Table(
    "wf_decisions",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("decision_key", sa.Text(), nullable=False),
    sa.Column("source_kind", sa.Text(), nullable=False),
    sa.Column("loop_key", sa.Text(), nullable=True),
    sa.Column("round_num", sa.Integer(), nullable=True),
    sa.Column("reviewer_ticket_id", sa.Text(), nullable=False),
    sa.Column("action", sa.Text(), nullable=False),
    sa.Column("target_ticket_id", sa.Text(), nullable=True),
    sa.Column("instructions", sa.Text(), nullable=True),
    sa.Column("wait_key", sa.Text(), nullable=True),
    sa.Column(
        "waive_fallback_json",
        CanonicalJSON("decision waive_fallback", max_bytes=MAX_DB_HANDLE_BYTES, oversize_error="contract"),
        nullable=True,
    ),
    sa.Column(
        "report_json",
        CanonicalJSON("decision report", max_bytes=MAX_DB_HANDLE_BYTES, oversize_error="contract", container_type=dict),
        nullable=True,
    ),
    sa.Column("reason", sa.Text(), nullable=True),
    sa.Column("progress_metric_json", CanonicalJSON("decision progress_metric", strict=False), nullable=True),
    sa.Column(
        "data_json",
        CanonicalJSON("decision data", max_bytes=MAX_DB_HANDLE_BYTES, oversize_error="contract", container_type=dict),
        nullable=True,
    ),
    sa.Column(
        "allowed_targets_json",
        CanonicalJSON("decision allowed_targets", strict=False, container_type=list),
        nullable=False,
    ),
    sa.Column("applied", sa.Integer(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("run_id", "decision_key"),
)

wf_waits = sa.Table(
    "wf_waits",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("wait_key", sa.Text(), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column(
        "payload_json",
        CanonicalJSON("wait payload", strict=False, max_bytes=MAX_DB_HANDLE_BYTES, oversize_error="contract", encode_none=True),
        nullable=False,
    ),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("released_at", sa.Float(), nullable=True),
    sa.PrimaryKeyConstraint("run_id", "wait_key"),
)

wf_effect_claims = sa.Table(
    "wf_effect_claims", metadata,
    sa.Column("run_id", sa.Text(), primary_key=True),
    sa.Column("effect_key", sa.Text(), primary_key=True),
    sa.Column("owner", sa.Text(), nullable=False),
    sa.Column("error", sa.Text()),
)

wf_effects = sa.Table(
    "wf_effects",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("effect_key", sa.Text(), nullable=False),
    sa.Column("value_json", BoundedJSONText("effect value", max_bytes=MAX_DB_HANDLE_BYTES, oversize_error="contract"), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("run_id", "effect_key"),
)

wf_trace = sa.Table(
    "wf_trace",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("seq", sa.Integer(), nullable=False),
    sa.Column("event_type", sa.Text(), nullable=False),
    sa.Column("ticket_id", sa.Text(), nullable=True),
    sa.Column("rev", sa.Integer(), nullable=True),
    sa.Column("payload_json", CanonicalJSON("trace payload", strict=False, container_type=dict), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("run_id", "seq"),
)

__all__ = [
    "BoundedJSONText",
    "CanonicalJSON",
    "metadata",
    "sdk_budgets",
    "sdk_intents",
    "sdk_invocations",
    "sdk_knowledge",
    "sdk_kv_meta",
    "sdk_mailbox",
    "sdk_permission_decisions",
    "sdk_permissions",
    "sdk_sessions",
    "state_trigger_outbox",
    "validate_column_value",
    "wf_converge_loops",
    "wf_decisions",
    "wf_effects",
    "wf_runs",
    "wf_snapshots",
    "wf_tickets",
    "wf_trace",
    "wf_waits",
]
