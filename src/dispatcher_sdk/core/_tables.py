"""SQLAlchemy schema definitions for SDK control-plane and workflow triad tables."""

from __future__ import annotations

import sqlalchemy as sa

metadata = sa.MetaData()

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
    sa.Column("payload_json", sa.Text(), nullable=True),
    sa.Column("result_json", sa.Text(), nullable=True),
    sa.Column("error_json", sa.Text(), nullable=True),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

sdk_budgets = sa.Table(
    "sdk_budgets",
    metadata,
    sa.Column("scope_id", sa.Text(), primary_key=True),
    sa.Column("parent_scope_id", sa.Text(), nullable=True),
    sa.Column("root_run_id", sa.Text(), nullable=False),
    sa.Column("limits_json", sa.Text(), nullable=False),
    sa.Column("used_json", sa.Text(), nullable=False),
    sa.Column("reserved_json", sa.Text(), nullable=False),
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
    sa.Column("content_json", sa.Text(), nullable=False),
    sa.Column("receipt_json", sa.Text(), nullable=False),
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
    sa.Column("messages_json", sa.Text(), nullable=False),
    sa.Column("metadata_json", sa.Text(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

sdk_knowledge = sa.Table(
    "sdk_knowledge",
    metadata,
    sa.Column("name", sa.Text(), nullable=False),
    sa.Column("version", sa.Integer(), nullable=False),
    sa.Column("value_json", sa.Text(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("name", "version"),
)

sdk_invocations = sa.Table(
    "sdk_invocations",
    metadata,
    sa.Column("invocation_id", sa.Text(), primary_key=True),
    sa.Column("request_id", sa.Text(), nullable=True, unique=True),
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("agent", sa.Text(), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("parent_invocation_id", sa.Text(), nullable=True),
    sa.Column("session_id", sa.Text(), nullable=True),
    sa.Column("input_json", sa.Text(), nullable=False),
    sa.Column("output_json", sa.Text(), nullable=True),
    sa.Column("artifacts_json", sa.Text(), nullable=False),
    sa.Column("error_json", sa.Text(), nullable=True),
    sa.Column("metadata_json", sa.Text(), nullable=False),
    sa.Column("cancel_requested", sa.Integer(), nullable=False),
    sa.Column("deadline", sa.Float(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

sdk_mailbox = sa.Table(
    "sdk_mailbox",
    metadata,
    sa.Column("msg_id", sa.Text(), primary_key=True),
    sa.Column("target_key", sa.Text(), nullable=False),
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("invocation_id", sa.Text(), nullable=False),
    sa.Column("payload_json", sa.Text(), nullable=False),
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
    sa.Column("payload_json", sa.Text(), nullable=False),
    sa.Column("state", sa.Text(), nullable=False),
    sa.Column("target_invocation_id", sa.Text(), nullable=True),
    sa.Column("error_json", sa.Text(), nullable=True),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("updated_at", sa.Float(), nullable=False),
)

wf_runs = sa.Table(
    "wf_runs",
    metadata,
    sa.Column("run_id", sa.Text(), primary_key=True),
    sa.Column("workflow_name", sa.Text(), nullable=False),
    sa.Column("status", sa.Text(), nullable=False),
    sa.Column("request_json", sa.Text(), nullable=True),
    sa.Column("result_json", sa.Text(), nullable=True),
    sa.Column("error_json", sa.Text(), nullable=True),
    sa.Column("parked_report_json", sa.Text(), nullable=True),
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
    sa.Column("input_lineage_json", sa.Text(), nullable=False),
    sa.Column("payload_json", sa.Text(), nullable=False),
    sa.Column("rework_feedback_json", sa.Text(), nullable=True),
    sa.Column("last_session_id", sa.Text(), nullable=True),
    sa.Column("last_invocation_id", sa.Text(), nullable=True),
    sa.Column("last_head_sha", sa.Text(), nullable=True),
    sa.Column("error_json", sa.Text(), nullable=True),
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
    sa.Column("input_lineage_json", sa.Text(), nullable=False),
    sa.Column("data_json", sa.Text(), nullable=False),
    sa.Column("artifacts_json", sa.Text(), nullable=False),
    sa.Column("git_commit_json", sa.Text(), nullable=True),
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
    sa.Column("best_metric_json", sa.Text(), nullable=True),
    sa.Column("target_rework_counts_json", sa.Text(), nullable=False),
    sa.Column("tripped_reason", sa.Text(), nullable=True),
    sa.Column("blocker_report_json", sa.Text(), nullable=True),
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
    sa.Column("waive_fallback_json", sa.Text(), nullable=True),
    sa.Column("report_json", sa.Text(), nullable=True),
    sa.Column("reason", sa.Text(), nullable=True),
    sa.Column("progress_metric_json", sa.Text(), nullable=True),
    sa.Column("data_json", sa.Text(), nullable=True),
    sa.Column("allowed_targets_json", sa.Text(), nullable=False),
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
    sa.Column("payload_json", sa.Text(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.Column("released_at", sa.Float(), nullable=True),
    sa.PrimaryKeyConstraint("run_id", "wait_key"),
)

wf_effects = sa.Table(
    "wf_effects",
    metadata,
    sa.Column("run_id", sa.Text(), nullable=False),
    sa.Column("effect_key", sa.Text(), nullable=False),
    sa.Column("value_json", sa.Text(), nullable=False),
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
    sa.Column("payload_json", sa.Text(), nullable=False),
    sa.Column("created_at", sa.Float(), nullable=False),
    sa.PrimaryKeyConstraint("run_id", "seq"),
)

__all__ = [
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
    "wf_converge_loops",
    "wf_decisions",
    "wf_effects",
    "wf_runs",
    "wf_snapshots",
    "wf_tickets",
    "wf_trace",
    "wf_waits",
]
