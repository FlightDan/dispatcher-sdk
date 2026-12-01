"""Exact SQLite schema validation and post-bootstrap authorization."""

from __future__ import annotations

from functools import lru_cache
import re
import math
import sqlite3
from typing import Optional

from .errors import StorageIsolationError


KERNEL_STORAGE_SCHEMA_VERSION = 20


KERNEL_TABLES = frozenset(
    {
        "kernel_schema_meta",
        "kernel_budget_sample_receipts",
        "kernel_copied_legacy_witness",
        "kernel_completion_return_witness",
        "kernel_completion_delivery_authority",
        "kernel_completion_admissions",
        "kernel_completion_authority",
        "kernel_completion_intents",
        "kernel_clock",
        "kernel_lifecycle_retired",
        "kernel_lifecycle_metadata",
        "kernel_lifecycle_producers",
        "kernel_lifecycle_outbox",
        "kernel_run_controls",
        "kernel_managed_executions",
        "kernel_control_pause_receipts",
        "kernel_control_pause_pages",
        "kernel_run_authorities",
        "kernel_revision_installs",
        "kernel_legacy_imports",
        "kernel_legacy_import_pages",
        "kernel_legacy_pending_commands",
        "kernel_revision_content_pages",
        "kernel_resume_receipts",
        "kernel_activation_receipts",
        "kernel_initial_admission_bindings",
        "kernel_budget_policies",
        "kernel_budget_dependencies",
        "kernel_store_identity",
        "kernel_executions",
        "kernel_events",
        "kernel_result_outbox",
        "kernel_effects",
        "kernel_effect_events",
        "kernel_execution_limits",
        "kernel_supervision",
        "kernel_progress_keys",
        "kernel_budget_samples",
        "kernel_supervisor_obligations",
        "kernel_projection_declarations",
        "kernel_projection_receipts",
        "kernel_projection_requirements",
        "kernel_control_takeovers",
    }
)

KERNEL_INDEXES = frozenset(
    {
        "kernel_executions_idempotency",
        "kernel_executions_claim",
        "kernel_managed_executions_run",
        "kernel_events_identity",
        "kernel_events_execution_revision",
        "kernel_result_outbox_execution",
        "kernel_result_outbox_claim",
        "kernel_effect_events_identity",
    }
)


SCHEMA_SQL = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS kernel_schema_meta (
    component TEXT NOT NULL PRIMARY KEY CHECK (component = 'execution_kernel'),
    schema_version NOT NULL
        CHECK (typeof(schema_version) = 'integer' AND schema_version = 3)
);
INSERT OR IGNORE INTO kernel_schema_meta (component, schema_version)
    VALUES ('execution_kernel', 3);
CREATE TABLE IF NOT EXISTS kernel_clock (
    singleton INTEGER NOT NULL PRIMARY KEY CHECK (singleton = 1),
    watermark REAL NOT NULL CHECK (
        typeof(watermark) IN ('integer', 'real')
        AND watermark >= 0 AND watermark <= 1.7976931348623157e308
    ),
    event_sequence INTEGER NOT NULL CHECK (
        typeof(event_sequence) = 'integer' AND event_sequence >= 0
    )
);
INSERT OR IGNORE INTO kernel_clock (singleton, watermark, event_sequence)
    VALUES (1, 0, 0);
CREATE TABLE IF NOT EXISTS kernel_run_controls (
    run_id TEXT NOT NULL PRIMARY KEY CHECK (length(trim(run_id)) > 0),
    control_epoch INTEGER NOT NULL CHECK (
        typeof(control_epoch) = 'integer' AND control_epoch >= 0
    ),
    generation INTEGER NOT NULL CHECK (
        typeof(generation) = 'integer' AND generation >= 0
    ),
    state TEXT NOT NULL CHECK (state IN ('active', 'pausing', 'paused')),
    max_claims INTEGER NOT NULL CHECK (
        typeof(max_claims) = 'integer' AND max_claims >= 0
    ),
    claims_used INTEGER NOT NULL CHECK (
        typeof(claims_used) = 'integer' AND claims_used >= 0 AND claims_used <= max_claims
    ),
    deadline_at REAL NOT NULL CHECK (
        typeof(deadline_at) IN ('integer', 'real')
        AND deadline_at >= 0 AND deadline_at <= 1.7976931348623157e308
    )
);
CREATE TABLE IF NOT EXISTS kernel_managed_executions (
    execution_id TEXT NOT NULL PRIMARY KEY CHECK (
        length(trim(execution_id)) > 0 AND substr(execution_id, 1, 12) = 'sdk-managed:'
    ),
    run_id TEXT NOT NULL CHECK (length(trim(run_id)) > 0),
    generation INTEGER NOT NULL CHECK (
        typeof(generation) = 'integer' AND generation >= 0
    ),
    drain_allowed INTEGER NOT NULL CHECK (
        typeof(drain_allowed) = 'integer' AND drain_allowed IN (0, 1)
    ),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE INDEX IF NOT EXISTS kernel_managed_executions_run
    ON kernel_managed_executions(run_id, generation, drain_allowed, execution_id);
CREATE TABLE IF NOT EXISTS kernel_executions (
    execution_id TEXT NOT NULL PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    registry_revision TEXT NOT NULL,
    command_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'queued', 'leased', 'running', 'recovery_required',
        'succeeded', 'failed', 'timed_out', 'cancelled', 'dead'
    )),
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 0),
    redelivery_count INTEGER NOT NULL CHECK (
        typeof(redelivery_count) = 'integer' AND redelivery_count >= 0
    ),
    next_attempt_at REAL NOT NULL CHECK (
        typeof(next_attempt_at) IN ('integer', 'real')
        AND next_attempt_at >= 0 AND next_attempt_at <= 1.7976931348623157e308
    ),
    lease_id TEXT,
    lease_owner TEXT,
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 0),
    lease_expires_at REAL,
    started_at REAL,
    result_json TEXT,
    recovery_effect_id TEXT,
    recovery_target_state TEXT CHECK (
        recovery_target_state IS NULL
        OR recovery_target_state IN ('queued', 'cancelled')
    ),
    recovery_reason TEXT,
    revision INTEGER NOT NULL CHECK (typeof(revision) = 'integer' AND revision >= 1),
    created_at REAL NOT NULL CHECK (
        typeof(created_at) IN ('integer', 'real')
        AND created_at >= 0 AND created_at <= 1.7976931348623157e308
    ),
    updated_at REAL NOT NULL CHECK (
        typeof(updated_at) IN ('integer', 'real')
        AND updated_at >= created_at AND updated_at <= 1.7976931348623157e308
    ),
    CHECK (length(trim(execution_id)) > 0),
    CHECK (length(trim(idempotency_key)) > 0),
    CHECK (length(trim(registry_revision)) > 0),
    CHECK ((attempt = 0 AND fence = 0) OR (attempt >= 1 AND fence >= 1)),
    CHECK (
        (state IN ('leased', 'running') AND lease_id IS NOT NULL
            AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR
        (state NOT IN ('leased', 'running') AND lease_id IS NULL
            AND lease_owner IS NULL AND lease_expires_at IS NULL)
    ),
    CHECK (
        (state IN ('succeeded', 'failed', 'timed_out', 'cancelled', 'dead'))
        = (result_json IS NOT NULL)
    ),
    CHECK (
        (state = 'recovery_required')
        = (recovery_effect_id IS NOT NULL AND recovery_target_state IS NOT NULL)
    ),
    CHECK (
        (state = 'recovery_required' AND recovery_target_state = 'queued'
            AND recovery_reason IS NULL)
        OR
        (state = 'recovery_required' AND recovery_target_state = 'cancelled'
            AND recovery_reason IS NOT NULL AND length(trim(recovery_reason)) > 0)
        OR
        (state != 'recovery_required' AND recovery_target_state IS NULL
            AND recovery_reason IS NULL)
    ),
    CHECK (
        (state IN ('running', 'recovery_required', 'succeeded', 'failed',
            'timed_out', 'cancelled', 'dead') AND started_at IS NOT NULL)
        OR (state IN ('queued', 'leased') AND started_at IS NULL)
    )
);
CREATE UNIQUE INDEX IF NOT EXISTS kernel_executions_idempotency
    ON kernel_executions(idempotency_key);
CREATE INDEX IF NOT EXISTS kernel_executions_claim
    ON kernel_executions(state, registry_revision, next_attempt_at, created_at);
CREATE TABLE IF NOT EXISTS kernel_events (
    sequence INTEGER NOT NULL PRIMARY KEY CHECK (
        typeof(sequence) = 'integer' AND sequence >= 1
    ),
    event_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (typeof(revision) = 'integer' AND revision >= 1),
    event_type TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    data_json TEXT NOT NULL,
    created_at REAL NOT NULL CHECK (
        typeof(created_at) IN ('integer', 'real')
        AND created_at >= 0 AND created_at <= 1.7976931348623157e308
    ),
    CHECK (length(trim(event_id)) > 0),
    CHECK (length(trim(execution_id)) > 0),
    CHECK (length(trim(event_type)) > 0),
    CHECK (length(trim(to_state)) > 0)
);
CREATE UNIQUE INDEX IF NOT EXISTS kernel_events_identity
    ON kernel_events(event_id);
CREATE UNIQUE INDEX IF NOT EXISTS kernel_events_execution_revision
    ON kernel_events(execution_id, revision);
CREATE TABLE IF NOT EXISTS kernel_result_outbox (
    result_id TEXT NOT NULL PRIMARY KEY,
    execution_id TEXT NOT NULL,
    result_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'delivering', 'delivered', 'dead')),
    lease_id TEXT,
    lease_owner TEXT,
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 0),
    attempts INTEGER NOT NULL CHECK (typeof(attempts) = 'integer' AND attempts >= 0),
    max_attempts INTEGER NOT NULL CHECK (
        typeof(max_attempts) = 'integer' AND max_attempts >= 1
    ),
    lease_expires_at REAL,
    next_attempt_at REAL NOT NULL CHECK (
        typeof(next_attempt_at) IN ('integer', 'real')
        AND next_attempt_at >= 0 AND next_attempt_at <= 1.7976931348623157e308
    ),
    last_error_json TEXT,
    revision INTEGER NOT NULL CHECK (typeof(revision) = 'integer' AND revision >= 1),
    created_at REAL NOT NULL CHECK (
        typeof(created_at) IN ('integer', 'real')
        AND created_at >= 0 AND created_at <= 1.7976931348623157e308
    ),
    updated_at REAL NOT NULL CHECK (
        typeof(updated_at) IN ('integer', 'real')
        AND updated_at >= created_at AND updated_at <= 1.7976931348623157e308
    ),
    CHECK (attempts <= max_attempts),
    CHECK (
        state != 'delivering'
        OR (lease_id IS NOT NULL AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)
    )
);
CREATE UNIQUE INDEX IF NOT EXISTS kernel_result_outbox_execution
    ON kernel_result_outbox(execution_id);
CREATE INDEX IF NOT EXISTS kernel_result_outbox_claim
    ON kernel_result_outbox(state, next_attempt_at, created_at);
CREATE TABLE IF NOT EXISTS kernel_effects (
    effect_id TEXT NOT NULL PRIMARY KEY,
    execution_id TEXT NOT NULL,
    name TEXT NOT NULL,
    request_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'prepared', 'performing', 'committed', 'indeterminate', 'not_applied'
    )),
    response_json TEXT,
    lease_id TEXT NOT NULL,
    claim_id TEXT,
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 1),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 1),
    prepared_at REAL NOT NULL CHECK (
        typeof(prepared_at) IN ('integer', 'real')
        AND prepared_at >= 0 AND prepared_at <= 1.7976931348623157e308
    ),
    committed_at REAL,
    indeterminate_at REAL,
    recovery_id TEXT,
    recovery_decision TEXT CHECK (
        recovery_decision IS NULL OR recovery_decision IN ('applied', 'not_applied')
    ),
    resolved_at REAL,
    revision INTEGER NOT NULL CHECK (typeof(revision) = 'integer' AND revision >= 1),
    CHECK (length(trim(effect_id)) > 0),
    CHECK (length(trim(execution_id)) > 0),
    CHECK (length(trim(name)) > 0),
    CHECK (state != 'performing' OR claim_id IS NOT NULL),
    CHECK (state NOT IN ('prepared', 'not_applied') OR claim_id IS NULL),
    CHECK (state NOT IN ('prepared', 'performing') OR response_json IS NULL),
    CHECK (state != 'indeterminate' OR indeterminate_at IS NOT NULL),
    CHECK (state != 'committed' OR committed_at IS NOT NULL),
    CHECK (
        (recovery_id IS NULL AND recovery_decision IS NULL AND resolved_at IS NULL)
        OR (recovery_id IS NOT NULL AND recovery_decision IS NOT NULL AND resolved_at IS NOT NULL)
    )
);
CREATE TABLE IF NOT EXISTS kernel_effect_events (
    event_id TEXT NOT NULL PRIMARY KEY,
    effect_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (typeof(revision) = 'integer' AND revision >= 1),
    event_type TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    data_json TEXT NOT NULL,
    created_at REAL NOT NULL CHECK (
        typeof(created_at) IN ('integer', 'real')
        AND created_at >= 0 AND created_at <= 1.7976931348623157e308
    )
);
CREATE UNIQUE INDEX IF NOT EXISTS kernel_effect_events_identity
    ON kernel_effect_events(effect_id, revision);
COMMIT;
"""

# The former layout stays available only to explicit copy upgrades. New writers
# reject that marker rather than installing control tables on an ordinary open.
KERNEL_SCHEMA_V3 = SCHEMA_SQL
SUPERVISION_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS kernel_execution_limits (
    execution_id TEXT NOT NULL PRIMARY KEY,
    envelope_json TEXT NOT NULL,
    parent_execution_id TEXT,
    parent_attempt INTEGER,
    parent_fence INTEGER,
    depth INTEGER NOT NULL DEFAULT 0 CHECK (depth >= 0),
    entry_state TEXT NOT NULL DEFAULT 'unentered' CHECK (entry_state IN ('unentered','pending','confirmed')),
    entry_attempt INTEGER,
    entry_fence INTEGER,
    CHECK ((entry_state='unentered' AND entry_attempt IS NULL AND entry_fence IS NULL)
        OR (entry_state IN ('pending','confirmed') AND entry_attempt >= 1 AND entry_fence >= 1)),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
CREATE TABLE IF NOT EXISTS kernel_supervision (
    execution_id TEXT NOT NULL PRIMARY KEY,
    attempt INTEGER NOT NULL CHECK (attempt >= 0),
    fence INTEGER NOT NULL CHECK (fence >= 0),
    progress_revision INTEGER NOT NULL DEFAULT 0 CHECK (progress_revision >= 0),
    progress_at REAL,
    episode_id TEXT,
    policy_version TEXT,
    episode_progress_revision INTEGER,
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
CREATE TABLE IF NOT EXISTS kernel_progress_keys (
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt >= 1),
    event_id TEXT NOT NULL CHECK (length(event_id) > 0),
    progress_revision INTEGER NOT NULL CHECK (progress_revision >= 1),
    PRIMARY KEY (execution_id, attempt, event_id),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
"""
SCHEMA_SQL = (KERNEL_SCHEMA_V3
              .replace("schema_version = 3", "schema_version = 4", 1)
              .replace("VALUES ('execution_kernel', 3)", "VALUES ('execution_kernel', 4)", 1)
              .replace("COMMIT;", SUPERVISION_SCHEMA_SQL + "COMMIT;", 1))
KERNEL_SCHEMA_V4 = SCHEMA_SQL
BUDGET_SAMPLE_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS kernel_budget_samples (
    token TEXT NOT NULL PRIMARY KEY CHECK (length(token) > 0),
    execution_id TEXT NOT NULL,
    reason TEXT NOT NULL CHECK (reason IN ('sampling','legacy_unprotected')),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
CREATE INDEX IF NOT EXISTS kernel_budget_samples_execution
    ON kernel_budget_samples(execution_id, token);
"""
KERNEL_INDEXES = KERNEL_INDEXES | {"kernel_budget_samples_execution"}
KERNEL_INDEXES = KERNEL_INDEXES | {"kernel_effects_execution_state", "kernel_pause_membership_order"}
SCHEMA_SQL = (KERNEL_SCHEMA_V4
              .replace("schema_version = 4", "schema_version = 5", 1)
              .replace("VALUES ('execution_kernel', 4)", "VALUES ('execution_kernel', 5)", 1)
              .replace("COMMIT;", BUDGET_SAMPLE_SCHEMA_SQL + "COMMIT;", 1))
KERNEL_SCHEMA_V5 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V5
              .replace("schema_version = 5", "schema_version = 6", 1)
              .replace("VALUES ('execution_kernel', 5)", "VALUES ('execution_kernel', 6)", 1)
              .replace("length(trim(execution_id)) > 0 AND substr(execution_id, 1, 12) = 'sdk-managed:'",
                       "length(trim(execution_id)) > 0", 1))
KERNEL_SCHEMA_V6 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V6
              .replace("schema_version = 6", "schema_version = 7", 1)
              .replace("VALUES ('execution_kernel', 6)", "VALUES ('execution_kernel', 7)", 1)
              .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_store_identity (
    singleton INTEGER NOT NULL PRIMARY KEY CHECK (singleton = 1),
    store_id TEXT NOT NULL CHECK (length(trim(store_id)) > 0)
);
INSERT OR IGNORE INTO kernel_store_identity VALUES (1, lower(hex(randomblob(16))));
CREATE TABLE IF NOT EXISTS kernel_control_pause_receipts (
    operation_id TEXT NOT NULL PRIMARY KEY CHECK (length(trim(operation_id)) > 0),
    run_id TEXT NOT NULL CHECK (length(trim(run_id)) > 0),
    expected_epoch INTEGER NOT NULL CHECK (typeof(expected_epoch) = 'integer' AND expected_epoch >= 0),
    generation INTEGER NOT NULL CHECK (typeof(generation) = 'integer' AND generation >= 0),
    receipt_json TEXT NOT NULL CHECK (length(receipt_json) > 0),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
COMMIT;""", 1))
KERNEL_SCHEMA_V7 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V7
              .replace("schema_version = 7", "schema_version = 8", 1)
              .replace("VALUES ('execution_kernel', 7)", "VALUES ('execution_kernel', 8)", 1)
              .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_control_pause_pages (
    operation_id TEXT NOT NULL,
    round_id INTEGER NOT NULL CHECK (typeof(round_id) = 'integer' AND round_id >= 0),
    page_seq INTEGER NOT NULL CHECK (typeof(page_seq) = 'integer' AND page_seq >= 0),
    page_json TEXT NOT NULL CHECK (length(page_json) > 0),
    PRIMARY KEY (operation_id, round_id, page_seq),
    FOREIGN KEY (operation_id) REFERENCES kernel_control_pause_receipts(operation_id)
);
CREATE TABLE IF NOT EXISTS kernel_run_authorities (
    run_id TEXT NOT NULL PRIMARY KEY,
    generation INTEGER NOT NULL CHECK (typeof(generation) = 'integer' AND generation >= 0),
    control_epoch INTEGER NOT NULL CHECK (typeof(control_epoch) = 'integer' AND control_epoch >= 0),
    principal TEXT NOT NULL CHECK (length(trim(principal)) > 0),
    expires_at REAL NOT NULL CHECK (typeof(expires_at) IN ('integer','real') AND expires_at >= 0),
    revoked_at REAL,
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE TABLE IF NOT EXISTS kernel_revision_installs (
    decision_id TEXT NOT NULL PRIMARY KEY CHECK (length(trim(decision_id)) > 0),
    run_id TEXT NOT NULL,
    barrier_operation_id TEXT NOT NULL UNIQUE,
    receipt_json TEXT NOT NULL CHECK (length(receipt_json) > 0),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE TABLE IF NOT EXISTS kernel_legacy_imports (
    operation_id TEXT NOT NULL PRIMARY KEY CHECK (length(trim(operation_id)) > 0),
    run_id TEXT NOT NULL UNIQUE,
    receipt_json TEXT NOT NULL CHECK (length(receipt_json) > 0),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE TABLE IF NOT EXISTS kernel_legacy_import_pages (
    operation_id TEXT NOT NULL,
    page_seq INTEGER NOT NULL CHECK (typeof(page_seq) = 'integer' AND page_seq >= 0),
    receipt_json TEXT NOT NULL CHECK (length(receipt_json) > 0),
    PRIMARY KEY (operation_id, page_seq),
    FOREIGN KEY (operation_id) REFERENCES kernel_legacy_imports(operation_id)
);
CREATE TABLE IF NOT EXISTS kernel_legacy_pending_commands (
    execution_id TEXT NOT NULL PRIMARY KEY,
    command_json TEXT NOT NULL CHECK (length(command_json) > 0),
    FOREIGN KEY (execution_id) REFERENCES kernel_managed_executions(execution_id)
);
CREATE TABLE IF NOT EXISTS kernel_revision_content_pages (
    operation_id TEXT NOT NULL,
    content_kind TEXT NOT NULL,
    page_seq INTEGER NOT NULL CHECK (typeof(page_seq) = 'integer' AND page_seq >= 0),
    receipt_json TEXT NOT NULL CHECK (length(receipt_json) > 0),
    PRIMARY KEY (operation_id, content_kind, page_seq)
);
CREATE TABLE IF NOT EXISTS kernel_resume_receipts (
    operation_id TEXT NOT NULL PRIMARY KEY,
    run_id TEXT NOT NULL,
    barrier_operation_id TEXT NOT NULL,
    completion_operation_id TEXT NOT NULL,
    receipt_json TEXT NOT NULL CHECK (length(receipt_json) > 0),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE TABLE IF NOT EXISTS kernel_activation_receipts (
    operation_id TEXT NOT NULL PRIMARY KEY,
    run_id TEXT NOT NULL,
    receipt_json TEXT NOT NULL CHECK (length(receipt_json) > 0),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE TABLE IF NOT EXISTS kernel_initial_admission_bindings (
    run_id TEXT NOT NULL PRIMARY KEY,
    binding_json TEXT NOT NULL CHECK (length(binding_json) > 0),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE TABLE IF NOT EXISTS kernel_budget_policies (
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    policy_json TEXT NOT NULL CHECK (length(policy_json) > 0),
    PRIMARY KEY (run_id, generation),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE TABLE IF NOT EXISTS kernel_budget_dependencies (
    execution_id TEXT NOT NULL PRIMARY KEY,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    declaration_json TEXT NOT NULL CHECK (length(declaration_json) > 0),
    FOREIGN KEY (run_id) REFERENCES kernel_run_controls(run_id)
);
CREATE INDEX IF NOT EXISTS kernel_effects_execution_state
    ON kernel_effects(execution_id, state, effect_id);
CREATE INDEX IF NOT EXISTS kernel_pause_membership_order
    ON kernel_managed_executions(run_id, execution_id);
COMMIT;""", 1))

KERNEL_SCHEMA_V8 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V8
              .replace("schema_version = 8", "schema_version = 9", 1)
              .replace("VALUES ('execution_kernel', 8)", "VALUES ('execution_kernel', 9)", 1)
              .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_supervisor_obligations (
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 0),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 0),
    registered_at REAL NOT NULL,
    resolution_json TEXT,
    PRIMARY KEY (execution_id, attempt, fence),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
COMMIT;""", 1))

KERNEL_SCHEMA_V9 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V9
              .replace("schema_version = 9", "schema_version = 10", 1)
              .replace("VALUES ('execution_kernel', 9)", "VALUES ('execution_kernel', 10)", 1)
              .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_projection_declarations (
    execution_id TEXT NOT NULL PRIMARY KEY,
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    declaration_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS kernel_projection_requirements (
    run_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    decision_id TEXT NOT NULL,
    requirements_json TEXT NOT NULL,
    PRIMARY KEY (run_id, generation)
);
CREATE TABLE IF NOT EXISTS kernel_projection_receipts (
    decision_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    PRIMARY KEY (decision_id, participant_id, scope_id)
);
CREATE TABLE IF NOT EXISTS kernel_control_takeovers (
    run_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    new_fence INTEGER NOT NULL,
    takeover_id TEXT NOT NULL UNIQUE,
    claim_json TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    PRIMARY KEY (run_id, new_fence),
    UNIQUE (operation_id, new_fence)
);
COMMIT;""", 1))


KERNEL_SCHEMA_V10 = SCHEMA_SQL
KERNEL_INDEXES = KERNEL_INDEXES | {"kernel_lifecycle_producer_execution", "kernel_lifecycle_pending"}
SCHEMA_SQL = (KERNEL_SCHEMA_V10
    .replace("schema_version = 10", "schema_version = 11", 1)
    .replace("VALUES ('execution_kernel', 10)", "VALUES ('execution_kernel', 11)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_lifecycle_producers (
    token TEXT NOT NULL PRIMARY KEY,
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt >= 0),
    fence INTEGER NOT NULL CHECK (fence >= 0),
    slots INTEGER NOT NULL CHECK (slots >= 0),
    state TEXT NOT NULL CHECK (state IN ('open','closed')),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
CREATE TABLE IF NOT EXISTS kernel_lifecycle_outbox (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    token TEXT NOT NULL,
    event_id TEXT NOT NULL UNIQUE,
    phase TEXT NOT NULL,
    payload_json TEXT,
    delivered INTEGER NOT NULL CHECK (delivered IN (0,1)),
    CHECK (delivered=1 OR payload_json IS NOT NULL),
    FOREIGN KEY (token) REFERENCES kernel_lifecycle_producers(token)
);
CREATE INDEX IF NOT EXISTS kernel_lifecycle_producer_execution ON kernel_lifecycle_producers(execution_id,state,token);
CREATE INDEX IF NOT EXISTS kernel_lifecycle_pending ON kernel_lifecycle_outbox(token,delivered,sequence);
COMMIT;""", 1))


KERNEL_SCHEMA_V11 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V11
    .replace("schema_version = 11", "schema_version = 12", 1)
    .replace("VALUES ('execution_kernel', 11)", "VALUES ('execution_kernel', 12)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_lifecycle_metadata (
    singleton INTEGER NOT NULL PRIMARY KEY CHECK (singleton = 1),
    legacy_max_sequence INTEGER NOT NULL CHECK (legacy_max_sequence >= 0)
);
INSERT OR IGNORE INTO kernel_lifecycle_metadata VALUES (1, 0);
CREATE TABLE IF NOT EXISTS kernel_lifecycle_retired (
    execution_id TEXT NOT NULL PRIMARY KEY,
    attempt INTEGER NOT NULL CHECK (attempt >= 0),
    fence INTEGER NOT NULL CHECK (fence >= 0),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
COMMIT;""", 1))


KERNEL_SCHEMA_V12 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V12
    .replace("schema_version = 12", "schema_version = 13", 1)
    .replace("VALUES ('execution_kernel', 12)", "VALUES ('execution_kernel', 13)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_completion_authority (
    execution_id TEXT NOT NULL CHECK (length(trim(execution_id)) > 0),
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 1),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 1),
    lease_json TEXT NOT NULL,
    fact_json TEXT NOT NULL,
    decision_json TEXT,
    budget_json TEXT NOT NULL,
    clock_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('unknown','authorized')),
    created_at REAL NOT NULL CHECK (typeof(created_at) IN ('integer','real') AND created_at >= 0 AND created_at <= 1.7976931348623157e308),
    PRIMARY KEY (execution_id, attempt, fence),
    CHECK ((state = 'unknown' AND decision_json IS NULL) OR (state = 'authorized' AND decision_json IS NOT NULL)),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
COMMIT;""", 1))


KERNEL_SCHEMA_V13 = SCHEMA_SQL
SCHEMA_SQL = (KERNEL_SCHEMA_V13
    .replace("schema_version = 13", "schema_version = 14", 1)
    .replace("VALUES ('execution_kernel', 13)", "VALUES ('execution_kernel', 14)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_completion_intents (
    intent_id TEXT NOT NULL PRIMARY KEY,
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 1),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 1),
    lease_json TEXT NOT NULL,
    kernel_store_id TEXT NOT NULL,
    runtime_source_id TEXT NOT NULL,
    journal_path TEXT NOT NULL,
    journal_incarnation_id TEXT NOT NULL,
    UNIQUE (execution_id, attempt, fence)
);
COMMIT;""", 1))


KERNEL_SCHEMA_V14 = SCHEMA_SQL
ADMISSION_TRIGGERS = {
    'kernel_events_no_replace': """CREATE TRIGGER kernel_events_no_replace BEFORE INSERT ON kernel_events WHEN EXISTS (SELECT 1 FROM kernel_events WHERE sequence=NEW.sequence OR event_id=NEW.event_id OR (execution_id=NEW.execution_id AND revision=NEW.revision)) BEGIN SELECT RAISE(ABORT,'kernel event is immutable'); END""",
    'kernel_completion_admissions_no_replace': """CREATE TRIGGER kernel_completion_admissions_no_replace BEFORE INSERT ON kernel_completion_admissions WHEN EXISTS (SELECT 1 FROM kernel_completion_admissions WHERE execution_id=NEW.execution_id AND attempt=NEW.attempt AND fence=NEW.fence) BEGIN SELECT RAISE(ABORT,'completion admission is immutable'); END""",
    'kernel_completion_intents_no_replace': """CREATE TRIGGER kernel_completion_intents_no_replace BEFORE INSERT ON kernel_completion_intents WHEN EXISTS (SELECT 1 FROM kernel_completion_intents WHERE intent_id=NEW.intent_id OR (execution_id=NEW.execution_id AND attempt=NEW.attempt AND fence=NEW.fence)) BEGIN SELECT RAISE(ABORT,'completion intent is immutable'); END""",
}
SCHEMA_SQL = (KERNEL_SCHEMA_V14
    .replace("schema_version = 14", "schema_version = 15", 1)
    .replace("VALUES ('execution_kernel', 14)", "VALUES ('execution_kernel', 15)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_completion_admissions (
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 1),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 1),
    protocol_version INTEGER NOT NULL CHECK (typeof(protocol_version) = 'integer' AND protocol_version = 1),
    lease_json TEXT NOT NULL,
    PRIMARY KEY (execution_id, attempt, fence)
);
COMMIT;""", 1))
SCHEMA_SQL = SCHEMA_SQL.replace('COMMIT;', ';\n'.join(ADMISSION_TRIGGERS.values()) + ';\nCOMMIT;', 1)
KERNEL_SCHEMA_V15 = SCHEMA_SQL
DELIVERY_AUTHORITY_TRIGGER = """CREATE TRIGGER kernel_completion_delivery_authority_no_replace BEFORE INSERT ON kernel_completion_delivery_authority WHEN EXISTS (SELECT 1 FROM kernel_completion_delivery_authority WHERE intent_id=NEW.intent_id OR (execution_id=NEW.execution_id AND attempt=NEW.attempt AND fence=NEW.fence)) BEGIN SELECT RAISE(ABORT,'completion delivery authority is immutable'); END"""
SCHEMA_SQL = (KERNEL_SCHEMA_V15
    .replace("schema_version = 15", "schema_version = 16", 1)
    .replace("VALUES ('execution_kernel', 15)", "VALUES ('execution_kernel', 16)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_completion_delivery_authority (
    intent_id TEXT NOT NULL PRIMARY KEY,
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 1),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 1),
    protocol_version INTEGER NOT NULL CHECK (typeof(protocol_version) = 'integer' AND protocol_version = 1),
    registration_json TEXT NOT NULL,
    return_json TEXT NOT NULL,
    decision_json TEXT NOT NULL,
    decision_budget_json TEXT NOT NULL,
    decision_clock_json TEXT NOT NULL,
    UNIQUE(execution_id, attempt, fence)
);
""" + DELIVERY_AUTHORITY_TRIGGER + ";\nCOMMIT;", 1))
KERNEL_SCHEMA_V16 = SCHEMA_SQL
RETURN_WITNESS_TRIGGER = """CREATE TRIGGER kernel_completion_return_witness_no_replace BEFORE INSERT ON kernel_completion_return_witness WHEN EXISTS (SELECT 1 FROM kernel_completion_return_witness WHERE intent_id=NEW.intent_id OR (execution_id=NEW.execution_id AND attempt=NEW.attempt AND fence=NEW.fence)) BEGIN SELECT RAISE(ABORT,'completion return witness is immutable'); END"""
SCHEMA_SQL = (KERNEL_SCHEMA_V16
    .replace("schema_version = 16", "schema_version = 17", 1)
    .replace("VALUES ('execution_kernel', 16)", "VALUES ('execution_kernel', 17)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_completion_return_witness (
    intent_id TEXT NOT NULL PRIMARY KEY,
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 1),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 1),
    protocol_version INTEGER NOT NULL CHECK (typeof(protocol_version) = 'integer' AND protocol_version = 1),
    lease_json TEXT NOT NULL,
    return_json TEXT NOT NULL,
    UNIQUE(execution_id, attempt, fence)
);
""" + RETURN_WITNESS_TRIGGER + ";\nCOMMIT;", 1))

KERNEL_SCHEMA_V17 = SCHEMA_SQL
COPIED_LEGACY_TRIGGER = """CREATE TRIGGER kernel_copied_legacy_witness_no_replace BEFORE INSERT ON kernel_copied_legacy_witness WHEN EXISTS (SELECT 1 FROM kernel_copied_legacy_witness WHERE execution_id=NEW.execution_id AND attempt=NEW.attempt AND fence=NEW.fence) BEGIN SELECT RAISE(ABORT,'copied legacy witness is immutable'); END"""
SCHEMA_SQL = (KERNEL_SCHEMA_V17
    .replace("schema_version = 17", "schema_version = 18", 1)
    .replace("VALUES ('execution_kernel', 17)", "VALUES ('execution_kernel', 18)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_copied_legacy_witness (
    execution_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (typeof(attempt) = 'integer' AND attempt >= 1),
    fence INTEGER NOT NULL CHECK (typeof(fence) = 'integer' AND fence >= 1),
    protocol_version INTEGER NOT NULL CHECK (typeof(protocol_version) = 'integer' AND protocol_version = 1),
    store_id TEXT NOT NULL,
    lease_json TEXT NOT NULL,
    result_json TEXT NOT NULL,
    budget_json TEXT NOT NULL,
    decision_json TEXT NOT NULL,
    PRIMARY KEY(execution_id, attempt, fence)
);
""" + COPIED_LEGACY_TRIGGER + ";\nCOMMIT;", 1))

KERNEL_SCHEMA_V18 = SCHEMA_SQL
BUDGET_SAMPLE_RECEIPT_TRIGGER = """CREATE TRIGGER kernel_budget_sample_receipts_no_replace BEFORE INSERT ON kernel_budget_sample_receipts WHEN EXISTS (SELECT 1 FROM kernel_budget_sample_receipts WHERE token=NEW.token) BEGIN SELECT RAISE(ABORT,'budget sample receipt is immutable'); END"""
SCHEMA_SQL = (KERNEL_SCHEMA_V18
    .replace("schema_version = 18", "schema_version = 19", 1)
    .replace("VALUES ('execution_kernel', 18)", "VALUES ('execution_kernel', 19)", 1)
    .replace("COMMIT;", """CREATE TABLE IF NOT EXISTS kernel_budget_sample_receipts (
    token TEXT NOT NULL PRIMARY KEY CHECK (length(trim(token)) > 0),
    execution_id TEXT NOT NULL,
    kernel_store_id TEXT NOT NULL CHECK (length(trim(kernel_store_id)) > 0),
    input_json TEXT NOT NULL CHECK (typeof(input_json) = 'text' AND length(CAST(input_json AS BLOB)) <= 262144),
    output_json TEXT NOT NULL CHECK (typeof(output_json) = 'text' AND length(CAST(output_json AS BLOB)) <= 262144),
    FOREIGN KEY (execution_id) REFERENCES kernel_executions(execution_id)
);
""" + BUDGET_SAMPLE_RECEIPT_TRIGGER + ";\nCOMMIT;", 1))


KERNEL_SCHEMA_V19 = SCHEMA_SQL
KERNEL_V20_INDEXES = frozenset(
    {
        "kernel_budget_sample_receipts_execution",
        "kernel_control_pause_receipts_run",
        "kernel_revision_installs_run",
        "kernel_resume_receipts_run",
        "kernel_activation_receipts_run",
        "kernel_budget_dependencies_run",
        "kernel_projection_declarations_run",
        "kernel_effect_events_execution",
    }
)
KERNEL_INDEXES = KERNEL_INDEXES | KERNEL_V20_INDEXES
KERNEL_V20_INDEX_SQL = """CREATE INDEX IF NOT EXISTS kernel_budget_sample_receipts_execution
    ON kernel_budget_sample_receipts(execution_id);
CREATE INDEX IF NOT EXISTS kernel_control_pause_receipts_run
    ON kernel_control_pause_receipts(run_id);
CREATE INDEX IF NOT EXISTS kernel_revision_installs_run
    ON kernel_revision_installs(run_id);
CREATE INDEX IF NOT EXISTS kernel_resume_receipts_run
    ON kernel_resume_receipts(run_id);
CREATE INDEX IF NOT EXISTS kernel_activation_receipts_run
    ON kernel_activation_receipts(run_id);
CREATE INDEX IF NOT EXISTS kernel_budget_dependencies_run
    ON kernel_budget_dependencies(run_id);
CREATE INDEX IF NOT EXISTS kernel_projection_declarations_run
    ON kernel_projection_declarations(run_id, generation);
CREATE INDEX IF NOT EXISTS kernel_effect_events_execution
    ON kernel_effect_events(execution_id);
"""
SCHEMA_SQL = (
    KERNEL_SCHEMA_V19
    .replace("schema_version = 19", "schema_version = 20", 1)
    .replace("VALUES ('execution_kernel', 19)", "VALUES ('execution_kernel', 20)", 1)
    .replace("COMMIT;", KERNEL_V20_INDEX_SQL + "COMMIT;", 1)
)


def _schema_v2_from_v3() -> str:
    """Build the exact supported v2 layout from the unchanged v2 objects.

    Kernel v3 only adds two tables and their index, and changes the schema
    marker constraint/value. Keeping the old DDL derivation here makes the
    explicit copy-upgrade validator compare against the former exact layout
    without duplicating the much larger execution/effect schema text.
    """

    removed_prefixes = (
        "CREATE TABLE IF NOT EXISTS kernel_run_controls",
        "CREATE TABLE IF NOT EXISTS kernel_managed_executions",
        "CREATE INDEX IF NOT EXISTS kernel_managed_executions_run",
    )
    statements: list[str] = []
    for raw in KERNEL_SCHEMA_V3.split(";"):
        statement = raw.strip()
        if not statement:
            continue
        if statement.startswith(removed_prefixes):
            continue
        if statement.startswith("CREATE TABLE IF NOT EXISTS kernel_schema_meta"):
            statement = statement.replace("schema_version = 3", "schema_version = 2", 1)
        elif statement.startswith("INSERT OR IGNORE INTO kernel_schema_meta"):
            statement = statement.replace(
                "VALUES ('execution_kernel', 3)",
                "VALUES ('execution_kernel', 2)",
                1,
            )
        statements.append(statement)
    if not any("schema_version = 2" in statement for statement in statements):
        raise RuntimeError("internal Kernel v2 schema derivation failed")
    return ";\n".join(statements) + ";"


# Used only by explicit copy migration. Opening a v2 Kernel store in a v3
# writer remains a hard error; this reference never runs during normal open.
KERNEL_SCHEMA_V2 = _schema_v2_from_v3()


EXPECTED_COLUMNS = {
    "kernel_budget_sample_receipts": (("token", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0), ("kernel_store_id", "TEXT", 1, 0), ("input_json", "TEXT", 1, 0), ("output_json", "TEXT", 1, 0)),
    "kernel_copied_legacy_witness": (("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2), ("fence", "INTEGER", 1, 3), ("protocol_version", "INTEGER", 1, 0), ("store_id", "TEXT", 1, 0), ("lease_json", "TEXT", 1, 0), ("result_json", "TEXT", 1, 0), ("budget_json", "TEXT", 1, 0), ("decision_json", "TEXT", 1, 0)),
    "kernel_completion_return_witness": (("intent_id", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0), ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0), ("protocol_version", "INTEGER", 1, 0), ("lease_json", "TEXT", 1, 0), ("return_json", "TEXT", 1, 0)),
    "kernel_completion_delivery_authority": (("intent_id", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0), ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0), ("protocol_version", "INTEGER", 1, 0), ("registration_json", "TEXT", 1, 0), ("return_json", "TEXT", 1, 0), ("decision_json", "TEXT", 1, 0), ("decision_budget_json", "TEXT", 1, 0), ("decision_clock_json", "TEXT", 1, 0)),
    "kernel_completion_admissions": (("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2), ("fence", "INTEGER", 1, 3), ("protocol_version", "INTEGER", 1, 0), ("lease_json", "TEXT", 1, 0)),
    "kernel_completion_intents": (("intent_id", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0), ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0), ("lease_json", "TEXT", 1, 0), ("kernel_store_id", "TEXT", 1, 0), ("runtime_source_id", "TEXT", 1, 0), ("journal_path", "TEXT", 1, 0), ("journal_incarnation_id", "TEXT", 1, 0)),
    "kernel_completion_authority": (("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2), ("fence", "INTEGER", 1, 3), ("lease_json", "TEXT", 1, 0), ("fact_json", "TEXT", 1, 0), ("decision_json", "TEXT", 0, 0), ("budget_json", "TEXT", 1, 0), ("clock_json", "TEXT", 1, 0), ("state", "TEXT", 1, 0), ("created_at", "REAL", 1, 0)),
    "kernel_lifecycle_metadata": (("singleton", "INTEGER", 1, 1), ("legacy_max_sequence", "INTEGER", 1, 0)),
    "kernel_lifecycle_retired": (("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0)),
    "kernel_lifecycle_producers": (("token", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0), ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0), ("slots", "INTEGER", 1, 0), ("state", "TEXT", 1, 0)),
    "kernel_lifecycle_outbox": (("sequence", "INTEGER", 0, 1), ("token", "TEXT", 1, 0), ("event_id", "TEXT", 1, 0), ("phase", "TEXT", 1, 0), ("payload_json", "TEXT", 0, 0), ("delivered", "INTEGER", 1, 0)),
    "kernel_projection_requirements": (("run_id", "TEXT", 1, 1), ("generation", "INTEGER", 1, 2), ("decision_id", "TEXT", 1, 0), ("requirements_json", "TEXT", 1, 0)),
    "kernel_projection_declarations": (("execution_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0), ("generation", "INTEGER", 1, 0), ("declaration_json", "TEXT", 1, 0)),
    "kernel_projection_receipts": (("decision_id", "TEXT", 1, 1), ("participant_id", "TEXT", 1, 2), ("scope_id", "TEXT", 1, 3), ("receipt_json", "TEXT", 1, 0)),
    "kernel_supervisor_obligations": (("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2), ("fence", "INTEGER", 1, 3), ("registered_at", "REAL", 1, 0), ("resolution_json", "TEXT", 0, 0)),
    "kernel_budget_policies": (("run_id", "TEXT", 1, 1), ("generation", "INTEGER", 1, 2), ("policy_json", "TEXT", 1, 0)),
    "kernel_budget_dependencies": (("execution_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0), ("generation", "INTEGER", 1, 0), ("declaration_json", "TEXT", 1, 0)),
    "kernel_revision_content_pages": (("operation_id", "TEXT", 1, 1), ("content_kind", "TEXT", 1, 2), ("page_seq", "INTEGER", 1, 3), ("receipt_json", "TEXT", 1, 0)),
    "kernel_resume_receipts": (("operation_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0), ("barrier_operation_id", "TEXT", 1, 0), ("completion_operation_id", "TEXT", 1, 0), ("receipt_json", "TEXT", 1, 0)),
    "kernel_activation_receipts": (("operation_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0), ("receipt_json", "TEXT", 1, 0)),
    "kernel_initial_admission_bindings": (("run_id", "TEXT", 1, 1), ("binding_json", "TEXT", 1, 0)),
    "kernel_legacy_pending_commands": (("execution_id", "TEXT", 1, 1), ("command_json", "TEXT", 1, 0)),
    "kernel_legacy_import_pages": (("operation_id", "TEXT", 1, 1), ("page_seq", "INTEGER", 1, 2), ("receipt_json", "TEXT", 1, 0)),
    "kernel_legacy_imports": (("operation_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0), ("receipt_json", "TEXT", 1, 0)),
    "kernel_revision_installs": (("decision_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0),
        ("barrier_operation_id", "TEXT", 1, 0), ("receipt_json", "TEXT", 1, 0)),
    "kernel_run_authorities": (("run_id", "TEXT", 1, 1), ("generation", "INTEGER", 1, 0),
        ("control_epoch", "INTEGER", 1, 0), ("principal", "TEXT", 1, 0),
        ("expires_at", "REAL", 1, 0), ("revoked_at", "REAL", 0, 0)),
    "kernel_control_pause_pages": (("operation_id", "TEXT", 1, 1),
        ("round_id", "INTEGER", 1, 2), ("page_seq", "INTEGER", 1, 3), ("page_json", "TEXT", 1, 0)),
    "kernel_store_identity": (("singleton", "INTEGER", 1, 1), ("store_id", "TEXT", 1, 0)),
    "kernel_control_pause_receipts": (
        ("operation_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0),
        ("expected_epoch", "INTEGER", 1, 0), ("generation", "INTEGER", 1, 0),
        ("receipt_json", "TEXT", 1, 0),
    ),
    "kernel_budget_samples": (
        ("token", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0),
        ("reason", "TEXT", 1, 0),
    ),
    "kernel_execution_limits": (
        ("execution_id", "TEXT", 1, 1), ("envelope_json", "TEXT", 1, 0),
        ("parent_execution_id", "TEXT", 0, 0), ("parent_attempt", "INTEGER", 0, 0),
        ("parent_fence", "INTEGER", 0, 0), ("depth", "INTEGER", 1, 0),
        ("entry_state", "TEXT", 1, 0), ("entry_attempt", "INTEGER", 0, 0),
        ("entry_fence", "INTEGER", 0, 0),
    ),
    "kernel_supervision": (
        ("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 0),
        ("fence", "INTEGER", 1, 0), ("progress_revision", "INTEGER", 1, 0),
        ("progress_at", "REAL", 0, 0), ("episode_id", "TEXT", 0, 0),
        ("policy_version", "TEXT", 0, 0), ("episode_progress_revision", "INTEGER", 0, 0),
    ),
    "kernel_progress_keys": (
        ("execution_id", "TEXT", 1, 1), ("attempt", "INTEGER", 1, 2),
        ("event_id", "TEXT", 1, 3), ("progress_revision", "INTEGER", 1, 0),
    ),
    "kernel_schema_meta": (
        ("component", "TEXT", 1, 1), ("schema_version", "", 1, 0),
    ),
    "kernel_clock": (
        ("singleton", "INTEGER", 1, 1), ("watermark", "REAL", 1, 0),
        ("event_sequence", "INTEGER", 1, 0),
    ),
    "kernel_run_controls": (
        ("run_id", "TEXT", 1, 1), ("control_epoch", "INTEGER", 1, 0),
        ("generation", "INTEGER", 1, 0), ("state", "TEXT", 1, 0),
        ("max_claims", "INTEGER", 1, 0), ("claims_used", "INTEGER", 1, 0),
        ("deadline_at", "REAL", 1, 0),
    ),
    "kernel_managed_executions": (
        ("execution_id", "TEXT", 1, 1), ("run_id", "TEXT", 1, 0),
        ("generation", "INTEGER", 1, 0), ("drain_allowed", "INTEGER", 1, 0),
    ),
    "kernel_executions": (
        ("execution_id", "TEXT", 1, 1), ("idempotency_key", "TEXT", 1, 0),
        ("registry_revision", "TEXT", 1, 0), ("command_json", "TEXT", 1, 0),
        ("state", "TEXT", 1, 0), ("attempt", "INTEGER", 1, 0),
        ("redelivery_count", "INTEGER", 1, 0), ("next_attempt_at", "REAL", 1, 0),
        ("lease_id", "TEXT", 0, 0), ("lease_owner", "TEXT", 0, 0),
        ("fence", "INTEGER", 1, 0), ("lease_expires_at", "REAL", 0, 0),
        ("started_at", "REAL", 0, 0), ("result_json", "TEXT", 0, 0),
        ("recovery_effect_id", "TEXT", 0, 0),
        ("recovery_target_state", "TEXT", 0, 0),
        ("recovery_reason", "TEXT", 0, 0), ("revision", "INTEGER", 1, 0),
        ("created_at", "REAL", 1, 0), ("updated_at", "REAL", 1, 0),
    ),
    "kernel_events": (
        ("sequence", "INTEGER", 1, 1), ("event_id", "TEXT", 1, 0),
        ("execution_id", "TEXT", 1, 0), ("revision", "INTEGER", 1, 0),
        ("event_type", "TEXT", 1, 0), ("from_state", "TEXT", 0, 0),
        ("to_state", "TEXT", 1, 0), ("data_json", "TEXT", 1, 0),
        ("created_at", "REAL", 1, 0),
    ),
    "kernel_result_outbox": (
        ("result_id", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0),
        ("result_json", "TEXT", 1, 0), ("state", "TEXT", 1, 0),
        ("lease_id", "TEXT", 0, 0), ("lease_owner", "TEXT", 0, 0),
        ("fence", "INTEGER", 1, 0), ("attempts", "INTEGER", 1, 0),
        ("max_attempts", "INTEGER", 1, 0), ("lease_expires_at", "REAL", 0, 0),
        ("next_attempt_at", "REAL", 1, 0), ("last_error_json", "TEXT", 0, 0),
        ("revision", "INTEGER", 1, 0), ("created_at", "REAL", 1, 0),
        ("updated_at", "REAL", 1, 0),
    ),
    "kernel_effects": (
        ("effect_id", "TEXT", 1, 1), ("execution_id", "TEXT", 1, 0),
        ("name", "TEXT", 1, 0), ("request_json", "TEXT", 1, 0),
        ("state", "TEXT", 1, 0), ("response_json", "TEXT", 0, 0),
        ("lease_id", "TEXT", 1, 0), ("claim_id", "TEXT", 0, 0),
        ("attempt", "INTEGER", 1, 0), ("fence", "INTEGER", 1, 0),
        ("prepared_at", "REAL", 1, 0), ("committed_at", "REAL", 0, 0),
        ("indeterminate_at", "REAL", 0, 0), ("recovery_id", "TEXT", 0, 0),
        ("recovery_decision", "TEXT", 0, 0), ("resolved_at", "REAL", 0, 0),
        ("revision", "INTEGER", 1, 0),
    ),
    "kernel_effect_events": (
        ("event_id", "TEXT", 1, 1), ("effect_id", "TEXT", 1, 0),
        ("execution_id", "TEXT", 1, 0), ("revision", "INTEGER", 1, 0),
        ("event_type", "TEXT", 1, 0), ("from_state", "TEXT", 0, 0),
        ("to_state", "TEXT", 1, 0), ("data_json", "TEXT", 1, 0),
        ("created_at", "REAL", 1, 0),
    ),
}


SQL_REQUIREMENTS = {
    "kernel_schema_meta": (
        "check(component='execution_kernel')",
        "typeof(schema_version)='integer'andschema_version=20",
    ),
    "kernel_clock": (
        "check(singleton=1)",
        "typeof(watermark)in('integer','real')",
        "watermark>=0",
        "typeof(event_sequence)='integer'andevent_sequence>=0",
    ),
    "kernel_run_controls": (
        "length(trim(run_id))>0",
        "typeof(control_epoch)='integer'andcontrol_epoch>=0",
        "typeof(generation)='integer'andgeneration>=0",
        "statein('active','pausing','paused')",
        "typeof(max_claims)='integer'andmax_claims>=0",
        "typeof(claims_used)='integer'andclaims_used>=0andclaims_used<=max_claims",
        "typeof(deadline_at)in('integer','real')",
        "deadline_at>=0",
        "deadline_at<=1.7976931348623157e308",
    ),
    "kernel_managed_executions": (
        "length(trim(execution_id))>0",
        "length(trim(run_id))>0",
        "typeof(generation)='integer'andgeneration>=0",
        "typeof(drain_allowed)='integer'anddrain_allowedin(0,1)",
    ),
    "kernel_executions": (
        "check(statein(",
        "typeof(attempt)='integer'andattempt>=0",
        "typeof(redelivery_count)='integer'andredelivery_count>=0",
        "typeof(fence)='integer'andfence>=0",
        "typeof(revision)='integer'andrevision>=1",
        "length(trim(execution_id))>0",
        "length(trim(idempotency_key))>0",
        "length(trim(registry_revision))>0",
        "(attempt=0andfence=0)or(attempt>=1andfence>=1)",
        "statein('leased','running')andlease_idisnotnull",
        "state not in ('leased','running') and lease_id is null",
        "result_jsonisnotnull",
        "(state='recovery_required')=(recovery_effect_idisnotnullandrecovery_target_stateisnotnull)",
        "recovery_target_statein('queued','cancelled')",
        "recovery_target_state='queued'andrecovery_reasonisnull",
        "recovery_target_state='cancelled'andrecovery_reasonisnotnull",
        "started_atisnotnull",
    ),
    "kernel_events": (
        "check(typeof(sequence)='integer'andsequence>=1)",
        "typeof(revision)='integer'andrevision>=1",
        "length(trim(event_id))>0",
        "length(trim(execution_id))>0",
    ),
    "kernel_result_outbox": (
        "check(statein('pending','delivering','delivered','dead'))",
        "typeof(attempts)='integer'andattempts>=0",
        "typeof(max_attempts)='integer'andmax_attempts>=1",
        "attempts<=max_attempts",
        "state!='delivering'or(lease_idisnotnullandlease_ownerisnotnullandlease_expires_atisnotnull)",
    ),
    "kernel_effects": (
        "check(statein(",
        "'performing'",
        "typeof(attempt)='integer'andattempt>=1",
        "typeof(fence)='integer'andfence>=1",
        "typeof(revision)='integer'andrevision>=1",
        "length(trim(effect_id))>0",
        "length(trim(execution_id))>0",
        "length(trim(name))>0",
        "state!='performing'orclaim_idisnotnull",
        "state not in ('prepared','not_applied') or claim_id is null",
        "state not in ('prepared','performing') or response_json is null",
        "state!='indeterminate'orindeterminate_atisnotnull",
        "state!='committed'orcommitted_atisnotnull",
        "recovery_decisionin('applied','not_applied')",
    ),
    "kernel_effect_events": (
        "typeof(revision)='integer'andrevision>=1",
    ),
}


EXPECTED_INDEX_SQL = {
    "kernel_lifecycle_producer_execution": "createindexkernel_lifecycle_producer_executiononkernel_lifecycle_producers(execution_id,state,token)",
    "kernel_lifecycle_pending": "createindexkernel_lifecycle_pendingonkernel_lifecycle_outbox(token,delivered,sequence)",
    "kernel_effects_execution_state": "createindexkernel_effects_execution_stateonkernel_effects(execution_id,state,effect_id)",
    "kernel_pause_membership_order": "createindexkernel_pause_membership_orderonkernel_managed_executions(run_id,execution_id)",
    "kernel_budget_samples_execution": "createindexkernel_budget_samples_executiononkernel_budget_samples(execution_id,token)",
    "kernel_executions_idempotency": "createuniqueindexkernel_executions_idempotencyonkernel_executions(idempotency_key)",
    "kernel_executions_claim": "createindexkernel_executions_claimonkernel_executions(state,registry_revision,next_attempt_at,created_at)",
    "kernel_managed_executions_run": "createindexkernel_managed_executions_runonkernel_managed_executions(run_id,generation,drain_allowed,execution_id)",
    "kernel_events_identity": "createuniqueindexkernel_events_identityonkernel_events(event_id)",
    "kernel_events_execution_revision": "createuniqueindexkernel_events_execution_revisiononkernel_events(execution_id,revision)",
    "kernel_result_outbox_execution": "createuniqueindexkernel_result_outbox_executiononkernel_result_outbox(execution_id)",
    "kernel_result_outbox_claim": "createindexkernel_result_outbox_claimonkernel_result_outbox(state,next_attempt_at,created_at)",
    "kernel_effect_events_identity": "createuniqueindexkernel_effect_events_identityonkernel_effect_events(effect_id,revision)",
    "kernel_budget_sample_receipts_execution": "createindexkernel_budget_sample_receipts_executiononkernel_budget_sample_receipts(execution_id)",
    "kernel_control_pause_receipts_run": "createindexkernel_control_pause_receipts_runonkernel_control_pause_receipts(run_id)",
    "kernel_revision_installs_run": "createindexkernel_revision_installs_runonkernel_revision_installs(run_id)",
    "kernel_resume_receipts_run": "createindexkernel_resume_receipts_runonkernel_resume_receipts(run_id)",
    "kernel_activation_receipts_run": "createindexkernel_activation_receipts_runonkernel_activation_receipts(run_id)",
    "kernel_budget_dependencies_run": "createindexkernel_budget_dependencies_runonkernel_budget_dependencies(run_id)",
    "kernel_projection_declarations_run": "createindexkernel_projection_declarations_runonkernel_projection_declarations(run_id,generation)",
    "kernel_effect_events_execution": "createindexkernel_effect_events_executiononkernel_effect_events(execution_id)",
}


@lru_cache(maxsize=512)
def _normalize_sql(value: str) -> str:
    # Normalize syntax only. Quoted values (including spaces and letter case)
    # participate in CHECK semantics and must survive schema comparison.
    parts = re.split(r"('(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|`(?:``|[^`])*`|\[[^\]]*\])", value)
    return "".join(part if index % 2 else re.sub(r"\s+", "", part.lower()).replace("ifnotexists", "")
                   for index, part in enumerate(parts))


def _schema_statement_for(name: str, schema_sql: str = SCHEMA_SQL) -> str:
    for raw in schema_sql.split(";"):
        statement = raw.strip()
        normalized = _normalize_sql(statement)
        if (
            f"createtable{name.lower()}(" in normalized
            or f"createindex{name.lower()}on" in normalized
            or f"createuniqueindex{name.lower()}on" in normalized
        ):
            return statement
    raise RuntimeError(f"internal Kernel schema statement is missing: {name}")


def validate_kernel_schema_v2(connection: sqlite3.Connection) -> None:
    """Require the exact Kernel v2 schema before an explicit copy upgrade."""

    v2_tables = KERNEL_TABLES - {
        "kernel_budget_sample_receipts",
        "kernel_copied_legacy_witness",
        "kernel_completion_return_witness",
        "kernel_completion_delivery_authority",
        "kernel_completion_admissions",
        "kernel_completion_intents",
        "kernel_completion_authority",
        "kernel_lifecycle_metadata",
        "kernel_lifecycle_retired",
        "kernel_lifecycle_producers", "kernel_lifecycle_outbox",
        "kernel_control_takeovers",
        "kernel_projection_declarations", "kernel_projection_receipts", "kernel_projection_requirements",
        "kernel_supervisor_obligations",
        "kernel_revision_content_pages",
        "kernel_resume_receipts",
        "kernel_activation_receipts",
        "kernel_initial_admission_bindings",
        "kernel_budget_policies",
        "kernel_budget_dependencies",
        "kernel_legacy_pending_commands",
        "kernel_legacy_import_pages",
        "kernel_legacy_imports",
        "kernel_revision_installs",
        "kernel_run_authorities",
        "kernel_control_pause_pages",
        "kernel_control_pause_receipts",
        "kernel_store_identity",
        "kernel_run_controls",
        "kernel_managed_executions",
        "kernel_execution_limits",
        "kernel_supervision",
        "kernel_progress_keys",
        "kernel_budget_samples",
    }
    actual_tables = {
        name
        for name in existing_table_names(connection)
        if name.startswith("kernel_")
    }
    if actual_tables != set(v2_tables):
        raise StorageIsolationError(
            "incompatible Kernel v2 table set; "
            f"missing={sorted(v2_tables - actual_tables)!r}, "
            f"unexpected={sorted(actual_tables - v2_tables)!r}"
        )

    reference = sqlite3.connect(":memory:")
    try:
        reference.executescript(KERNEL_SCHEMA_V2)
        expected_objects = {
            row[0]: (row[1], _normalize_sql(row[2] or ""))
            for row in reference.execute(
                "SELECT name,type,sql FROM sqlite_master WHERE name LIKE 'kernel_%'"
            ).fetchall()
        }
        actual_objects = {
            row[0]: (row[1], _normalize_sql(row[2] or ""))
            for row in connection.execute(
                "SELECT name,type,sql FROM sqlite_master WHERE name LIKE 'kernel_%'"
            ).fetchall()
        }
        if actual_objects != expected_objects:
            raise StorageIsolationError("Kernel v2 schema differs from the supported exact layout")
        for table in v2_tables:
            if _table_columns(connection, table) != _table_columns(reference, table):
                raise StorageIsolationError(f"incompatible Kernel v2 column schema: {table}")
    finally:
        reference.close()

    marker = connection.execute(
        "SELECT component,schema_version,typeof(schema_version) FROM kernel_schema_meta"
    ).fetchall()
    if (
        len(marker) != 1
        or marker[0][0] != "execution_kernel"
        or type(marker[0][1]) is not int
        or marker[0][1] != 2
        or marker[0][2] != "integer"
    ):
        raise StorageIsolationError("kernel_schema_meta must contain exactly execution_kernel schema v2")
    clock = connection.execute(
        "SELECT singleton,watermark,event_sequence,typeof(watermark),typeof(event_sequence) "
        "FROM kernel_clock"
    ).fetchall()
    if (
        len(clock) != 1
        or clock[0][0] != 1
        or type(clock[0][2]) is not int
        or clock[0][2] < 0
        or clock[0][3] not in {"integer", "real"}
        or clock[0][4] != "integer"
        or not math.isfinite(float(clock[0][1]))
        or clock[0][1] < 0
    ):
        raise StorageIsolationError("Kernel v2 clock row is invalid")
    events = connection.execute(
        "SELECT COALESCE(MAX(sequence),0) FROM kernel_events"
    ).fetchone()
    if events is None or events[0] != clock[0][2]:
        raise StorageIsolationError("Kernel v2 global event sequence is inconsistent")


def upgrade_kernel_schema_v2_to_v3(connection: sqlite3.Connection) -> None:
    """Upgrade an exact Kernel v2 schema in a private copy, preserving rows.

    This is deliberately explicit and never called by SQLiteKernel open. The
    caller must pass an idle writable connection to a copied database. New
    managed control tables start empty; existing execution data is unchanged.
    """

    if not isinstance(connection, sqlite3.Connection):
        raise TypeError("connection must be a sqlite3.Connection")
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous_row_factory = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            # Revalidate after taking the write lock so the checked layout is
            # the one being upgraded, even when called outside a maintenance copy.
            validate_kernel_schema_v2(connection)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V3))
            connection.execute(
                "INSERT INTO kernel_schema_meta(component,schema_version) VALUES(?,?)",
                ("execution_kernel", 3),
            )
            for name in (
                "kernel_run_controls",
                "kernel_managed_executions",
                "kernel_managed_executions_run",
            ):
                connection.execute(_schema_statement_for(name, KERNEL_SCHEMA_V3))
            validate_kernel_schema_v3(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous_row_factory


@lru_cache(maxsize=1)
def _expected_kernel_v3_objects() -> dict[str, tuple[str, str]]:
    reference = sqlite3.connect(":memory:")
    try:
        reference.executescript(KERNEL_SCHEMA_V3)
        query = "SELECT name,type,sql FROM sqlite_master WHERE name LIKE 'kernel_%'"
        return {row[0]: (row[1], _normalize_sql(row[2] or ""))
                for row in reference.execute(query)}
    finally:
        reference.close()


def validate_kernel_schema_v3(connection: sqlite3.Connection) -> None:
    """Validate the former exact layout without authorizing a writer."""
    query = "SELECT name,type,sql FROM sqlite_master WHERE name LIKE 'kernel_%'"
    actual = {row[0]: (row[1], _normalize_sql(row[2] or ""))
              for row in connection.execute(query)}
    if actual != _expected_kernel_v3_objects():
        raise StorageIsolationError("Kernel v3 schema differs from its exact layout")
    marker = connection.execute(
        "SELECT component,schema_version,typeof(schema_version) FROM kernel_schema_meta"
    ).fetchall()
    if len(marker) != 1 or tuple(marker[0]) != ("execution_kernel", 3, "integer"):
        raise StorageIsolationError("invalid Kernel v3 schema marker")
    clock = connection.execute(
        "SELECT singleton,watermark,event_sequence FROM kernel_clock"
    ).fetchall()
    if (len(clock) != 1 or clock[0][0] != 1
            or type(clock[0][2]) is not int or clock[0][2] < 0
            or not math.isfinite(float(clock[0][1])) or clock[0][1] < 0):
        raise StorageIsolationError("invalid Kernel v3 clock")
    maximum = connection.execute(
        "SELECT COALESCE(MAX(sequence),0) FROM kernel_events"
    ).fetchone()[0]
    if maximum != clock[0][2]:
        raise StorageIsolationError("inconsistent Kernel v3 event sequence")


def upgrade_kernel_schema_v3_to_v4(connection: sqlite3.Connection) -> None:
    """Explicitly upgrade a private copy; historical execution rows stay intact."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous_row_factory = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v3(connection)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V4))
            connection.execute(
                "INSERT INTO kernel_schema_meta(component,schema_version) VALUES(?,?)",
                ("execution_kernel", 4),
            )
            for name in ("kernel_execution_limits", "kernel_supervision", "kernel_progress_keys"):
                connection.execute(_schema_statement_for(name, KERNEL_SCHEMA_V4))
            validate_kernel_schema_v4(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous_row_factory


@lru_cache(maxsize=1)
def _expected_kernel_v4_objects() -> dict[str, tuple[str, str]]:
    reference = sqlite3.connect(":memory:")
    try:
        reference.executescript(KERNEL_SCHEMA_V4)
        query = "SELECT name,type,sql FROM sqlite_master WHERE name LIKE 'kernel_%'"
        return {row[0]: (row[1], _normalize_sql(row[2] or "")) for row in reference.execute(query)}
    finally:
        reference.close()


def validate_kernel_schema_v4(connection: sqlite3.Connection) -> None:
    """Accept the former exact layout only for an explicit private-copy upgrade."""
    query = "SELECT name,type,sql FROM sqlite_master WHERE name LIKE 'kernel_%'"
    actual = {row[0]: (row[1], _normalize_sql(row[2] or "")) for row in connection.execute(query)}
    if actual != _expected_kernel_v4_objects():
        raise StorageIsolationError("Kernel v4 schema differs from its exact layout")
    marker = connection.execute(
        "SELECT component,schema_version,typeof(schema_version) FROM kernel_schema_meta").fetchall()
    if len(marker) != 1 or tuple(marker[0]) != ("execution_kernel", 4, "integer"):
        raise StorageIsolationError("invalid Kernel v4 schema marker")
    clock = connection.execute(
        "SELECT singleton,watermark,event_sequence FROM kernel_clock").fetchall()
    if (len(clock) != 1 or clock[0][0] != 1
            or type(clock[0][2]) is not int or clock[0][2] < 0
            or not math.isfinite(float(clock[0][1])) or clock[0][1] < 0):
        raise StorageIsolationError("invalid Kernel v4 clock")
    maximum = connection.execute(
        "SELECT COALESCE(MAX(sequence),0) FROM kernel_events").fetchone()[0]
    if maximum != clock[0][2]:
        raise StorageIsolationError("inconsistent Kernel v4 event sequence")


def upgrade_kernel_schema_v4_to_v5(connection: sqlite3.Connection) -> None:
    """Add write-ahead clock guards; never infer missing historical samples.

    Open historical budgets have no proof that a failed sampling write did not
    lose a stronger floor. They remain inspectable and cleanable, but cannot
    acquire a fresh business allowance in the upgraded copy.
    """
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous_row_factory = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v4(connection)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V5))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',5)")
            connection.execute(_schema_statement_for("kernel_budget_samples"))
            connection.execute(_schema_statement_for("kernel_budget_samples_execution"))
            connection.execute(
                "INSERT INTO kernel_budget_samples(token,execution_id,reason) "
                "SELECT 'legacy:' || l.execution_id,l.execution_id,'legacy_unprotected' "
                "FROM kernel_execution_limits l JOIN kernel_executions e ON e.execution_id=l.execution_id "
                "WHERE e.state IN ('queued','leased','running','recovery_required')")
            validate_kernel_schema_v5(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous_row_factory


_DEFAULT_EXPECTED_OBJECT_SQL: dict[str, str] | None = None


def _compute_expected_object_sql(schema_sql: str, *, tables, indexes) -> dict[str, str]:
    expected: dict[str, str] = {}
    names = tables | indexes
    for statement in schema_sql.split(";"):
        normalized = _normalize_sql(statement)
        for name in names:
            if (
                f"createtable{name}(" in normalized
                or f"createindex{name}on" in normalized
                or f"createuniqueindex{name}on" in normalized
            ):
                expected[name] = normalized
                break
    if set(expected) != names:
        raise RuntimeError("internal execution-kernel schema manifest is incomplete")
    return expected


def _expected_object_sql(schema_sql: str = SCHEMA_SQL, *, tables=KERNEL_TABLES, indexes=KERNEL_INDEXES) -> dict[str, str]:
    """Extract canonical DDL from the bootstrap script without SQL parsing."""
    global _DEFAULT_EXPECTED_OBJECT_SQL
    if schema_sql is SCHEMA_SQL and tables is KERNEL_TABLES and indexes is KERNEL_INDEXES:
        if _DEFAULT_EXPECTED_OBJECT_SQL is None:
            _DEFAULT_EXPECTED_OBJECT_SQL = _compute_expected_object_sql(
                SCHEMA_SQL, tables=KERNEL_TABLES, indexes=KERNEL_INDEXES
            )
        return dict(_DEFAULT_EXPECTED_OBJECT_SQL)
    return _compute_expected_object_sql(schema_sql, tables=tables, indexes=indexes)


def existing_table_names(connection: sqlite3.Connection) -> set[str]:
    rows = connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'"
    ).fetchall()
    # The host application owns other namespaces. Validate only Kernel objects;
    # the connection authorizer still denies reading/writing foreign tables.
    return {row[0] for row in rows}


_DEFAULT_SCHEMA_SQL = SCHEMA_SQL
_SCHEMA_STATEMENTS: tuple[str, ...] | None = None


def _schema_statements() -> tuple[str, ...]:
    global _SCHEMA_STATEMENTS
    schema_sql = SCHEMA_SQL
    if schema_sql is _DEFAULT_SCHEMA_SQL and _SCHEMA_STATEMENTS is not None:
        return _SCHEMA_STATEMENTS
    statements: list[str] = []
    statement = ""
    for character in schema_sql:
        statement += character
        if character != ";" or not sqlite3.complete_statement(statement):
            continue
        if statement.strip().upper() not in {"BEGIN IMMEDIATE;", "COMMIT;"}:
            statements.append(statement)
        statement = ""
    if statement.strip():
        raise ValueError("Incomplete Kernel schema statement")
    result = tuple(statements)
    if schema_sql is _DEFAULT_SCHEMA_SQL:
        _SCHEMA_STATEMENTS = result
    return result


def initialize_schema(connection: sqlite3.Connection, *, _after_tables=None) -> bool:
    # executescript commits an existing transaction before running its input.
    # Execute complete statements individually so the empty-store recheck and
    # installation share the same writer admission, including trigger bodies.
    connection.execute("BEGIN IMMEDIATE")
    try:
        kernel_names = {
            name for name in existing_table_names(connection)
            if name.startswith("kernel_")
        }
        if kernel_names:
            connection.rollback()
            validate_schema(connection, kernel_names)
            return False
        for stmt in _schema_statements():
            connection.execute(stmt)
        if _after_tables is not None:
            _after_tables(connection)
        connection.commit()
        return True
    except BaseException:
        connection.rollback()
        raise


def _table_columns(connection: sqlite3.Connection, table: str) -> tuple[tuple, ...]:
    statements = {
        "kernel_budget_sample_receipts": "PRAGMA table_info(kernel_budget_sample_receipts)",
        "kernel_copied_legacy_witness": "PRAGMA table_info(kernel_copied_legacy_witness)",
        "kernel_completion_return_witness": "PRAGMA table_info(kernel_completion_return_witness)",
        "kernel_completion_delivery_authority": "PRAGMA table_info(kernel_completion_delivery_authority)",
        "kernel_completion_admissions": "PRAGMA table_info(kernel_completion_admissions)",
        "kernel_completion_intents": "PRAGMA table_info(kernel_completion_intents)",
        "kernel_completion_authority": "PRAGMA table_info(kernel_completion_authority)",
        "kernel_lifecycle_metadata": "PRAGMA table_info(kernel_lifecycle_metadata)",
        "kernel_lifecycle_retired": "PRAGMA table_info(kernel_lifecycle_retired)",
        "kernel_lifecycle_producers": "PRAGMA table_info(kernel_lifecycle_producers)",
        "kernel_lifecycle_outbox": "PRAGMA table_info(kernel_lifecycle_outbox)",
        "kernel_projection_requirements": "PRAGMA table_info(kernel_projection_requirements)",
        "kernel_projection_declarations": "PRAGMA table_info(kernel_projection_declarations)",
        "kernel_projection_receipts": "PRAGMA table_info(kernel_projection_receipts)",
        "kernel_supervisor_obligations": "PRAGMA table_info(kernel_supervisor_obligations)",
        "kernel_budget_policies": "PRAGMA table_info(kernel_budget_policies)",
        "kernel_budget_dependencies": "PRAGMA table_info(kernel_budget_dependencies)",
        "kernel_revision_content_pages": "PRAGMA table_info(kernel_revision_content_pages)",
        "kernel_resume_receipts": "PRAGMA table_info(kernel_resume_receipts)",
        "kernel_activation_receipts": "PRAGMA table_info(kernel_activation_receipts)",
        "kernel_initial_admission_bindings": "PRAGMA table_info(kernel_initial_admission_bindings)",
        "kernel_legacy_pending_commands": "PRAGMA table_info(kernel_legacy_pending_commands)",
        "kernel_legacy_import_pages": "PRAGMA table_info(kernel_legacy_import_pages)",
        "kernel_legacy_imports": "PRAGMA table_info(kernel_legacy_imports)",
        "kernel_revision_installs": "PRAGMA table_info(kernel_revision_installs)",
        "kernel_run_authorities": "PRAGMA table_info(kernel_run_authorities)",
        "kernel_control_pause_pages": "PRAGMA table_info(kernel_control_pause_pages)",
        "kernel_store_identity": "PRAGMA table_info(kernel_store_identity)",
        "kernel_control_pause_receipts": "PRAGMA table_info(kernel_control_pause_receipts)",
        "kernel_budget_samples": "PRAGMA table_info(kernel_budget_samples)",
        "kernel_schema_meta": "PRAGMA table_info(kernel_schema_meta)",
        "kernel_clock": "PRAGMA table_info(kernel_clock)",
        "kernel_run_controls": "PRAGMA table_info(kernel_run_controls)",
        "kernel_managed_executions": "PRAGMA table_info(kernel_managed_executions)",
        "kernel_executions": "PRAGMA table_info(kernel_executions)",
        "kernel_events": "PRAGMA table_info(kernel_events)",
        "kernel_result_outbox": "PRAGMA table_info(kernel_result_outbox)",
        "kernel_effects": "PRAGMA table_info(kernel_effects)",
        "kernel_effect_events": "PRAGMA table_info(kernel_effect_events)",
        "kernel_execution_limits": "PRAGMA table_info(kernel_execution_limits)",
        "kernel_supervision": "PRAGMA table_info(kernel_supervision)",
        "kernel_progress_keys": "PRAGMA table_info(kernel_progress_keys)",
    }
    rows = connection.execute(statements[table]).fetchall()
    return tuple((row[1], row[2].upper(), row[3], row[5]) for row in rows)


def validate_schema(
    connection: sqlite3.Connection,
    kernel_names: set[str] | frozenset[str],
    *,
    _schema_sql: str = SCHEMA_SQL,
    _version: int = KERNEL_STORAGE_SCHEMA_VERSION,
    _requirements: dict = SQL_REQUIREMENTS,
) -> None:
    tables = KERNEL_TABLES if _version >= 8 else KERNEL_TABLES - {"kernel_control_pause_pages", "kernel_run_authorities", "kernel_revision_installs", "kernel_legacy_imports", "kernel_legacy_import_pages", "kernel_legacy_pending_commands", "kernel_revision_content_pages", "kernel_resume_receipts", "kernel_activation_receipts", "kernel_initial_admission_bindings", "kernel_budget_policies", "kernel_budget_dependencies"}
    if _version < 19:
        tables = tables - {"kernel_budget_sample_receipts"}
    if _version < 18:
        tables = tables - {"kernel_copied_legacy_witness"}
    if _version < 17:
        tables = tables - {"kernel_completion_return_witness"}
    if _version < 16:
        tables = tables - {"kernel_completion_delivery_authority"}
    if _version < 15:
        tables = tables - {"kernel_completion_admissions"}
    if _version < 14:
        tables = tables - {"kernel_completion_intents"}
    if _version < 13:
        tables = tables - {"kernel_completion_authority"}
    if _version < 12:
        tables = tables - {"kernel_lifecycle_retired", "kernel_lifecycle_metadata"}
    if _version < 11:
        tables = tables - {"kernel_lifecycle_producers", "kernel_lifecycle_outbox"}
    if _version < 10:
        tables = tables - {"kernel_projection_declarations", "kernel_projection_receipts", "kernel_projection_requirements", "kernel_control_takeovers"}
    if _version < 9:
        tables = tables - {"kernel_supervisor_obligations"}
    if _version < 7:
        tables = tables - {"kernel_control_pause_receipts", "kernel_store_identity"}
    indexes = KERNEL_INDEXES if _version >= 8 else KERNEL_INDEXES - {"kernel_effects_execution_state", "kernel_pause_membership_order"}
    if _version < 11:
        indexes = indexes - {"kernel_lifecycle_producer_execution", "kernel_lifecycle_pending"}
    if _version < 20:
        indexes = indexes - KERNEL_V20_INDEXES
    if set(kernel_names) != set(tables):
        missing = sorted(tables - set(kernel_names))
        extra = sorted(set(kernel_names) - tables)
        raise StorageIsolationError(
            "incompatible execution-kernel table set; "
            f"missing={missing!r}, unexpected={extra!r}"
        )
    objects = connection.execute(
        """SELECT name, type, sql FROM sqlite_master
           WHERE name LIKE 'kernel_%' ORDER BY name"""
    ).fetchall()
    triggers = set(ADMISSION_TRIGGERS) if _version >= 15 else set()
    if _version >= 16:
        triggers.add('kernel_completion_delivery_authority_no_replace')
    if _version >= 17:
        triggers.add('kernel_completion_return_witness_no_replace')
    if _version >= 18:
        triggers.add('kernel_copied_legacy_witness_no_replace')
    if _version >= 19:
        triggers.add('kernel_budget_sample_receipts_no_replace')
    expected_objects = tables | indexes | triggers
    if {row["name"] for row in objects} != expected_objects:
        raise StorageIsolationError("incompatible execution-kernel schema object set")
    for table, expected in EXPECTED_COLUMNS.items():
        if table not in tables:
            continue
        if _table_columns(connection, table) != expected:
            raise StorageIsolationError(f"incompatible column schema: {table}")
    sql_by_name = {row["name"]: _normalize_sql(row["sql"] or "") for row in objects}
    expected_sql = _expected_object_sql(_schema_sql, tables=tables, indexes=indexes)
    expected_sql.update({name: _normalize_sql(sql) for name, sql in ADMISSION_TRIGGERS.items() if name in triggers})
    if _version >= 16:
        expected_sql['kernel_completion_delivery_authority_no_replace'] = _normalize_sql(DELIVERY_AUTHORITY_TRIGGER)
    if _version >= 17:
        expected_sql['kernel_completion_return_witness_no_replace'] = _normalize_sql(RETURN_WITNESS_TRIGGER)
    if _version >= 18:
        expected_sql['kernel_copied_legacy_witness_no_replace'] = _normalize_sql(COPIED_LEGACY_TRIGGER)
    if _version >= 19:
        expected_sql['kernel_budget_sample_receipts_no_replace'] = _normalize_sql(BUDGET_SAMPLE_RECEIPT_TRIGGER)
    for name, expected in expected_sql.items():
        if sql_by_name.get(name) != expected:
            raise StorageIsolationError(f"incompatible exact schema definition: {name}")
    for table, fragments in _requirements.items():
        if any(_normalize_sql(fragment) not in sql_by_name[table] for fragment in fragments):
            raise StorageIsolationError(f"weakened or incompatible CHECK schema: {table}")
    for name, expected in EXPECTED_INDEX_SQL.items():
        if name not in indexes:
            continue
        if sql_by_name.get(name) != expected:
            raise StorageIsolationError(f"incompatible index definition: {name}")
    meta = connection.execute(
        """SELECT component, schema_version, typeof(schema_version)
           FROM kernel_schema_meta"""
    ).fetchall()
    if (
        len(meta) != 1
        or meta[0]["component"] != "execution_kernel"
        or type(meta[0]["schema_version"]) is not int
        or meta[0]["schema_version"] != _version
        or meta[0][2] != "integer"
    ):
        raise StorageIsolationError(
            f"kernel_schema_meta must contain exactly execution_kernel schema v{_version}"
        )
    if _version >= 7:
        identity = connection.execute("SELECT singleton,store_id FROM kernel_store_identity").fetchall()
        if len(identity) != 1 or identity[0][0] != 1 or not isinstance(identity[0][1], str) or not identity[0][1].strip():
            raise StorageIsolationError("kernel store identity is missing or malformed")
    clock = connection.execute(
        """SELECT singleton, watermark, event_sequence,
                  typeof(watermark), typeof(event_sequence)
           FROM kernel_clock"""
    ).fetchall()
    if (
        len(clock) != 1
        or clock[0]["singleton"] != 1
        or type(clock[0]["event_sequence"]) is not int
        or clock[0]["event_sequence"] < 0
        or clock[0][3] not in {"integer", "real"}
        or clock[0][4] != "integer"
        or not math.isfinite(float(clock[0]["watermark"]))
        or clock[0]["watermark"] < 0
    ):
        raise StorageIsolationError("kernel_clock must contain one valid watermark row")
    events = connection.execute(
        "SELECT COALESCE(MAX(sequence), 0) AS maximum_sequence FROM kernel_events"
    ).fetchone()
    if (
        events is None
        or events["maximum_sequence"] != clock[0]["event_sequence"]
    ):
        raise StorageIsolationError("kernel global event sequence is inconsistent")


def validate_kernel_schema_v5(connection: sqlite3.Connection) -> None:
    """Validate the exact historical layout for explicit copy upgrades."""
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = (
        "check(component='execution_kernel')",
        "typeof(schema_version)='integer'andschema_version=5",
    )
    requirements["kernel_managed_executions"] = (
        *SQL_REQUIREMENTS["kernel_managed_executions"],
        "substr(execution_id,1,12)='sdk-managed:'",
    )
    previous_row_factory = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V5,
                        _version=5, _requirements=requirements)
    finally:
        connection.row_factory = previous_row_factory


def upgrade_kernel_schema_v5_to_v6(connection: sqlite3.Connection) -> None:
    """Replace the managed membership constraint in a private copy."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous_row_factory = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v5(connection)
            connection.execute("CREATE TEMP TABLE managed_v5 AS SELECT * FROM kernel_managed_executions")
            connection.execute("DROP TABLE kernel_managed_executions")
            connection.execute(_schema_statement_for("kernel_managed_executions", KERNEL_SCHEMA_V6))
            connection.execute("INSERT INTO kernel_managed_executions SELECT * FROM managed_v5")
            connection.execute("DROP TABLE managed_v5")
            connection.execute(_schema_statement_for("kernel_managed_executions_run", KERNEL_SCHEMA_V6))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V6))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',6)")
            validate_kernel_schema_v6(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous_row_factory


def validate_kernel_schema_v6(connection: sqlite3.Connection) -> None:
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = (
        "check(component='execution_kernel')",
        "typeof(schema_version)='integer'andschema_version=6",
    )
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V6,
                        _version=6, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v6_to_v7(connection: sqlite3.Connection) -> None:
    """Install the local pause receipt table in an isolated copy."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v6(connection)
            connection.execute(_schema_statement_for("kernel_store_identity", KERNEL_SCHEMA_V7))
            connection.execute("INSERT INTO kernel_store_identity VALUES(1,lower(hex(randomblob(16))))")
            connection.execute(_schema_statement_for("kernel_control_pause_receipts", KERNEL_SCHEMA_V7))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V7))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',7)")
            validate_kernel_schema_v7(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v7(connection: sqlite3.Connection) -> None:
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')",
        "typeof(schema_version)='integer'andschema_version=7")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V7, _version=7, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v7_to_v8(connection: sqlite3.Connection) -> None:
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v7(connection)
            connection.execute(_schema_statement_for("kernel_control_pause_pages"))
            connection.execute(_schema_statement_for("kernel_run_authorities"))
            connection.execute(_schema_statement_for("kernel_revision_installs"))
            connection.execute(_schema_statement_for("kernel_legacy_imports"))
            connection.execute(_schema_statement_for("kernel_legacy_import_pages"))
            connection.execute(_schema_statement_for("kernel_legacy_pending_commands"))
            connection.execute(_schema_statement_for("kernel_revision_content_pages"))
            connection.execute(_schema_statement_for("kernel_resume_receipts"))
            connection.execute(_schema_statement_for("kernel_activation_receipts"))
            connection.execute(_schema_statement_for("kernel_initial_admission_bindings"))
            connection.execute(_schema_statement_for("kernel_budget_policies"))
            connection.execute(_schema_statement_for("kernel_budget_dependencies"))
            connection.execute(_schema_statement_for("kernel_effects_execution_state"))
            connection.execute(_schema_statement_for("kernel_pause_membership_order"))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V8))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',8)")
            validate_kernel_schema_v8(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v8(connection: sqlite3.Connection) -> None:
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=8")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V8, _version=8, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v8_to_v9(connection: sqlite3.Connection) -> None:
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v8(connection)
            connection.execute(_schema_statement_for("kernel_supervisor_obligations", KERNEL_SCHEMA_V9))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V9))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',9)")
            validate_kernel_schema_v9(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v9(connection: sqlite3.Connection) -> None:
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=9")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V9, _version=9, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v9_to_v10(connection: sqlite3.Connection) -> None:
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v9(connection)
            connection.execute(_schema_statement_for("kernel_projection_declarations", KERNEL_SCHEMA_V10))
            connection.execute(_schema_statement_for("kernel_projection_receipts", KERNEL_SCHEMA_V10))
            connection.execute(_schema_statement_for("kernel_projection_requirements", KERNEL_SCHEMA_V10))
            connection.execute(_schema_statement_for("kernel_control_takeovers", KERNEL_SCHEMA_V10))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V10))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',10)")
            validate_kernel_schema_v10(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v10(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=10")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V10, _version=10, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v10_to_v11(connection):
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v10(connection)
            connection.execute(_schema_statement_for("kernel_lifecycle_producers"))
            connection.execute(_schema_statement_for("kernel_lifecycle_outbox"))
            connection.execute(_schema_statement_for("kernel_lifecycle_producer_execution"))
            connection.execute(_schema_statement_for("kernel_lifecycle_pending"))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V11))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',11)")
            validate_kernel_schema_v11(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v11(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=11")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V11, _version=11, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v11_to_v12(connection):
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v11(connection)
            connection.execute(_schema_statement_for("kernel_lifecycle_metadata", KERNEL_SCHEMA_V12))
            connection.execute("INSERT INTO kernel_lifecycle_metadata SELECT 1, COALESCE(MAX(sequence),0) FROM kernel_lifecycle_outbox")
            connection.execute(_schema_statement_for("kernel_lifecycle_retired", KERNEL_SCHEMA_V12))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V12))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',12)")
            validate_kernel_schema_v12(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v12(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=12")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V12, _version=12, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v12_to_v13(connection):
    """Upgrade an explicitly selected private copy without modifying its history."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v12(connection)
            connection.execute(_schema_statement_for("kernel_completion_authority", KERNEL_SCHEMA_V13))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V13))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',13)")
            validate_kernel_schema_v13(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v13(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=13")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V13, _version=13, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v13_to_v14(connection):
    """Upgrade an explicitly selected private copy without inventing intents."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v13(connection)
            connection.execute(_schema_statement_for("kernel_completion_intents", KERNEL_SCHEMA_V14))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V14))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',14)")
            validate_kernel_schema_v14(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v14(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=14")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V14, _version=14, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v14_to_v15(connection):
    """Upgrade an explicit copy without inferring admissions for old claims."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v14(connection)
            connection.execute(_schema_statement_for("kernel_completion_admissions", KERNEL_SCHEMA_V15))
            for statement in ADMISSION_TRIGGERS.values():
                connection.execute(statement)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V15))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',15)")
            validate_kernel_schema_v15(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v15(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=15")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V15, _version=15, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v15_to_v16(connection):
    """Upgrade an explicit copy without inventing return observations."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v15(connection)
            connection.execute(_schema_statement_for("kernel_completion_delivery_authority", KERNEL_SCHEMA_V16))
            connection.execute(DELIVERY_AUTHORITY_TRIGGER)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V16))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',16)")
            validate_kernel_schema_v16(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v16(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=16")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V16, _version=16, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v16_to_v17(connection):
    """Copy upgrade; previous single-record returns do not gain a witness."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v16(connection)
            connection.execute(_schema_statement_for("kernel_completion_return_witness", KERNEL_SCHEMA_V17))
            connection.execute(RETURN_WITNESS_TRIGGER)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V17))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',17)")
            validate_kernel_schema_v17(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v17(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=17")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V17, _version=17, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v17_to_v18(connection):
    """Explicit copy migration; old completions acquire no witness."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v17(connection)
            connection.execute(_schema_statement_for("kernel_copied_legacy_witness", KERNEL_SCHEMA_V18))
            connection.execute(COPIED_LEGACY_TRIGGER)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V18))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',18)")
            validate_kernel_schema_v18(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v18(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=18")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V18, _version=18, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v18_to_v19(connection):
    """Explicit copy upgrade; earlier ACKs acquire no fabricated receipt."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v18(connection)
            connection.execute(_schema_statement_for("kernel_budget_sample_receipts", KERNEL_SCHEMA_V19))
            connection.execute(BUDGET_SAMPLE_RECEIPT_TRIGGER)
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta", KERNEL_SCHEMA_V19))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',19)")
            validate_kernel_schema_v19(connection)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def validate_kernel_schema_v19(connection):
    requirements = dict(SQL_REQUIREMENTS)
    requirements["kernel_schema_meta"] = ("check(component='execution_kernel')", "typeof(schema_version)='integer'andschema_version=19")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        names = {name for name in existing_table_names(connection) if name.startswith("kernel_")}
        validate_schema(connection, names, _schema_sql=KERNEL_SCHEMA_V19, _version=19, _requirements=requirements)
    finally:
        connection.row_factory = previous


def upgrade_kernel_schema_v19_to_v20(connection):
    """Explicit copy upgrade adding v20 execution/run foreign-key indexes."""
    if connection.in_transaction:
        raise RuntimeError("Kernel schema upgrade requires an idle connection")
    previous = connection.row_factory
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            validate_kernel_schema_v19(connection)
            for index_name in sorted(KERNEL_V20_INDEXES):
                connection.execute(_schema_statement_for(index_name))
            connection.execute("DROP TABLE kernel_schema_meta")
            connection.execute(_schema_statement_for("kernel_schema_meta"))
            connection.execute("INSERT INTO kernel_schema_meta VALUES('execution_kernel',20)")
            validate_schema(connection, KERNEL_TABLES)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
    finally:
        connection.row_factory = previous


def install_authorizer(connection: sqlite3.Connection):
    read_tables = KERNEL_TABLES | {"sqlite_master", "sqlite_schema"}
    insert_tables = {
        "kernel_budget_sample_receipts",
        "kernel_copied_legacy_witness",
        "kernel_completion_return_witness",
        "kernel_completion_delivery_authority",
        "kernel_completion_admissions",
        "kernel_completion_intents",
        "kernel_completion_authority",
        "kernel_lifecycle_retired",
        "kernel_lifecycle_producers", "kernel_lifecycle_outbox",
        "kernel_control_takeovers",
        "kernel_projection_declarations",
        "kernel_projection_receipts",
        "kernel_projection_requirements",
        "kernel_supervisor_obligations",
        "kernel_revision_content_pages",
        "kernel_resume_receipts",
        "kernel_activation_receipts",
        "kernel_initial_admission_bindings",
        "kernel_budget_policies",
        "kernel_budget_dependencies",
        "kernel_legacy_pending_commands",
        "kernel_legacy_import_pages",
        "kernel_legacy_imports",
        "kernel_revision_installs",
        "kernel_run_authorities",
        "kernel_control_pause_pages",
        "kernel_control_pause_receipts",
        "kernel_budget_samples",
        "kernel_run_controls",
        "kernel_managed_executions",
        "kernel_executions",
        "kernel_events",
        "kernel_result_outbox",
        "kernel_effects",
        "kernel_effect_events",
        "kernel_execution_limits",
        "kernel_supervision",
        "kernel_progress_keys",
    }
    update_columns = {
        "kernel_completion_authority": {"state", "decision_json"},
        "kernel_lifecycle_retired": {"attempt", "fence"},
        "kernel_lifecycle_producers": {"state", "slots"},
        "kernel_lifecycle_outbox": {"delivered", "payload_json"},
        "kernel_supervisor_obligations": {"resolution_json"},
        "kernel_run_authorities": {"revoked_at", "generation", "control_epoch", "principal", "expires_at"},
        "kernel_execution_limits": {"envelope_json", "parent_execution_id", "parent_attempt", "parent_fence", "depth",
            "entry_state", "entry_attempt", "entry_fence"},
        "kernel_supervision": {
            "attempt", "fence", "progress_revision", "progress_at", "episode_id",
            "policy_version", "episode_progress_revision",
        },
        "kernel_clock": {"watermark", "event_sequence"},
        "kernel_run_controls": {
            "control_epoch", "generation", "state", "claims_used",
        },
        "kernel_managed_executions": {"drain_allowed"},
        "kernel_executions": {
            "state", "attempt", "redelivery_count", "next_attempt_at", "lease_id",
            "lease_owner", "fence", "lease_expires_at", "started_at", "result_json",
            "recovery_effect_id", "recovery_target_state", "recovery_reason",
            "revision", "updated_at",
        },
        "kernel_result_outbox": {
            "state", "lease_id", "lease_owner", "fence", "attempts",
            "lease_expires_at", "next_attempt_at", "last_error_json", "revision",
            "updated_at",
        },
        "kernel_effects": {
            "state", "response_json", "lease_id", "claim_id", "attempt", "fence",
            "prepared_at", "committed_at", "indeterminate_at", "recovery_id",
            "recovery_decision", "resolved_at", "revision",
        },
    }
    denied = {
        sqlite3.SQLITE_ATTACH,
        sqlite3.SQLITE_DETACH,
        sqlite3.SQLITE_PRAGMA,
        sqlite3.SQLITE_ANALYZE,
        sqlite3.SQLITE_REINDEX,
        sqlite3.SQLITE_ALTER_TABLE,
        sqlite3.SQLITE_CREATE_INDEX,
        sqlite3.SQLITE_CREATE_TABLE,
        sqlite3.SQLITE_CREATE_TEMP_INDEX,
        sqlite3.SQLITE_CREATE_TEMP_TABLE,
        sqlite3.SQLITE_CREATE_TEMP_TRIGGER,
        sqlite3.SQLITE_CREATE_TEMP_VIEW,
        sqlite3.SQLITE_CREATE_TRIGGER,
        sqlite3.SQLITE_CREATE_VIEW,
        sqlite3.SQLITE_CREATE_VTABLE,
        sqlite3.SQLITE_DROP_INDEX,
        sqlite3.SQLITE_DROP_TABLE,
        sqlite3.SQLITE_DROP_TEMP_INDEX,
        sqlite3.SQLITE_DROP_TEMP_TABLE,
        sqlite3.SQLITE_DROP_TEMP_TRIGGER,
        sqlite3.SQLITE_DROP_TEMP_VIEW,
        sqlite3.SQLITE_DROP_TRIGGER,
        sqlite3.SQLITE_DROP_VIEW,
        sqlite3.SQLITE_DROP_VTABLE,
    }

    def authorize(
        action: int,
        first: Optional[str],
        second: Optional[str],
        database: Optional[str],
        _source: Optional[str],
    ) -> int:
        if action in denied:
            return sqlite3.SQLITE_DENY
        if action in {
            sqlite3.SQLITE_READ,
            sqlite3.SQLITE_INSERT,
            sqlite3.SQLITE_UPDATE,
            sqlite3.SQLITE_DELETE,
        }:
            trigger_reads = {
                'kernel_budget_sample_receipts_no_replace': 'kernel_budget_sample_receipts',
                'kernel_copied_legacy_witness_no_replace': 'kernel_copied_legacy_witness',
                'kernel_completion_return_witness_no_replace': 'kernel_completion_return_witness',
                'kernel_completion_delivery_authority_no_replace': 'kernel_completion_delivery_authority',
                'kernel_events_no_replace': 'kernel_events',
                'kernel_completion_admissions_no_replace': 'kernel_completion_admissions',
                'kernel_completion_intents_no_replace': 'kernel_completion_intents',
            }
            if (database != "main" or (_source is not None and not
                    (action == sqlite3.SQLITE_READ and trigger_reads.get(_source) == first))):
                return sqlite3.SQLITE_DENY
            if action == sqlite3.SQLITE_READ:
                allowed = first in read_tables
            elif action == sqlite3.SQLITE_INSERT:
                allowed = first in insert_tables
            elif action == sqlite3.SQLITE_UPDATE:
                allowed = second in update_columns.get(first or "", set())
            else:
                allowed = first in {"kernel_budget_samples", "kernel_lifecycle_producers", "kernel_lifecycle_outbox"}
            return sqlite3.SQLITE_OK if allowed else sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    connection.set_authorizer(authorize)
    return authorize
