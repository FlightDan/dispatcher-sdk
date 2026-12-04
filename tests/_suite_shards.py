"""Duration-balanced module sharding for the installed SDK test suite."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import re
import sys
import time
import unittest


_SHARD_SPEC_RE = re.compile(r"^([1-9][0-9]*)/([1-9][0-9]*)$")
DEFAULT_PER_CASE_SECONDS: tuple[float, float] = (0.30, 0.50)
PRIMARY_SHARD_HEAD_START_SECONDS: tuple[float, float] = (65.0, 85.0)

# Timing, scale, pressure, and opt-in real binary proxy E2E modules skipped in
# shared cloud CI when SDK_CI_SKIP_PERF_TESTS=1, while still included in
# default local unittest runs and runnable via `python -m tests._suite_shards --run-perf`.
LOCAL_PERF_AND_CONTENTION_MODULES: frozenset[str] = frozenset({
    "test_agent_proxy_backpressure_e2e",
    "test_observability_pressure_perf",
    "test_sliding_window_scale_perf",
    "test_wal_concurrency_perf",
})

# Measured average seconds per test case (linux_x64, windows_x64) from 0.8.2 CI
# artifacts (15509175233 and 15510796989). Unknown/new modules fall back to
# DEFAULT_PER_CASE_SECONDS and are balanced automatically.
PER_CASE_SECONDS: dict[str, tuple[float, float]] = {
    'test_admission_callback_progress': (0.0205, 0.0208),
    'test_adoption_inspection': (0.0207, 0.6949),
    'test_agent_app_callback_shutdown_barrier': (4.1975, 0.0002),
    'test_agent_app_close_deadline_contention': (0.4388, 0.7232),
    'test_agent_app_close_late_deadline': (0.3783, 0.2114),
    'test_agent_app_close_sqlite_writer_barrier': (0.6171, 1.425),
    'test_agent_app_commit_boundary': (0.7949, 1.2876),
    'test_agent_app_host_admission_race': (0.0778, 0.3078),
    'test_agent_app_late_close_thread_exit': (0.5773, 0.7513),
    'test_agent_app_quiescent_unknown_shutdown': (4.6565, 0.0002),
    'test_agent_app_shutdown_resource_barrier': (0.4064, 0.5472),
    'test_agent_app_workspace_quarantine_reopen': (3.7046, 0.0002),
    'test_agent_budget_atomic_charge': (0.0424, 0.1425),
    'test_agent_cleanup_probe_exit': (0.0046, 0.0066),
    'test_agent_dependency_close_barrier': (0.1711, 0.4167),
    'test_agent_file_backend_capability': (0.0006, 0.0005),
    'test_agent_file_bridge_path_race': (0.4283, 0.0001),
    'test_agent_native_activity_e2e': (0.0001, 0.0001),
    'test_agent_negative_observer_finalization': (0.0391, 0.1767),
    'test_agent_plan_run_creation': (0.0719, 0.2728),
    'test_agent_proxy_backpressure_e2e': (0.0001, 0.0001),
    'test_agent_pump_close_admission': (0.0003, 0.0003),
    'test_agent_pump_progress': (0.1949, 0.8552),
    'test_agent_pump_retirement_admission': (0.0582, 0.2312),
    'test_agent_root_cleanup_evidence': (0.0952, 0.1335),
    'test_agent_root_commit_attempt_identity': (0.0036, 0.0574),
    'test_agent_root_pending_handoff': (1.9664, 2.1415),
    'test_agent_runtime_failure_locations': (0.0003, 0.0003),
    'test_agent_settlement_startup': (0.086, 0.306),
    'test_agent_snapshot_close_admission': (0.0005, 0.0006),
    'test_agent_store_caller_deadline': (0.0438, 0.1903),
    'test_agent_token_budget': (1.3587, 1.183),
    'test_agent_tool_server_timer_start': (1.002, 1.0151),
    'test_agent_tool_server_worker_start': (1.0033, 1.0021),
    'test_agent_verifier_scenario_reuse': (0.0019, 0.0031),
    'test_agent_wait_dependency_deadline': (0.0207, 0.2955),
    'test_agent_wait_kernel_deadline': (0.1989, 0.9083),
    'test_agent_wait_unknown_completion': (1.2294, 1.3143),
    'test_agents_absolute_deadline': (0.3526, 1.5863),
    'test_agents_admission': (0.1259, 0.1364),
    'test_agents_app_shutdown': (2.8321, 3.9443),
    'test_agents_application': (0.3058, 1.24),
    'test_agents_atomic_planner': (0.0073, 0.1228),
    'test_agents_authority': (0.0003, 0.0003),
    'test_agents_bindings': (0.0003, 0.0002),
    'test_agents_capabilities': (0.0148, 0.0697),
    'test_agents_cli_signal_setup': (0.007, 0.0271),
    'test_agents_consumption_crash': (0.8437, 0.0001),
    'test_agents_control_operations_store': (0.0111, 0.137),
    'test_agents_control_reopen': (1.0215, 1.4563),
    'test_agents_control_tools': (0.8771, 2.9883),
    'test_agents_controller_failures': (0.3585, 2.0353),
    'test_agents_coordination': (0.668, 3.8024),
    'test_agents_coordination_limits': (0.8689, 5.0364),
    'test_agents_coordination_shutdown': (0.0086, 0.0096),
    'test_agents_dependency_app_hooks': (0.0125, 0.1629),
    'test_agents_dependency_consumer': (0.0161, 0.1555),
    'test_agents_dependency_delivery_store': (0.0172, 0.19),
    'test_agents_dependency_facts': (0.0064, 0.0932),
    'test_agents_dependency_host_driver': (0.0156, 0.1569),
    'test_agents_dependency_host_integration': (0.1535, 0.7399),
    'test_agents_dependency_host_primitives': (0.0085, 0.096),
    'test_agents_dependency_inspect_cli': (0.2036, 0.5479),
    'test_agents_dependency_mailbox_hooks': (0.008, 0.444),
    'test_agents_dependency_producer': (0.0073, 0.2756),
    'test_agents_dependency_startup': (0.0044, 0.0607),
    'test_agents_dependency_upgrade_cli': (0.1459, 0.2858),
    'test_agents_dependency_upgrade_host': (0.1618, 0.6376),
    'test_agents_dependency_upgrade_real_sdk': (0.2568, 0.3007),
    'test_agents_dependency_wakeup': (0.0087, 0.1449),
    'test_agents_expired_effect_entry': (1.7461, 1.7612),
    'test_agents_fallbacks': (0.002, 0.0029),
    'test_agents_fallbacks_integration': (0.1771, 0.7663),
    'test_agents_files': (0.0152, 0.001),
    'test_agents_goal': (0.2008, 3.0019),
    'test_agents_group_authority': (0.9667, 5.301),
    'test_agents_group_replay': (0.7164, 4.106),
    'test_agents_group_rework': (1.8346, 8.7921),
    'test_agents_group_rework_store': (0.0152, 0.1985),
    'test_agents_groups': (1.1458, 23.0308),
    'test_agents_groups_lifetime': (0.5674, 3.16),
    'test_agents_groups_store': (0.007, 0.1506),
    'test_agents_guard_handshake': (0.1231, 0.1258),
    'test_agents_host': (1.1718, 2.2966),
    'test_agents_host_competition': (1.7188, 0.0002),
    'test_agents_host_grants': (0.0838, 0.3718),
    'test_agents_host_lock': (0.0619, 0.0728),
    'test_agents_host_teardown_errors': (0.0748, 0.3157),
    'test_agents_initialization_cleanup': (0.0796, 0.2985),
    'test_agents_knowledge': (0.0218, 0.1081),
    'test_agents_native_capabilities': (0.0135, 0.001),
    'test_agents_native_guard': (0.1094, 0.0001),
    'test_agents_native_prelaunch': (0.0071, 0.1289),
    'test_agents_native_windows': (0.0001, 1.2359),
    'test_agents_negative_current_paths': (0.4401, 2.4029),
    'test_agents_null_defaults': (0.001, 0.0008),
    'test_agents_opencode': (0.3696, 0.3739),
    'test_agents_permissions': (0.2782, 1.6317),
    'test_agents_permissions_coordination': (0.3856, 2.4124),
    'test_agents_permissions_host': (0.3599, 0.8285),
    'test_agents_permissions_mailbox': (0.5114, 2.9969),
    'test_agents_permissions_store': (0.0073, 0.1664),
    'test_agents_reasoning': (0.0036, 0.0072),
    'test_agents_resource_admission': (0.5597, 2.0415),
    'test_agents_resource_ownership': (0.0582, 0.1776),
    'test_agents_resource_recovery': (0.9121, 1.7029),
    'test_agents_rework_route': (1.4196, 7.3296),
    'test_agents_service_cleanup': (3.278, 0.0002),
    'test_agents_service_instances': (0.5457, 0.0001),
    'test_agents_service_instances_store': (0.0102, 0.2167),
    'test_agents_service_session_key_conflicts': (0.0504, 0.3381),
    'test_agents_service_upgrade': (0.1503, 0.3201),
    'test_agents_services': (0.4991, 2.1975),
    'test_agents_services_store': (0.0165, 0.2302),
    'test_agents_shared_files': (0.0815, 0.0002),
    'test_agents_spec': (0.0302, 0.0232),
    'test_agents_startup_cancellation': (0.0144, 0.2033),
    'test_agents_store': (0.0085, 0.101),
    'test_agents_supervision': (0.8125, 1.8037),
    'test_agents_supervision_actions': (1.3665, 3.2368),
    'test_agents_task_instances': (0.548, 3.2472),
    'test_agents_task_instances_store': (0.0114, 0.2274),
    'test_agents_technical_retries': (3.0442, 3.9164),
    'test_agents_tool_cleanup_diagnostics': (0.4657, 0.7986),
    'test_agents_tool_startup_ownership': (0.1661, 0.8907),
    'test_agents_tools': (0.0396, 0.2507),
    'test_agents_triggers': (0.2995, 1.5461),
    'test_agents_triggers_store': (0.0053, 0.125),
    'test_agents_validation': (0.0002, 0.0002),
    'test_agents_windows_paths': (0.0001, 0.2975),
    'test_agents_worker_ownership': (0.0737, 0.0753),
    'test_agents_workspace_contention': (0.0001, 0.0001),
    'test_agents_workspace_ownership': (0.1658, 0.0001),
    'test_agents_workspaces': (0.8817, 0.0001),
    'test_agents_writable_files': (0.0016, 0.0001),
    'test_application': (0.2732, 0.7637),
    'test_application_budget': (0.0042, 0.1244),
    'test_application_budget_groups': (0.0321, 0.1566),
    'test_application_budget_scope_initialization': (0.016, 0.131),
    'test_application_budget_status': (0.0043, 0.1228),
    'test_bounded_kernel_control': (0.5659, 0.6263),
    'test_budget_capture_close_lifetime': (3.1326, 3.1513),
    'test_budget_clean_begin_refusal': (0.0286, 0.1499),
    'test_budget_clock_discovery_pairing': (0.001, 0.0009),
    'test_budget_expiry_projection_guard': (0.127, 0.3223),
    'test_budget_owner_registry': (0.252, 0.2514),
    'test_budget_sample_receipt_schema': (0.0571, 0.514),
    'test_budget_sample_receipts': (0.1481, 0.273),
    'test_budget_scan_runtime_handoff': (0.0003, 0.0003),
    'test_caller_control_deadline': (0.0153, 0.0531),
    'test_cancel_admission': (0.1338, 0.141),
    'test_cancel_durable_cleanup_handoff': (0.1736, 1.7051),
    'test_cancel_telemetry_order': (0.6809, 0.0002),
    'test_cancellation_report': (0.1941, 0.4434),
    'test_child_budget_admissions': (0.0258, 0.1907),
    'test_child_budget_declaration': (0.0169, 0.1277),
    'test_child_budget_receipt_retry': (0.1445, 0.2521),
    'test_child_call_concurrency': (0.4045, 2.7909),
    'test_child_clock_checkpoint': (0.7794, 0.7893),
    'test_child_completed_result_delivery': (3.3809, 0.7359),
    'test_child_completion_handoff': (2.2191, 2.2342),
    'test_child_completion_readonly': (0.3537, 0.3546),
    'test_child_delivery_diagnostics': (0.0654, 0.1043),
    'test_child_expired_clock_guard': (0.4642, 0.4737),
    'test_child_inspection_retry': (0.0575, 0.0597),
    'test_child_postclaim_failure': (0.3778, 0.0002),
    'test_child_preentry_settlement': (0.0225, 0.0277),
    'test_child_receipt_read': (0.3843, 0.3981),
    'test_child_result_clock_cleanup': (1.4596, 1.4614),
    'test_child_service_close_lifetime': (0.0681, 0.2959),
    'test_child_service_start_failure': (0.0259, 0.027),
    'test_child_storage_contention': (3.6145, 3.6412),
    'test_child_transaction_admission_retry': (0.0298, 0.1832),
    'test_child_wait_backoff': (0.0003, 0.0003),
    'test_cleanup_unknown_proxy_diagnostic': (0.0005, 0.0037),
    'test_command_absolute_deadline': (0.1918, 0.5204),
    'test_completion_admission': (0.023, 0.193),
    'test_completion_authority_schema': (0.0355, 0.2657),
    'test_completion_clock': (0.0591, 0.0589),
    'test_completion_delivery_authority_v16': (0.0301, 0.1725),
    'test_completion_global_pending_guard': (0.129, 0.25),
    'test_completion_global_sampling_scope': (0.0602, 0.0641),
    'test_completion_inflight_writer_order': (0.1174, 0.1939),
    'test_completion_intent_registration': (0.0198, 0.1496),
    'test_completion_late_commit_receipt': (3.1001, 3.1117),
    'test_completion_observation': (0.0261, 0.0285),
    'test_completion_pending_return_retry': (0.1434, 0.2581),
    'test_completion_reader_lifetime': (0.4188, 0.4229),
    'test_completion_reservation_lifetime': (0.008, 0.0721),
    'test_completion_reservation_retry_reset': (0.0154, 0.1197),
    'test_completion_return_late_decision': (2.4118, 2.4734),
    'test_completion_snapshot_guard_order': (0.0257, 0.0297),
    'test_completion_unknown_authority_recovery': (0.026, 0.22),
    'test_completion_unresolved_budget_marker': (0.0269, 0.199),
    'test_completion_wrapped_restart': (0.3469, 0.3837),
    'test_content': (0.017, 0.0137),
    'test_context_budget_observation': (0.0018, 0.0019),
    'test_context_journal_attachment': (0.0782, 0.0824),
    'test_control_lock_acquire_interrupt': (0.0263, 0.0616),
    'test_control_takeover_foundation': (0.0663, 0.5787),
    'test_copied_legacy_recovery_authority': (0.0211, 0.1413),
    'test_copied_legacy_terminal_readback': (0.0218, 0.1158),
    'test_cross_store_cancel_resume_race': (0.0255, 0.2638),
    'test_current_binding_recovery': (0.1882, 0.2102),
    'test_delivery_decision_guard_admission': (0.0001, 0.0001),
    'test_delivery_reconciliation': (0.0387, 0.2943),
    'test_delivery_reconciliation_borrowed': (0.0255, 0.2101),
    'test_diagnostics': (0.0201, 0.1392),
    'test_dispatch_permits': (0.042, 0.3465),
    'test_durability': (0.0023, 0.0193),
    'test_effect_failure_diagnostics': (0.0711, 0.1494),
    'test_effect_guarded_crash': (0.5302, 0.5966),
    'test_effect_reprepare': (0.0208, 0.1657),
    'test_entry_ack_atomic_cutoff': (0.0169, 0.1317),
    'test_entry_capture_ack_race': (0.6422, 0.639),
    'test_entry_preparation_timestamp': (0.204, 0.4035),
    'test_entry_publication_sampling': (0.0938, 0.1063),
    'test_entry_reprepare_pending': (0.0167, 0.1504),
    'test_entry_sampling_contention': (3.8357, 3.9517),
    'test_exact_supervisor_handoff_inspection': (0.0451, 0.4862),
    'test_execution_budget': (0.0093, 0.0102),
    'test_execution_kernel_v2_contracts': (0.0008, 0.0007),
    'test_execution_kernel_v2_p1': (0.2361, 0.2623),
    'test_execution_kernel_v2_runtime': (0.6908, 0.2199),
    'test_execution_kernel_v2_sqlite': (0.017, 0.1444),
    'test_execution_kernel_v3_managed_gate': (0.0347, 0.2767),
    'test_execution_origins': (0.0515, 0.1994),
    'test_external_projection_foundation': (0.0252, 0.4406),
    'test_external_projection_process_receipts': (0.5283, 0.8866),
    'test_g06_metered_proxy_local': (0.7534, 0.7552),
    'test_g06_native_evidence_offline': (0.2133, 0.0019),
    'test_g06_native_identity_observer': (0.0002, 0.0001),
    'test_g06_proxy_observer': (0.0023, 0.0032),
    'test_g06_stream_observer': (0.0004, 0.0003),
    'test_g06_synthetic_entry': (1.2213, 0.0001),
    'test_g17_grant_observer_integration': (0.2862, 1.5338),
    'test_graph_file_evidence': (0.0013, 0.0001),
    'test_group_native_cleanup_evidence': (0.0003, 0.0002),
    'test_guarded_admission_cutoff_race': (0.081, 0.0841),
    'test_guarded_budget_local_projection': (0.0079, 0.0199),
    'test_guarded_queue_routing': (0.0286, 0.0429),
    'test_handler_bindings': (0.0076, 0.0607),
    'test_handler_entry_authority': (0.181, 0.1801),
    'test_handler_entry_contention': (0.204, 0.2225),
    'test_host_blocked_executor_construction': (0.046, 0.046),
    'test_host_inline_start_cleanup': (0.1896, 0.1936),
    'test_host_launcher_admission_retry': (0.0316, 0.0392),
    'test_host_launcher_deadline': (0.0209, 0.0248),
    'test_host_launcher_lifetime': (0.0563, 0.0098),
    'test_host_prestart_shutdown': (0.0451, 0.0482),
    'test_host_runtime_stop_resolution': (0.1003, 0.1097),
    'test_host_start_failure_owner_race': (0.1021, 0.0976),
    'test_host_start_stop_constructor_failure': (0.0045, 0.0034),
    'test_host_stop_deadline_handoffs': (0.1243, 0.1262),
    'test_host_stop_owner_handoff_interrupt': (0.0015, 0.0015),
    'test_host_stop_report': (0.0214, 0.0231),
    'test_hybrid_orchestrator_agents': (2.0251, 5.264),
    'test_inbox_background_readiness': (0.073, 0.2134),
    'test_interrupted_fact_idempotency': (0.082, 0.6084),
    'test_kernel_cancel_before_accept': (0.0406, 0.2501),
    'test_kernel_commit_connection_fence': (0.0153, 0.1195),
    'test_kernel_pause_schema': (0.0666, 0.0493),
    'test_kernel_read_progress_ownership': (0.0905, 0.1745),
    'test_kernel_transaction_connection_ownership': (0.0119, 0.0566),
    'test_legacy_context_budget_registration': (0.0158, 0.1223),
    'test_legacy_entry_admission_retry': (0.1009, 0.1013),
    'test_legacy_live_invocation_timeout': (0.9806, 0.9711),
    'test_legacy_membership_gate': (0.0507, 0.1997),
    'test_legacy_published_timeout_gate': (0.1097, 0.121),
    'test_legacy_schema_split_store_lifecycle': (0.5985, 2.4114),
    'test_legacy_thread_return_arbitration': (1.6579, 1.6723),
    'test_lifecycle_authorization': (0.0292, 0.4348),
    'test_lifecycle_delivery_batch': (0.128, 0.3109),
    'test_lifecycle_generation_retirement': (0.0443, 0.2986),
    'test_lifecycle_journal_handoff': (1.2796, 1.5095),
    'test_lifecycle_managed_receiver_integration': (0.0223, 0.1857),
    'test_lifecycle_outbox_multiprocess': (0.2102, 0.1832),
    'test_linux_pipe_snapshot': (0.0078, 0.0001),
    'test_live_effect_inspection': (0.1458, 1.1957),
    'test_maintenance': (0.0307, 0.0486),
    'test_maintenance_fork_participant': (0.0501, 0.0001),
    'test_managed_apply_control': (0.0233, 0.2219),
    'test_managed_children_capacity': (0.0344, 0.2265),
    'test_managed_contracts': (0.0004, 0.0003),
    'test_managed_entry_cancel_handoff': (2.2397, 2.4048),
    'test_managed_full_path_regression': (0.8636, 0.0002),
    'test_managed_kernel_gate': (0.0374, 0.316),
    'test_managed_legacy_policy_integration': (0.5502, 0.0002),
    'test_managed_orchestrator': (0.0258, 0.2184),
    'test_managed_revision_preview': (0.0003, 0.0002),
    'test_managed_runtime_cleanup': (0.3533, 0.0001),
    'test_managed_stall_notice_recovery': (7.3063, 0.0001),
    'test_managed_stall_supervisor': (1.1146, 1.1634),
    'test_managed_unsubmitted_timeout': (1.1565, 1.5419),
    'test_marked_completion_authority': (0.0266, 0.2017),
    'test_migration_foreign_keys': (0.058, 0.5191),
    'test_monitor_effect_gate_contention': (2.0777, 2.6463),
    'test_monitor_effect_recovery_guards': (0.1614, 0.268),
    'test_monitor_retry_receipt': (0.0159, 0.019),
    'test_monitor_timeout_authority': (1.3356, 1.8285),
    'test_native_admission_deadline': (0.7387, 0.0002),
    'test_native_bootstrap_error_delivery': (0.2206, 0.0001),
    'test_native_budget_capture': (0.2155, 0.2098),
    'test_native_enclosing_cleanup': (0.5473, 0.0001),
    'test_native_entry_cutoff': (0.0062, 0.006),
    'test_native_settlement_hard_exit': (0.5527, 0.0002),
    'test_native_supervisor_retention': (0.0005, 0.0006),
    'test_notification_collection_readiness': (0.0502, 0.3776),
    'test_notification_inbox': (0.0245, 0.2577),
    'test_notification_writer_admission': (0.0888, 0.1021),
    'test_observability_application': (0.3896, 0.5379),
    'test_observability_native_acceptance': (2.1252, 2.1979),
    'test_observability_pressure': (1.5, 1.5),
    'test_observability_pressure_perf': (6.8, 6.9),
    'test_observability_runtime_integration': (0.3542, 0.3797),
    'test_observation_driver_close': (0.1005, 0.7214),
    'test_observation_flush_anchor': (0.4163, 0.4199),
    'test_observation_journal': (0.0356, 0.0347),
    'test_observation_processes': (0.0411, 0.017),
    'test_observation_read_admission': (0.1078, 0.2074),
    'test_observation_replay_interrupt': (0.0607, 0.0938),
    'test_observation_transaction_result': (0.0078, 0.0202),
    'test_observe_pending_lock_budget': (0.0348, 0.2372),
    'test_opencode_event_prompt_scope': (0.0004, 0.0003),
    'test_opencode_native_cleanup_errors': (0.0049, 0.0271),
    'test_opencode_proxy_startup_ownership': (0.2018, 0.2034),
    'test_opencode_socket_ownership': (0.0009, 0.0044),
    'test_opencode_workdir_retry': (0.3506, 0.0001),
    'test_opensandbox_adapter': (0.007, 0.0074),
    'test_orchestrator_caller_deadline': (0.0388, 0.1436),
    'test_orchestrator_control_takeover': (0.0243, 0.2696),
    'test_orchestrator_create_replay_read': (0.0351, 0.2081),
    'test_orchestrator_host_entry_handoff': (0.0194, 0.0133),
    'test_orchestrator_host_start_handoff': (0.0177, 0.0223),
    'test_orchestrator_initialization_cleanup': (0.01, 0.0109),
    'test_orchestrator_sync_handoff': (0.0308, 0.2728),
    'test_orchestrator_sync_read': (0.0446, 0.2414),
    'test_orchestrator_v5_upgrade': (0.0681, 1.4929),
    'test_orphan_sampling_real_path': (0.0165, 0.1383),
    'test_orphan_sampling_recovery': (0.0104, 0.1064),
    'test_orphan_sampling_recovery_legacy': (0.0105, 0.0951),
    'test_owned_completion_observer': (0.0015, 0.002),
    'test_owned_return_control_lock_retry': (0.3512, 0.4669),
    'test_owned_unknown_handler_fact': (0.1681, 0.6285),
    'test_parent_budget_floor': (0.4353, 0.0001),
    'test_parent_cancel_verifier_admission': (0.0002, 0.0002),
    'test_participation_cleanup_receipt': (0.0443, 0.1964),
    'test_pending_settlement_contention': (2.3052, 2.8356),
    'test_pit_of_success_guardrails': (0.3963, 1.4544),
    'test_posix_supervisor_cleanup_receipt': (0.0101, 0.1342),
    'test_posix_supervisor_kernel_cleanup': (0.0169, 0.0001),
    'test_preentry_monitor_timeout': (0.235, 0.3527),
    'test_process_bootstrap_diagnostic': (0.0028, 0.0001),
    'test_process_cleanup_boundaries': (0.9661, 0.0001),
    'test_process_clone_cleanup': (0.5674, 0.0001),
    'test_process_invalid_handler_result': (0.0897, 0.0001),
    'test_process_parent_checkpoint_owner': (1.2263, 0.0001),
    'test_projection_comparison': (0.0116, 0.3415),
    'test_projection_consumer': (0.0904, 0.2407),
    'test_projection_json': (0.262, 0.3906),
    'test_projection_scope_gate': (0.0116, 0.1348),
    'test_projection_storage': (0.0278, 0.1529),
    'test_provenance': (0.0356, 0.2929),
    'test_proxy_partial_constructor_ownership': (0.5019, 0.5023),
    'test_proxy_worker_start_ownership': (0.2033, 0.1949),
    'test_received_budget_checkpoint': (0.5008, 0.5325),
    'test_received_budget_owner_identity': (0.0142, 0.1286),
    'test_recover_supervisor_obligation_diagnostics': (0.0245, 0.2067),
    'test_recovery_pending_fair_pagination': (0.5664, 10.2268),
    'test_release_candidate': (0.0012, 0.0013),
    'test_reopen_run': (0.0588, 0.3721),
    'test_request_results': (0.0337, 0.1867),
    'test_result_serialization_deadline': (2.3063, 0.0002),
    'test_retention': (0.0426, 0.2002),
    'test_return_expiry_observation': (1.4328, 0.9082),
    'test_run_diagnostics': (0.038, 0.235),
    'test_run_history': (0.0795, 0.493),
    'test_runtime_bindings': (0.0371, 0.1484),
    'test_runtime_budget_outcomes': (0.5654, 0.631),
    'test_runtime_budget_settlement': (0.0176, 0.0234),
    'test_runtime_capture_ack_regression': (0.0378, 0.0251),
    'test_runtime_captured_checkpoint_recovery': (0.293, 0.0002),
    'test_runtime_child_admission_deadline': (0.0931, 0.1443),
    'test_runtime_child_sampling_admission': (0.0882, 0.2304),
    'test_runtime_completion_inflight_writer_order': (0.1604, 0.4858),
    'test_runtime_completion_late_handoff_receipt_order': (0.2642, 0.7089),
    'test_runtime_completion_owner_cleanup': (1.686, 3.5974),
    'test_runtime_completion_proof_budget_wrap': (0.2197, 0.7128),
    'test_runtime_cross_execution_completion_guard': (0.1409, 1.2009),
    'test_runtime_deadline_envelopes': (0.5133, 0.4222),
    'test_runtime_delivery_storage_lifetime': (2.1461, 2.7528),
    'test_runtime_delivery_v8_integration': (0.6823, 1.4496),
    'test_runtime_diagnostic_close': (0.5265, 0.661),
    'test_runtime_durable_retry_process': (0.5377, 0.0002),
    'test_runtime_entry_failure_diagnostics': (0.0007, 0.0009),
    'test_runtime_failure_handoff': (1.0028, 2.2288),
    'test_runtime_handler_authority': (0.4242, 0.664),
    'test_runtime_handler_return_before_effect_collection': (2.3691, 2.855),
    'test_runtime_host': (0.2857, 0.3228),
    'test_runtime_host_cancel_tree': (0.6261, 0.0001),
    'test_runtime_host_close_barrier': (0.0606, 0.0632),
    'test_runtime_host_coordinator_diagnostic_interrupt': (0.0016, 0.0018),
    'test_runtime_host_final_flush_attribution': (0.0234, 0.0324),
    'test_runtime_host_final_pump_diagnostic': (0.0234, 0.0341),
    'test_runtime_host_join_entry': (0.1517, 0.1562),
    'test_runtime_host_notification_handoff': (0.3625, 0.4149),
    'test_runtime_host_process_exit_contract': (0.5988, 0.6149),
    'test_runtime_host_start_resolution_wait': (0.0019, 0.002),
    'test_runtime_host_start_stop_races': (0.002, 0.0019),
    'test_runtime_host_unconfirmed_start_stop': (0.0125, 0.0137),
    'test_runtime_identity': (0.0865, 0.1397),
    'test_runtime_large_handoff_retry': (0.4687, 0.0001),
    'test_runtime_legacy_clock_order': (0.1157, 0.6543),
    'test_runtime_managed_delivery_crash': (0.4193, 0.5382),
    'test_runtime_managed_delivery_fresh': (0.2472, 0.4795),
    'test_runtime_monitor_timeout_recovery': (0.9823, 1.4732),
    'test_runtime_monitor_unknown_error': (0.1273, 0.5955),
    'test_runtime_nested_cancel_process': (0.194, 0.0001),
    'test_runtime_nested_capacity_process': (0.9578, 0.0001),
    'test_runtime_nested_split_pause_process': (2.101, 0.0001),
    'test_runtime_observation_cleanup': (2.136, 2.13),
    'test_runtime_owned_completion_contention': (0.6637, 1.2115),
    'test_runtime_pending_handoff_ownership': (1.0053, 1.385),
    'test_runtime_postprocess_diagnostics': (0.406, 1.5093),
    'test_runtime_published_outcome_monitor_race': (5.119, 5.1411),
    'test_runtime_return_observation_boundary': (0.0363, 0.274),
    'test_runtime_service_start_failure': (0.0186, 0.0635),
    'test_runtime_settlement': (0.8362, 0.7733),
    'test_runtime_settlement_initialization': (0.0663, 0.5605),
    'test_runtime_submit_interruption_ownership': (1.2299, 1.5656),
    'test_runtime_supervisor_settlement_handoff': (0.0353, 0.1616),
    'test_runtime_unknown_completion_monitor_order': (0.449, 1.2219),
    'test_runtime_worker_authority_transport': (0.0589, 0.0007),
    'test_sampling_refusal': (0.1221, 0.1355),
    'test_sandbox_runtime': (0.5354, 0.749),
    'test_script_output_observation': (1.0009, 1.0495),
    'test_script_output_recovery': (0.0568, 0.0723),
    'test_sdk081_unified_audit_fixes': (0.1347, 0.6693),
    'test_sdk_command_delivery': (0.055, 1.6112),
    'test_sdk_convenience': (0.2365, 0.2039),
    'test_sdk_notifications': (0.1187, 1.9547),
    'test_sdk_orchestrator': (0.1071, 2.0697),
    'test_sdk_orchestrator_host': (0.018, 0.0204),
    'test_sdk_recovery': (0.5498, 2.2013),
    'test_sdk_results': (0.0284, 0.4789),
    'test_sdk_script_wakeup_e2e': (1.9817, 0.0003),
    'test_sdk_scripts': (1.3671, 0.5265),
    'test_serialized_budget_capture': (0.0976, 0.2129),
    'test_serialized_return_receipt_order': (0.1539, 0.2647),
    'test_serialized_return_sampler_admission': (0.0597, 0.2503),
    'test_settlement_activation_diagnostics': (0.0743, 0.4556),
    'test_settlement_copy_rebind': (0.16, 0.2337),
    'test_settlement_delivery_proof': (0.062, 0.3094),
    'test_settlement_effect_recovery_authority': (0.0404, 0.3021),
    'test_settlement_empty_poll': (0.0194, 0.0782),
    'test_settlement_fresh_provenance': (0.0737, 0.1366),
    'test_settlement_intent_activation': (0.1103, 0.2201),
    'test_settlement_journal': (0.0336, 0.0384),
    'test_settlement_legacy_copy_ownership': (0.0275, 0.4769),
    'test_settlement_lifecycle_receipts': (0.1691, 0.3904),
    'test_settlement_operation_observer': (0.0042, 0.0049),
    'test_settlement_preentry_intents': (0.0326, 0.1777),
    'test_settlement_readonly_legacy_compat': (0.003, 0.0093),
    'test_settlement_recovery_cursor': (0.0264, 0.2247),
    'test_settlement_selected_consumers': (0.0415, 1.1889),
    'test_settlement_split_foundation': (0.0205, 0.1629),
    'test_settlement_split_pending': (0.0231, 0.297),
    'test_settlement_v2_writer_refusal': (0.0856, 0.2306),
    'test_settlement_v8_legacy_provenance': (0.0222, 0.2528),
    'test_sliding_window_lifecycle': (0.6, 1.0),
    'test_sliding_window_scale_perf': (5.8, 7.5),
    'test_split_store_process_adoption': (1.4281, 4.1232),
    'test_split_store_scoped_process_lifecycle': (1.0662, 0.0002),
    'test_split_store_takeover_integration': (0.1204, 2.6301),
    'test_sqlite_contention': (0.0581, 0.2097),
    'test_sqlite_initialization_cleanup': (0.2117, 0.2479),
    'test_stall_supervision': (0.1101, 0.1292),
    'test_stall_supervision_import': (0.266, 0.313),
    'test_stall_supervisor_start_failure': (0.0308, 0.0359),
    'test_state_storage': (0.4314, 2.1977),
    'test_storage_activation': (0.0863, 0.3706),
    'test_storage_connection': (0.01, 0.0408),
    'test_storage_migration': (0.1439, 1.3299),
    'test_storage_participation_close': (0.0918, 0.1398),
    'test_storage_preflight': (0.0209, 0.1164),
    'test_storage_schema_trigger_preflight': (0.1104, 0.6763),
    'test_storage_snapshots': (0.0227, 0.2361),
    'test_storage_usage': (0.004, 0.0557),
    'test_stream_telemetry_lifetime': (0.0481, 0.0537),
    'test_streamed_install': (0.0311, 0.638),
    'test_strict_control_deadline': (0.122, 0.237),
    'test_subprocess_pipe_diagnostics': (0.3032, 0.0095),
    'test_supervision_control': (0.0326, 0.2459),
    'test_supervision_resource_verifier_evidence': (0.0148, 0.0234),
    'test_supervisor_capture_alarm_deferral': (0.2886, 0.0001),
    'test_supervisor_cleanup_scan': (0.0999, 0.3737),
    'test_supervisor_obligation_gate': (0.0706, 0.5225),
    'test_supervisor_outcome_handoff': (0.0776, 0.0223),
    'test_supervisor_result_reconciliation': (0.8155, 0.9318),
    'test_task_submission': (0.0522, 2.0861),
    'test_thread_collection_capacity': (0.607, 0.6152),
    'test_thread_preentry_monitor_timeout': (0.1544, 0.2505),
    'test_thread_preentry_refusal_gating': (1.95, 2.0474),
    'test_thread_return_fence': (2.5704, 2.9973),
    'test_tool_server_close_ownership': (0.4417, 0.4623),
    'test_tool_server_construction_ownership': (0.0187, 0.0234),
    'test_transport_stream_audit': (0.8375, 1.0144),
    'test_unavailable_handler_children': (0.5442, 0.7132),
    'test_uncaptured_alarm_receipt': (0.1789, 0.0002),
    'test_uncaptured_worker_exit': (0.1566, 0.3064),
    'test_wait_observation_persistence': (0.0336, 0.0403),
    'test_wal_concurrency_and_readonly_budget': (0.15, 0.35),
    'test_wal_concurrency_perf': (0.65, 1.3),
    'test_wave1_audit_regressions': (0.1632, 0.8147),
    'test_wave2_audit_regressions': (0.0935, 0.3178),
    'test_wave3_dx_cli': (0.3457, 1.2954),
    'test_windows_budget_floor': (0.0019, 0.0048),
    'test_windows_runtime': (0.0354, 0.4042),
    'test_work_availability': (0.0605, 2.509),
}


def parse_shard_spec(raw: str | None) -> tuple[int, int] | None:
    """Parse SDK_INSTALLED_SUITE_SHARD into (shard_index, total_shards)."""
    if raw is None or raw == "":
        return None
    if raw in {"1", "2"}:
        return (int(raw), 2)
    match = _SHARD_SPEC_RE.fullmatch(raw)
    if match is None:
        raise ValueError(f"invalid installed-suite shard: {raw!r}")
    shard_index, total_shards = int(match.group(1)), int(match.group(2))
    if not (1 <= shard_index <= total_shards <= 32):
        raise ValueError(f"invalid installed-suite shard: {raw!r}")
    return (shard_index, total_shards)


def _iter_leaves(item: unittest.TestSuite | unittest.TestCase) -> list[unittest.TestCase]:
    leaves: list[unittest.TestCase] = []
    stack: list[unittest.TestSuite | unittest.TestCase] = [item]
    while stack:
        current = stack.pop()
        if isinstance(current, unittest.TestSuite):
            stack.extend(reversed(list(current)))
        else:
            leaves.append(current)
    return leaves


def _leaf_module(leaf: unittest.TestCase) -> str:
    parts = leaf.id().split(".")
    if parts[:2] == ["unittest", "loader"] and len(parts) >= 4:
        return parts[3]
    if parts[0] == "tests" and len(parts) >= 2:
        return parts[1]
    return parts[0]


def estimate_item_seconds(item: unittest.TestSuite | unittest.TestCase, *, os_name: str = os.name) -> float:
    platform_idx = 1 if os_name == "nt" else 0
    leaves = _iter_leaves(item)
    if not leaves:
        return 0.05
    total = sum(
        PER_CASE_SECONDS.get(_leaf_module(leaf), DEFAULT_PER_CASE_SECONDS)[platform_idx]
        for leaf in leaves
    )
    return max(0.05, round(total, 4))


def plan_shards(
    suite: unittest.TestSuite,
    total_shards: int,
    *,
    os_name: str = os.name,
) -> tuple[list[unittest.TestSuite], list[float], float]:
    """Deterministically assign top-level discovered module suites across shards via LPT."""
    if type(total_shards) is not int or not (1 <= total_shards <= 32):
        raise ValueError(f"invalid shard count: {total_shards!r}")
    items = list(suite)
    if total_shards == 1:
        total_weight = round(sum(estimate_item_seconds(it, os_name=os_name) for it in items), 4)
        return ([unittest.TestSuite(items)], [total_weight], 0.0)
    if len(items) < total_shards:
        raise ValueError(f"cannot split {len(items)} suite items into {total_shards} shards")

    weighted = [
        (idx, item, estimate_item_seconds(item, os_name=os_name))
        for idx, item in enumerate(items)
    ]
    platform_idx = 1 if os_name == "nt" else 0
    base_head_start = PRIMARY_SHARD_HEAD_START_SECONDS[platform_idx]
    total_suite_weight = sum(weight for _, _, weight in weighted)
    head_start = (
        base_head_start
        if (total_suite_weight >= base_head_start * total_shards * 2 and len(items) >= total_shards * 4)
        else 0.0
    )

    bin_loads = [head_start if i == 0 else 0.0 for i in range(total_shards)]
    bins: list[list[tuple[int, unittest.TestSuite | unittest.TestCase]]] = [[] for _ in range(total_shards)]
    ordered = sorted(weighted, key=lambda entry: (-entry[2], entry[0]))
    for pos, (idx, item, weight) in enumerate(ordered):
        remaining = len(ordered) - pos
        empty_bins = [b for b in range(total_shards) if not bins[b]]
        candidates = empty_bins if remaining == len(empty_bins) else range(total_shards)
        target = min(candidates, key=lambda b: (round(bin_loads[b], 4), len(bins[b]), b))
        bin_loads[target] += weight
        bins[target].append((idx, item))

    for bucket in bins:
        bucket.sort(key=lambda pair: pair[0])

    assigned_indices = [idx for bucket in bins for idx, _ in bucket]
    if len(assigned_indices) != len(items) or sorted(assigned_indices) != list(range(len(items))):
        raise AssertionError("suite shard partition failed completeness invariant")

    shard_suites = [unittest.TestSuite([item for _, item in bucket]) for bucket in bins]
    return (shard_suites, [round(load, 4) for load in bin_loads], head_start)


def partition_suite(
    suite: unittest.TestSuite,
    shard_spec: str,
    *,
    os_name: str = os.name,
) -> unittest.TestSuite:
    """Return the TestSuite slice for the requested shard spec (e.g. '1/2', '3/4')."""
    parsed = parse_shard_spec(shard_spec)
    if parsed is None:
        raise ValueError(f"invalid installed-suite shard: {shard_spec!r}")
    shard_index, total_shards = parsed
    shard_suites, _, _ = plan_shards(suite, total_shards, os_name=os_name)
    return shard_suites[shard_index - 1]


def filter_ci_suite(suite: unittest.TestSuite) -> unittest.TestSuite:
    """Exclude performance/contention modules that belong to dedicated local runs."""
    kept: list[unittest.TestSuite | unittest.TestCase] = []
    for item in suite:
        mods = {_leaf_module(leaf) for leaf in _iter_leaves(item)}
        if mods and mods <= LOCAL_PERF_AND_CONTENTION_MODULES:
            continue
        kept.append(item)
    return unittest.TestSuite(kept)


def select_perf_suite(suite: unittest.TestSuite) -> unittest.TestSuite:
    """Select only the performance/contention modules for dedicated local runs."""
    selected: list[unittest.TestSuite | unittest.TestCase] = []
    for item in suite:
        mods = {_leaf_module(leaf) for leaf in _iter_leaves(item)}
        if mods and mods <= LOCAL_PERF_AND_CONTENTION_MODULES:
            selected.append(item)
    return unittest.TestSuite(selected)


class _RecordedTextTestResult(unittest.TextTestResult):
    def __init__(self, stream, descriptions, verbosity):
        super().__init__(stream, descriptions, verbosity)
        self._case_starts: dict[str, float] = {}
        self.case_records: dict[str, dict[str, object]] = {}

    def startTest(self, test):
        self._case_starts[test.id()] = time.monotonic()
        super().startTest(test)

    def _elapsed(self, test) -> float:
        started = self._case_starts.get(test.id())
        return round(0.0 if started is None else max(0.0, time.monotonic() - started), 6)

    def addSuccess(self, test):
        super().addSuccess(test)
        self.case_records[test.id()] = {
            "id": test.id(),
            "status": "passed",
            "elapsed_seconds": self._elapsed(test),
            "detail": None,
        }

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self.case_records[test.id()] = {
            "id": test.id(),
            "status": "skipped",
            "elapsed_seconds": self._elapsed(test),
            "detail": reason,
        }

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.case_records[test.id()] = {
            "id": test.id(),
            "status": "failed",
            "elapsed_seconds": self._elapsed(test),
            "detail": self._exc_info_to_string(err, test),
        }

    def addError(self, test, err):
        super().addError(test, err)
        self.case_records[test.id()] = {
            "id": test.id(),
            "status": "error",
            "elapsed_seconds": self._elapsed(test),
            "detail": self._exc_info_to_string(err, test),
        }

    def addExpectedFailure(self, test, err):
        super().addExpectedFailure(test, err)
        self.case_records[test.id()] = {
            "id": test.id(),
            "status": "expected_failure",
            "elapsed_seconds": self._elapsed(test),
            "detail": self._exc_info_to_string(err, test),
        }

    def addUnexpectedSuccess(self, test):
        super().addUnexpectedSuccess(test)
        self.case_records[test.id()] = {
            "id": test.id(),
            "status": "unexpected_success",
            "elapsed_seconds": self._elapsed(test),
            "detail": None,
        }


def _sdk_version() -> str:
    from dispatcher_sdk import _version

    return str(_version.SOURCE_VERSION)


def _build_perf_report(
    result: _RecordedTextTestResult,
    *,
    started_at: str,
    finished_at: str,
    elapsed_seconds: float,
) -> dict[str, object]:
    import dispatcher_sdk

    cases = list(result.case_records.values())
    passed = sum(1 for item in cases if item["status"] in ("passed", "expected_failure"))
    return {
        "sdk_version": _sdk_version(),
        "sdk_file": str(Path(dispatcher_sdk.__file__).resolve()),
        "python_version": platform.python_version(),
        "python_executable": sys.executable,
        "platform": sys.platform,
        "started_at": started_at,
        "finished_at": finished_at,
        "elapsed_seconds": round(elapsed_seconds, 6),
        "modules": sorted(LOCAL_PERF_AND_CONTENTION_MODULES),
        "tests_run": result.testsRun,
        "passed": passed,
        "skipped": len(result.skipped),
        "failures": len(result.failures),
        "errors": len(result.errors) + len(result.unexpectedSuccesses),
        "ok": result.wasSuccessful(),
        "cases": cases,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect or run the local performance/contention SDK test tier."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--list-perf",
        action="store_true",
        help="Print sorted module names skipped in CI under SDK_CI_SKIP_PERF_TESTS=1.",
    )
    group.add_argument(
        "--run-perf",
        action="store_true",
        help="Run only the local performance/contention test modules.",
    )
    parser.add_argument(
        "--json-report",
        default=None,
        help="Optional path to write a structured JSON report when running --run-perf.",
    )
    args = parser.parse_args(argv)
    if args.list_perf:
        if args.json_report is not None:
            parser.error("--json-report can only be used with --run-perf")
        for name in sorted(LOCAL_PERF_AND_CONTENTION_MODULES):
            print(name)
        return 0
    tests_dir = Path(__file__).resolve().parent
    discovered = unittest.defaultTestLoader.discover(str(tests_dir))
    perf_suite = select_perf_suite(discovered)
    if perf_suite.countTestCases() == 0:
        raise RuntimeError("performance/contention test discovery returned no tests")
    started_at = datetime.now(timezone.utc).isoformat()
    started_mono = time.monotonic()
    runner = unittest.TextTestRunner(verbosity=2, resultclass=_RecordedTextTestResult)
    result = runner.run(perf_suite)
    elapsed_seconds = time.monotonic() - started_mono
    finished_at = datetime.now(timezone.utc).isoformat()
    if args.json_report is not None:
        report_path = Path(args.json_report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        payload = _build_perf_report(
            result,
            started_at=started_at,
            finished_at=finished_at,
            elapsed_seconds=elapsed_seconds,
        )
        report_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
