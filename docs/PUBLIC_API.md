# Public API Reference (`0.9.0.dev2`)

`dispatcher_sdk` exports the cleanroom `0.9.0.dev2` surface directly from top-level `dispatcher_sdk` as well as modular subpackages (`dispatcher_sdk.workflows`, `dispatcher_sdk.agents`, `dispatcher_sdk.adapters`, `dispatcher_sdk.workspace`, `dispatcher_sdk.core`).

## Workflow DSL & Execution

- Decorators & definitions: `@workflow`, `@subworkflow`, `@step(..., timeout_seconds=..., isolate_process=...)`, `WorkflowDefinition`, `SubworkflowDefinition`, `StepHandle`, `BoundStep`.
- Roles & handles: `Role` (`rework_conflict_policy`, `sync_settled_peers_on_rework`), `BoundRole`, `Ticket` (`await ticket -> Snapshot[T]`), `Snapshot` (`.ok`, `.fault`, `.data`, `.artifacts`, `.git_commit`), `SnapshotBatch` (`.ok`, `.fault`), `ReviewVerdict` (`.ok`, `.action`, `.decision`, `.fault`), `DurableCounter` (`+=`, numeric comparisons), `DurableVar` (`.get()`, `.set()`, `.reset()`), `StepContext` (`ctx.exec(...)`, `ctx.publish_artifact(...)`, `ctx.bind_session(...)`), `WorkflowContext` (`ctx.converge(..., inline_faults=...)`, `ctx.inline_faults()`, `ctx.counter(...)`, `ctx.var(...)`, `ctx.all(...)`, `ctx.effect(...)`, `ctx.supervise(...)`, `ctx.apply(...)`, `ctx.dispatch_fault(...)`, `ctx.park(...)`), `ConvergeTurn` (`.decide(...)`, `.review(...)`, `.supervise(...)`, `.apply(...)`, `.dispatch_fault(...)`, `.park(...)`).
- Triad contracts: `ArtifactDecl` (`handoff_on_rework`, `handoff_max_chars`), `ArtifactHandle`, `ArtifactMap`, `GitCommitRef`, `Decision`, `BuildCacheMount`, `CircuitBreakerPolicy`, `SupervisionPolicy`.
- Engine & tracing: `WorkflowEngine` (`run`, `reopen_run(..., max_rounds_delta=..., release_waits=...)`, `cancel_run`, `gc_blobs`, `resolve_effect`, `resolve_native`), `WorkflowRun` (`.unwrap()`, `.snapshots()`, `.trace_events()`, `.cancel()`), `WorkflowEngine.cancel_run(run_id)` / `WorkflowRun.cancel()` (seals active runs and reopenable `failed` runs to `cancelled`), `EphemeralWorkspaceAdapter`, `testrun_workflow`, `roles_from_spec`, `load_workflow_target`, `TestrunResult`, `TestrunDiagnostic`, `HandoffNode`, `HandoffEdge`.
- Validation helpers: `compile_schema`, `validate_schema`, `synthesize_mock`.

## Agent Control Plane & Runtime Ports

- Control plane: `AgentApp` (`invoke`, `send`, `ask`, `wait`, `cancel`, `terminate`, `read_artifacts`, `revoke_permissions`, `restore_permissions`, `resolve_recovery`), `open_agents`, `ApplicationSpec`, `AgentSpec`, `AgentRun` (`.wait(timeout=..., cancel_on_timeout=True)`, `.cancel()`, `.terminate()`), `Invocation` (`.wait(timeout=..., cancel_on_timeout=True)`, `.cancel()`, `.terminate()`, `.read_artifacts()`), `AgentRoleHandle`, `preflight_agents`, `DiagnosticItem`. `.wait(...)` and `AgentApp.ask(..., timeout=...)` terminate and drain timed-out invocations by default before raising `TimeoutError`.
- Embedded harness & LLM client protocol: `BashHarnessAdapter`, `ModelClient`, `StdlibSSEClient`.
- Bidirectional ports: `AgentRuntimeAdapter`, `HostExecutionPort`, `RuntimeCapabilities`, `RuntimeRequest`, `RuntimeResult`.
- Adapters (`dispatcher_sdk.adapters`, plus non-OpenCode adapters exported at top level): `CallableAgentAdapter`, `HeadlessCLIAdapter`, `OpenCodeAdapter` (strictly under `dispatcher_sdk.adapters`), `OpenSandboxBackend`, `SandboxSpec`.

## Core Persistence & Process Control

- `DatabaseManager`, `DatabaseTarget`, `resolve_database_target`, `normalize_database_url`, `BudgetSpec`, `ExecResult`, `run_supervised_subprocess`, `MAX_DB_HANDLE_BYTES` (`< 16 KiB` limit on DB-stored structured JSON handles; large payloads belong in CAS `ArtifactHandle` or bare Git).
- Exceptions: `DispatcherError`, `ContractError`, `SchemaValidationError`, `TriadBoundaryError`, `UndeclaredArtifactError`, `DirtyWorkspaceError`, `InvalidReworkTargetError`, `GitMergeConflictError`, `CircuitBreakerTrippedError`, `WorkflowError`, `WorkflowExecutionError`, `TicketFaultError`, `StepTimeoutError`, `RecoveryRequiredError`, `PermissionRevokedError`, `BudgetError`, `WorkspaceBusyError`, `SubmissionConflictError`, `AgentConflictError`, `AdapterError`, `AdapterUnavailableError`, `AgentConfigurationError`, `AgentExecutionError`, `PreflightError`.

> Retired in `0.9.0.dev0`: `Dispatcher`, `Orchestrator`, `execution_kernel`, and `orchestrator` are removed.

## Side-effect reconciliation

`RecoveryOperation`, `RecoveryOutcome`, `RetryAuthorization`, `Reconciler`, `AgentRecoveryPolicy`, and `current_operation_key` are exported by `dispatcher_sdk`. Register a reconciler on the executing `AgentApp` or `WorkflowEngine`. A fallback role can request an existing receipt from the original role or park the operation. Only a host-verified outcome can authorize replay or another attempt. [Recovery protocol and examples](CONCURRENCY_REMEDIATION_e50a856.md)
