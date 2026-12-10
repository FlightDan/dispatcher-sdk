# Public API Reference (`0.9.0.dev1`)

`dispatcher_sdk` exports the cleanroom `0.9.0.dev1` surface directly from top-level `dispatcher_sdk` as well as modular subpackages (`dispatcher_sdk.workflows`, `dispatcher_sdk.agents`, `dispatcher_sdk.adapters`, `dispatcher_sdk.workspace`, `dispatcher_sdk.core`).

## Workflow DSL & Execution

- Decorators & definitions: `@workflow`, `@subworkflow`, `@step(..., timeout_seconds=..., isolate_process=...)`, `WorkflowDefinition`, `SubworkflowDefinition`, `StepHandle`, `BoundStep`.
- Roles & handles: `Role`, `BoundRole`, `Ticket`, `Snapshot`, `StepContext` (`ctx.exec(...)`, `ctx.publish_artifact(...)`, `ctx.bind_session(...)`), `WorkflowContext` (`ctx.converge(...)`, `ctx.all(...)`, `ctx.effect(...)`), `ConvergeTurn`.
- Triad contracts: `ArtifactDecl`, `ArtifactHandle`, `ArtifactMap`, `GitCommitRef`, `Decision`, `BuildCacheMount`, `CircuitBreakerPolicy`, `SupervisionPolicy`.
- Engine & tracing: `WorkflowEngine`, `WorkflowRun` (`.unwrap()`, `.snapshots()`, `.trace_events()`, `.cancel()`), `WorkflowEngine.cancel_run(run_id)` / `WorkflowRun.cancel()` (seals active runs and reopenable `failed` runs to `cancelled`), `EphemeralWorkspaceAdapter`, `testrun_workflow`, `roles_from_spec`, `load_workflow_target`, `TestrunResult`, `TestrunDiagnostic`, `HandoffNode`, `HandoffEdge`.
- Validation helpers: `compile_schema`, `validate_schema`, `synthesize_mock`.

## Agent Control Plane & Runtime Ports

- Control plane: `AgentApp` (`invoke`, `send`, `ask`, `wait`, `cancel`, `terminate`, `read_artifacts`, `revoke_permissions`, `restore_permissions`, `resolve_recovery`), `open_agents`, `ApplicationSpec`, `AgentSpec`, `AgentRun` (`.wait(timeout=..., cancel_on_timeout=True)`, `.cancel()`, `.terminate()`), `Invocation` (`.wait(timeout=..., cancel_on_timeout=True)`, `.cancel()`, `.terminate()`, `.read_artifacts()`), `AgentRoleHandle`, `preflight_agents`, `DiagnosticItem`. `.wait(...)` and `AgentApp.ask(..., timeout=...)` terminate and drain timed-out invocations by default before raising `TimeoutError`.
- Embedded harness & LLM client protocol: `BashHarnessAdapter`, `ModelClient`, `StdlibSSEClient`.
- Bidirectional ports: `AgentRuntimeAdapter`, `HostExecutionPort`, `RuntimeCapabilities`, `RuntimeRequest`, `RuntimeResult`.
- Adapters (`dispatcher_sdk.adapters`, plus non-OpenCode adapters exported at top level): `CallableAgentAdapter`, `HeadlessCLIAdapter`, `OpenCodeAdapter` (strictly under `dispatcher_sdk.adapters`), `OpenSandboxBackend`, `SandboxSpec`.

## Core Persistence & Process Control

- `DatabaseManager`, `DatabaseTarget`, `resolve_database_target`, `normalize_database_url`, `BudgetSpec`, `ExecResult`, `run_supervised_subprocess`, `MAX_DB_HANDLE_BYTES` (`< 16 KiB` limit on DB-stored structured JSON handles; large payloads belong in CAS `ArtifactHandle` or bare Git).
- Exceptions: `DispatcherError`, `ContractError`, `SchemaValidationError`, `TriadBoundaryError`, `UndeclaredArtifactError`, `DirtyWorkspaceError`, `InvalidReworkTargetError`, `GitMergeConflictError`, `CircuitBreakerTrippedError`, `WorkflowError`, `WorkflowExecutionError`, `StepTimeoutError`, `RecoveryRequiredError`, `PermissionRevokedError`, `BudgetError`, `WorkspaceBusyError`, `SubmissionConflictError`, `AgentConflictError`, `AdapterError`, `AdapterUnavailableError`, `AgentConfigurationError`, `AgentExecutionError`, `PreflightError`.

> Retired in `0.9.0.dev0`: `Dispatcher`, `Orchestrator`, `execution_kernel`, and `orchestrator` are removed.
