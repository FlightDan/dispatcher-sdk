# Public API and compatibility

Start with `Dispatcher` and `Task` from `dispatcher_sdk` for managed local tasks.
See [the application API](MANAGED_APPLICATION.md) and [0.7 migration](DEV_0_7.md).
Import advanced execution and orchestration APIs from `dispatcher_sdk.execution_kernel`
or `dispatcher_sdk.orchestrator`. Storage utilities live in
`dispatcher_sdk.storage`, durability helpers in `dispatcher_sdk.durability`, and
the optional OpenSandbox adapter in `dispatcher_sdk.adapters`. The package root
exports `runtime_identity` and its report types. Each public package defines its exported
names in `__all__`; underscore-prefixed modules are implementation details.

| Entry point | Use |
| --- | --- |
| `Dispatcher`, `Task`, `Durability` (package root) | Managed lifecycle (with `durability="full" \| "normal" \| "tiered"`), replay-safe submission, built-in inbox, result consumption, task activity reads, and `Dispatcher.mount_agents` |
| `ExecutionActivity`, `ObservationOptions`, `StallPolicy`, `ManagedStallOptions` (package root or observability package) | Activity reporting, bounded observation storage and optional stall notifications or managed supervisor handling |
| `BudgetEnvelope`, `ExecutionBudget`, `DeadlineConstraint` (package root or execution package) | Inherited deadline constraints and budget views |
| `ApplicationBudget`, `BudgetError` (package root or `application_budget` module) | Durable application-owned reservation, settlement and reconciliation ledger; the host enforces receipts and provides authoritative metering |
| `ChildCalls`, `HandlerChildren`, `ChildExecutionError` (execution package) | Bounded child execution and original child failure/result identity |
| `BudgetClockUnknownError`, `ClockCheckpoint` (execution package) | Explicit unknown clock continuity and retained observed clock floors |
| `DispatcherError`, `DeploymentMismatchError`, `RecoveryRequiredError` (package root) | Common base exception across public SDK error hierarchies plus structured startup and effect-recovery boundaries |
| `SubmissionConflictError` (package root) | Stable submission identity reused with different content |
| `inspect_diagnostics` (diagnostics module) | Read-only backlog, recovery and file-size observations |
| `activate_restored_snapshot`, `ActivationResult` (storage_activation module) | Explicit same-host, source-retiring restore activation |
| `Kernel.open_sqlite` | Open SQLite persistence and a handler runtime |
| `Runtime`, `InProcessRuntime`, `SQLiteKernel`, `ExecutionKernel` | Runtime and persistence interfaces for integrations |
| `ExecutionCommandV2`, `ExecutionResultV2`, `ExecutionSnapshot`, `ExecutionLease`, `ExecutionError`, `RetryPolicy`, `EffectRecord`, `Event`, `ResultOutboxStatusV2` | Validated execution, effect, event and delivery records |
| `Handler`, `HandlerContext`, `HandlerEffects`, `registry_revision`, `handler_revision`, `sdk_handler`, `handler_isolation` | Implement and identify handlers, zero-write `budget` property (`checkpoint_budget()` for explicit persistence), lock-free `cancelled()`, per-handler isolation metadata (`"thread"` / `"process"`), and tracked effects |
| `AgentApp`, `ApplicationSpec`, `AgentSpec`, `AgentServer`, `AgentClient`, `run_preflight`, `PreflightError`, `DiagnosticItem`, `inspect_agent_state_dir`, `upgrade_agent_state_dir`, `upgrade_agent_store` (agents package) | Experimental declarative multi-agent control runtime (`AgentApp.from_yaml`, `AgentApp.run_once`), side-effect-free whole-directory preflight, additive `AgentApp.update_config`, explicit host-locked schema upgrades (`allow_detached_file=False` default), sessions, tasks, dependencies, groups and HTTP IPC client/server |
| `RuntimeHost`, `RuntimeHostHealth`, `RuntimeHostError` | Run workers and transport with a background host and inspect its health |
| `StopPhase`, `StopReport`, `host.stop_report` | Live, serializable shutdown stages and uncertainty; exported from execution and orchestration packages |
| `OrchestratorHostTimeoutError` | Compatible `TimeoutError` subclass carrying a shutdown report |
| `ScriptSpec`, `script_handler`, `script_handlers` | Freeze inline scripts and register the process-only script handler |
| `Orchestrator` | Explicit Run/task operations, atomic `submit_task`, paged reads, historical revisions, linked continuation, receipts, delivery, `Orchestrator.mount_agents`, and `Runtime.register_handlers` |
| `Orchestrator.reopen_run`, `inspect_reopen`, `get_recovery`, `advance_recovery`, `abort_recovery`, `renew_recovery`, `resume_recoveries`, `Orchestrator.upgrade_schema`, `Orchestrator.upgrade_run` | Same-Run terminal recovery with generation fencing, durable decision/activation progress, idempotent replay, schema upgrade, and controlled live run upgrade (`upgrade_run`) |
| `Orchestrator.apply_managed_operations` | Controlled, atomic task operations, application state and optional subscription cursor update for an active resumed split-store Run; requires host authority and an exclusive lease. See [adoption guide](SPLIT_STORE_ADOPTION.md) |
| `NotificationInbox`, `InboxLease`, `InboxRecord`, `InboxState` | Durable application acceptance and fenced transactional processing |
| `RequestResultInbox`, `RequestResultIdentity`, `RequestResultObservation` | Stable request/result correlation with independent transport and explicit caller receipts |
| `inspect_execution_origin`, `ExecutionOriginReport`, `ExecutionHandlerBinding` | Bounded read-only result/execution lookup of the original task, attempt and frozen binding in one store |
| `inspect_run_diagnostics`, `RunDiagnosticReport` (orchestrator package) | Bounded read-only Run summary and task/wait pages from an Orchestrator store; Kernel and deployment remain unknown |
| `inspect_legacy_execution_page` (orchestrator package) | Read-only, paged legacy Run execution mapping across two independently observed stores; verifies schema markers and cursor index only, not adoption eligibility or isolation. Requires Python 3.11+ for SQLite length limits |
| `SandboxSpec`, `SandboxBackend`, `SandboxHandler`, `SandboxJournal`, `sandbox_handlers` | Frozen remote execution inputs, backend contract and persistent lifecycle recovery |
| `inspect_storage`, `backup_database`, `export_database`, `inspect_storage_usage` (storage module) | Read-only deployment preflight, SQLite backup, SQL export and bounded capacity analysis |
| `maintenance_lease`, `inspect_maintenance` (storage module) | Exclusive maintenance and coordination status |
| `upgrade_storage`, `compact_database` (storage_migration module) | Explicit non-overwriting copy conversion and compaction |
| `RetentionPolicy`, `RetentionPolicy.sliding_window`, `plan_retention`, `apply_retention`, `prune_internal_transport_ledgers`, `prune_storage_lifecycle`, `prune_settled_sidecars` (retention module) | Bounded plans, streaming single-store history/event pruning with internal content GC, Tier-1 idle ledger pruning, and Tier-2 sliding-window lifecycle compaction |
| `StoreGroupDescriptor`, `snapshot_store_group`, `verify_snapshot`, `restore_snapshot` (storage_snapshots module) | Authenticated declared-component snapshots and read-only restore |
| `ProvenanceRegistry`, `plan_disposal`, `dispose_run` (provenance module) | Authenticated registry and conservative permanent disposal |
| `HistoryExpired`, `EventCursorExpired`, `RunDisposed`, `CommandReceiptExpired`, `ApplicationStateTooLargeError`, `MAX_APPLICATION_STATE_BYTES` (package root / orchestrator package) | Distinguish intentional retention/disposal/receipt expiry from unknown identities, and enforce the 64 KiB `application_state` budget guardrail |
| `ContentReadBudget`, `ContentSizeLimitError` (content module) | Shared encoded-byte allowance for composed decoding; size limits remain compatible with `ContentIntegrityError` |
| `OrchestratorHost`, `OrchestratorHostHealth` | Drive execution, synchronization and notification callbacks in background threads |
| `canonical_json` | Compare strict JSON content without conflating boolean, integer and float values |
| `Operations` | Construct typed, detached operation dictionaries for `apply_operations` |
| `Operation`, the `*Operation` TypedDicts | Annotate explicit operations; plain dictionaries remain supported |
| `RunSnapshot`, `TaskSnapshot`, `AttemptSnapshot`, `WaitSnapshot`, `RunEvent`, `Observation` | Typed views of existing Run/event dictionaries |
| `RunState`, `TerminalRunState`, `AttemptState` | Literal state names for static checking |
| `RecoveryDetails` | Run/task identity plus authoritative execution and current effect from `inspect_recoveries(run_id)` |
| `RecoveryRecord` | Typed durable same-Run recovery decision, generation, deployment, lease and progress view |
| `runtime_identity`, `RuntimeIdentityReport` (package root or identity module) | Read-only package, source, storage and deployment compatibility observations |
| `ProjectionConsumer`, `ProjectionDrainReport`, `ProjectionEventIdentity` | Persist-before-ACK event projection with bounded retries and fixed high-water draining |
| `inspect_work_availability`, `WorkAvailabilityReport` | Read-only Run-scoped scheduling reasons; also available as an Orchestrator method |
| `inspect_cancellation`, `CancellationRecoveryReport`, `ExecutionCancellationReport`, `CancellationFact` | Read-only phase and generation evidence; also available as an Orchestrator method |
| `CancellationJournal`, `inspect_cancellation_journal`, `CancellationReceipt` (execution package) | Explicit, separate durable cancellation evidence component and its read-only reader |
| `MountedAgents`, `SUPPORTED_METRICS`, `SUPPORTED_ACTIONS` (package root / agents package) | Shared-engine agent mounting (`Orchestrator.mount_agents` / `Dispatcher.mount_agents`) and programmable supervision metrics and actions |

This table describes the `0.8.3` release interfaces; it is not an API
inventory of an earlier released artifact. See
[development-tree integration](SDK_DEVELOPMENT_INTEGRATION.md) before relying
on newer interfaces or schema versions.

`Runtime` / `Kernel.open_sqlite` accept `managed_delivery=False` by default.
Setting it to `True` requires file-backed thread isolation and excludes an
explicit `delivery_activation`. AgentApp enables SDK-owned delivery; preserve
the companion `.delivery.sqlite3` journal across restarts. Missing journals
with existing Kernel executions are rejected rather than recreated or migrated.

`ApplicationBudget` is separate from Kernel claim budgets. For an existing Run,
`import_legacy()` requires the host's authoritative settled usage, the complete
list of outstanding reservations and their source, obtained under the host's
writer isolation. The ledger records this provenance; it cannot authenticate
the source or meter an external provider. A new `reserve()` result indicates a
reservation; its boolean is reusable and is not a fenced single-use permit.
Replay is for reconciliation and does not grant another operation. Hosts must
enforce a single operation and the live deadline, and record actual or unknown
usage, then reconcile unknowns using authoritative evidence. An unresolved
reservation blocks further reservations in that scope. This adapter does not
automatically intercept external calls or prove a hard token or cost limit.
Each scope admits at most 10,000 unarchived reservation records; the host can
archive settled records in bounded batches while preserving request replay.
The host must also maintain a trustworthy deadline
clock, including across downtime; the stored clock watermark cannot detect a
rollback that occurs before a later observation.

`reserve_group()` atomically reserves the same bound in the explicitly supplied
scopes, up to 64 distinct owners. The host supplies the complete scope set;
the ledger does not discover ancestors or verify provider limits. The first
successful commit returns `spend_authorized=True`; a replay never authorizes
another operation. `settle_group()` records an actual amount no greater than
the reservation, or `None` for an unknown outcome. `reconcile_group()` resolves
an unknown only when the host has authoritative usage. Use these group methods
for grouped reservations: individual settlement and archival do not process
them. Group entries remain in each scope's unarchived history and therefore
count toward its 10,000-record limit. Grouped reservations use budget schema 4;
earlier schemas are upgraded on open, and earlier SDK versions cannot open the
upgraded ledger. This facility is not connected to Agent token limits and does
not itself enforce a provider-side limit.

See [execution activity and supervision](EXECUTION_OBSERVABILITY.md) for task
reads, handler activity, child calls and managed stall handlers. These are
development APIs; [the acceptance index](EXECUTION_OBSERVABILITY_ACCEPTANCE.md)
records the current candidate requirements.

See [diagnostics and projections](SDK_DIAGNOSTICS_AND_PROJECTIONS.md) for complete
signatures, failure semantics, evidence limits and runnable examples.
See [shutdown, inspection and origin APIs](SDK_RELIABILITY.md) and
[request result receipts](REQUEST_RESULT_RECEIPTS.md) for the reliability additions.

Kernel exception types, `SCHEMA_VERSION`, `EXECUTION_STATES`, `TERMINAL_STATES`,
`TRANSITION_MATRIX`, `can_transition` and `reduce_state` are also exported.
The Orchestrator exports `OrchestrationError`, `RevisionConflict` and
`CommandConflict`. See the [Kernel contract](../src/dispatcher_sdk/execution_kernel/README.md)
and [SDK guide](SDK.md) for lifecycle, conflict and recovery rules.

The wheel includes `py.typed`. The convenience interfaces work on Python 3.10+
without third-party runtime dependencies. TypedDict annotations do not validate
runtime data. Strict command and transaction checks still apply, and application
payloads and serialized Kernel records retain their existing JSON shape. Use
Kernel `ExecutionCommandV2.from_dict` / `ExecutionSnapshot.from_dict` to obtain
typed Kernel objects.

Strict Kernel records validate the SDK protocol and JSON representation, not an
application's nested payload or result schema. For example, accepting a result
record does not validate `candidates[].status` or the evidence behind a candidate.
Applications must define and version that contract, communicate exact field
constraints to their handlers and validate the received artifacts at runtime.
`TypedDict`, `Literal` annotations and an Agent's self-reported validation do not
enforce those constraints. See [LLM output contracts and bounded rework](SDK_OUTPUT_CONTRACTS.md)
for shared prompt/validator rules and repair guidance; these are application
patterns, not built-in SDK schema generation or automatic repair APIs.

## Version identities

The distribution version, execution schema version and handler contract version
are separate identities:

- Execution command/result contracts use `SCHEMA_VERSION = 2`. Unknown fields,
  invalid JSON values and conflicting identities are rejected.
- Kernel SQLite storage uses schema 20 with its `kernel_schema_meta` marker.
  Agent control storage uses schema 2 (upgrade older schema 1 stores explicitly
  with `upgrade_agent_store(..., allow_detached_file=False)` or whole state
  directories with `upgrade_agent_state_dir`). New and upgraded Orchestrator
  stores use schema 7 (with `list_chunks`/`dict_chunks` support); existing
  schema 6 stores remain accepted in-place using legacy non-chunked writes until
  explicitly upgraded via `upgrade_storage` or `Orchestrator.upgrade_schema(..., from_version=6)`.
  Supported earlier schema 2/3/4/5 stores require an explicit copy upgrade.
  Older unversioned Orchestrator databases are incompatible and are not
  migrated automatically. Table layouts are implementation details, not a public SQL API.
- Commands bind `handler_id`, `handler_contract_version` and `registry_revision`.
  `Runtime.command()` freezes the selected handler using a `handler-v1:` revision;
  adding an unrelated handler does not change that binding. Legacy commands
  using the full runtime registry revision remain supported when the full
  deployment matches. Resume queued work with its original binding; never
  substitute a changed implementation under an accepted command identity.
- `ScriptSpec.command()` selects handler `sdk.script`, contract version 1,
  with one execution attempt. Its timeout is required. Register
  `script_handlers()` on the runtime that will execute it.

Changing handler bytecode, referenced globals or callable class data can change
its registry fingerprint. Opaque state requires an explicit, stable, nonempty
`__execution_kernel_revision__` deployment revision. Keep that revision tied to
the deployed implementation. The Kernel contract describes this binding.

The SDK provides explicit copy upgrades for documented source layouts. It has
no general migration facility for arbitrary or unversioned databases. Private
modules and table layouts are not a compatibility contract across releases.
Preserve durable state and the matching deployment when restarting. See
[storage and upgrades](STORAGE_AND_UPGRADES.md) for read-only preflight, backups,
FULL/NORMAL durability profiles and the drain-to-new-store upgrade procedure.

## Platform and lifecycle behavior

Python 3.10+ is required. The core has no third-party runtime dependencies.
The optional `dispatcher-sdk[opensandbox]` extra installs `opensandbox==0.1.16`.
CI is configured for Linux and Windows on Python 3.10 through 3.13; configuration
is not evidence of a passing run on every version. Historical native validation
passed on 2026-09-07 on Windows 11 x64, build 10.0.26100.9168, with official Python 3.12.10: the full suite
ran 324 tests in 153.814 seconds with 30 platform-specific skips. This includes
source-to-sdist-to-wheel packaging and the offline installed-package suite.
The native runtime module ran 17 tests in 26.529 seconds: 16 passed and only the
non-Windows refusal test skipped. Storage, Run and sandbox checks passed all
33 tests, including 11 sandbox Runtime tests using native process isolation.
Five installed examples passed; documentation link checks passed alongside
both README script examples, with two Linux-only examples skipped. These results
do not verify every supported Windows/Python combination. macOS is not in the CI
matrix. They also predate the current observability candidate and do not
verify its native Windows paths. See [Windows runtime](WINDOWS_RUNTIME.md) for
scope and reproduction, and [current acceptance](EXECUTION_OBSERVABILITY_ACCEPTANCE.md)
for the pending matrix.

`isolation_mode="auto"` selects process isolation on native Windows or when
POSIX fork is available, and thread isolation otherwise. Explicit process mode
fails on other unsupported platforms. Scripts require process isolation and
reject thread fallback.

Process mode needs a file-backed SQLite database, pickleable handlers and clocks,
and an executable entrypoint guarded by `if __name__ == "__main__":`.
On POSIX, the supervisor starts with `spawn` and forks inside its isolated
process. Linux additionally uses child-subreaper cleanup for detached descendants;
other POSIX hosts provide process-group cleanup. Native Windows uses a suspended
interpreter assigned to a Job Object before startup. See [Windows runtime](WINDOWS_RUNTIME.md)
for requirements and native validation, and [Linux cleanup validation](PROCESS_CLEANUP_VALIDATION.md)
for evidence and parent-fallback PID reuse limitations. Local process modes
contain trusted code; they are not OS security sandboxes. See [sandbox runtime](SANDBOX_RUNTIME.md)
and [backend contracts](SANDBOX_ADAPTERS.md) for separately deployed remote isolation.

Thread mode cannot forcibly stop a blocked handler. Timeout and cancellation
revoke its authority to publish results or effects, but cannot undo an external
call already in progress.

Constructing an Orchestrator starts no worker. Applications can drive
`flush`, runtime execution, `reap` and `sync` themselves, or explicitly start an
`OrchestratorHost`. The host does not choose business successors or finish Runs.
It owns runtime shutdown; the Orchestrator remains caller-owned. Notification
callbacks must return promptly after durable acceptance. Stop may raise
`TimeoutError` while an uninterruptible callback remains alive; keep its
dependencies available until shutdown completes.

`OrchestratorHost(sdk)` (or `callback=None`) starts execution and synchronization
without a notification delivery thread. Registered watches are still collected
durably; pending notifications remain unclaimed for a later callback consumer.
A no-op callback accepts deliveries and allows them to be acknowledged.
Lifecycle and runtime ownership are unchanged.

`inspect_recoveries(run_id)` is a read-only aggregation over registered, dispatched
current task attempts. It reads Kernel authority even if the Run has not been
synced, and returns one current recovery effect per execution. `attempt` is the
zero-based application attempt index; `execution.attempt` counts Kernel claims.
The query does not reap leases, sync state, resolve effects, or consume events.
Individual execution/effect pairs are checked with bounded revision re-reads;
continuous changes raise `RevisionConflict`. The collection is not an atomic
cross-store snapshot, and `run_revision` describes the initial Run read only.
After each resolution, query again for the next effect. Continue to pass the
effect revision and a stable recovery ID to `resolve_effect`.

Result and notification delivery are at least once. Deduplicate their immutable
identities durably. One SDK store owns a bound Kernel result queue; independent
SDK stores must not compete for the same queue. Notifications have a separate
outbox and do not acknowledge result messages. [NotificationInbox](NOTIFICATION_INBOX.md)
can commit application SQL with its consumed marker; it does not make external
network or file operations exactly once. See [task submission](TASK_SUBMISSION.md)
for atomic submission replay and [Run storage validation](RUN_STORAGE_VALIDATION.md)
for history growth and full-snapshot costs.

Storage lifecycle APIs are development capabilities with explicit scope limits; see
[storage retention and maintenance](STORAGE_RETENTION.md) before using destructive operations.

### Recovering an orphaned budget sampling guard

`SQLiteKernel.recover_orphan_budget_sample(credential, disposition=...)` accepts
an exact host-attested disposition containing `run_id`, `kernel_store_id`,
`token`, `execution_id`, `attempt`, `fence`, `terminal_state`,
`sampled_wall_upper_bound`, `cleanup_evidence`, and `clock_evidence`. The
configured authority verifier must authenticate a non-null credential, return
that exact object as `sampling_recovery`, and grant
`(run_id, "kernel:recover_sample")`. For an execution without a managed
membership, `run_id` is its immutable command's `correlation_id` namespace;
it need not be an SDK segment identifier.

The host must establish that the exact sampler has stopped and provide a
finite conservative upper bound covering any wall time that sampler could have
observed, with evidence of clock continuity. Terminal state or the current wall
clock alone does not establish this bound. A host reboot may prove process
cleanup but does not itself prove the clock bound. Unknown cleanup or clock
continuity must remain unresolved.

Recovery atomically records a `budget_sample_recovered` execution event,
advances the shared clock floor, and removes only the exact guard. The event is
recovery evidence, not a sample ACK; a later ACK for that token is rejected.
An exact replay is idempotent, while a different disposition is refused.
