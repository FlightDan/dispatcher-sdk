# Changelog

## 0.9.0.dev2

- **Inline Fault DSL Sugar & Declarative Workflow Policies**:
  - Add flat `await` + `if snap.fault:` (`if not snap.ok:`) inline branch-fault capture via `ctx.converge(..., inline_faults=True)` and `with ctx.inline_faults():`, surfacing `TicketFaultError` on `Snapshot.fault` / `SnapshotBatch.fault` / `ReviewVerdict.fault`.
  - Add replay-safe transactional `DurableCounter` (`ctx.counter(...)`, `+=` / numeric comparisons) and `DurableVar` (`ctx.var(...)`), plus composable `turn.review(...)`, `turn.supervise(...)`, `turn.apply(...)`, `turn.dispatch_fault(...)`, and `turn.park(...)` control primitives.
  - Decouple workflow policies into declarative role/engine parameters (`rework_conflict_policy`, `sync_settled_peers_on_rework`, `ArtifactDecl(handoff_on_rework=..., handoff_max_chars=...)`, bounded `session.{max_rounds,max_bytes,max_messages}` rollover, `reopen_run(..., max_rounds_delta=..., release_waits=...)`), and record per-turn token breakdowns (`input_tokens`, `output_tokens`, `cache_creation_input_tokens`, `cache_read_input_tokens`, `reasoning_tokens`).
- **Side-Effect Reconciliation & Recovery Protocol**:
  - Export `RecoveryOperation`, `RecoveryOutcome`, `RetryAuthorization`, `Reconciler`, `AgentRecoveryPolicy`, and `current_operation_key` from `dispatcher_sdk`, and wire unified reconciliation callbacks across `AgentApp`, `open_agents`, and `WorkflowEngine` (`resolve_native`, `resolve_effect`, `reconcile_startup`).
  - Persist full `RuntimeResult` durable native receipts (with private immutable overflow files above 8 KiB) across `HeadlessCLIAdapter`, `OpenCodeAdapter` (`Idempotency-Key`), and direct workflow adapters (`DISPATCHER_OPERATION_KEY`), and commit pre-invocation `ctx.effect()` ownership claims (`F01`, `F03`, `F04`).
- **Concurrency, Ownership & Dual-Backend Hardening**:
  - Freeze run cancellation targets across reopen epochs before signaling (`F02`), preserve active invocation ownership during workflow driver takeover (`F05`, `InvocationCleanupPending`), serialize budget metering/commits with row locks (`F06`), and fence `session_turns` generations across multi-process workers (`F07`).
  - Add persistent CAS `BlobCatalog` publication pins with online/offline GC locking (`F08`), atomic `replace_pending` outbox events (`F09`), transactional message claim/ack tokens (`F10`), private-ref Git fetch pinning (`F11`), exclusive repository-ID and `.AgentAppinfo` marker publication (`F12`, `F15`), `application_key`-scoped DBOS dispatch domains (`F13`), and PostgreSQL advisory-locked empty-mailbox admission (`F14`).
- **Dependency Consolidation & Triad / ModPort Fixes**:
  - Consolidate runtime dependencies (`click`, `croniter`, `pathspec`, `cloudpickle`, `tblib`), SQLAlchemy bounded JSON/text `TypeDecorator` columns, `graphlib` cycle checks, isolated step exception serialization, unified convergence decisions, escalation audit trails, selective rework targets, and bare-Git overlay materialization.
  - Add unified verification runner (`scripts/run_test_suite.py`) and dual-backend SQLite/PostgreSQL concurrency, fault-injection, and stateful invariant (`I1`–`I5`) test suites.

## 0.9.0.dev1

- **Security & Confinement Hardening**:
  - Enforce ACL checks (`read_artifacts` / invocation access) on child-tool `agent_wait` relays and prevent unrelated child cancellation (`A1`).
  - Validate request targets (`leading /`, no host/authority/traversal/fragment/control chars) and disable HTTP redirects in `MeteredModelProxy` so host API keys cannot be exfiltrated (`A2`).
  - Pass POSIX subreaper worker specs and HMAC capabilities via inherited pipe FDs (`PR_SET_DUMPABLE=0`), clean stale receipts, require confirmed `tree_cleanup` receipts with unique nonces, and make receipt writes collision-free (`A3`, `B3`).
  - Enforce `.AgentAppinfo` reserved-path checks across every path segment for relative and absolute `FileTools` operations (`A4`).
  - Disable git rename detection (`--no-renames`) and quoted paths (`core.quotePath=false`, `-z`) across `GitStore` staging/dirty-workspace checks, and preserve `.AgentAppinfo` during `wipe_workspace` (`A5`, `A6`).
  - Validate SQLite database file and sidecar (`-wal`/`-shm`/`-journal`) non-symlink security before path resolution and filename enforcement (`A7`).
  - Copy read-only `BuildCacheMount` and CAS `BlobStore` materializations instead of hardlinking shared inodes, keep POSIX file modes untouched during `_force_rmtree`, and atomically self-heal corrupted CAS blobs (`A8`, `A9`).
- **Concurrency, Locking & DB Handle Enforcement**:
  - Issue SQLite `BEGIN IMMEDIATE` eagerly inside `DatabaseManager.begin()`, use `FOR UPDATE` on PostgreSQL budget rows, and add `BudgetLedger.refund` (`B1`).
  - Eliminate `.AgentAppinfo` stale-lock reclaim/release TOCTOU races via `O_NOFOLLOW` + `fcntl.flock` + `(st_dev, st_ino)` checks on POSIX and exclusive Windows handle disposition (`B2`), and resolve `.git` `commondir` for linked `git worktree` `.git/info/exclude` (`F1`).
  - Enforce `< 16 KiB` (`MAX_DB_HANDLE_BYTES`) handle size limits across `sdk_intents`, `wf_effects`, `wf_waits`, and `wf_decisions` JSON columns (`E1`, `E2`), storing compact completion metadata in `OpenCodeAdapter`.
- **Agent Control Plane & Adapters**:
  - Isolate `AgentApp.invoke` DBOS queue enqueue in a fresh `contextvars.Context` with failure rollback + budget refund, and generate per-tool-call deterministic `request_id`s in `BashHarnessAdapter` (`C1`).
  - Handle `resolved_succeeded` and `resolved_failed` in `AgentApp.wait` (`C2`), enforce deadlines and cancellations inside `completion.mode: goal` loops (`C3`), propagate overall turn deadlines and retry predicates through `StdlibSSEClient` and `BashHarnessAdapter` (`C4`), raise `AdapterError` on SSE/non-SSE provider `error` events (`C5`), and fix `dispatcher-agents resolve --result` and `LookupError` exit codes (`C6`).
- **Workflow Engine & `testrun`**:
  - Catch `_SuspendWorkflow` when resolving returned unsettled `Ticket`s (`D1`), prevent stale lineage dispatch and superseded exception handling during selective rework (`D2`), escape `testrun` HTML `<script>` JSON payloads and JSON-export `Snapshot` return values (`D3`, `D4`), make `synthesize_mock` satisfy schema constraints (`D5`), collision-proof Mermaid node IDs (`D6`), and persist `failed` run status on oversized workflow results (`D7`).

## 0.9.0.dev0

- Cleanroom refactoring of `dispatcher-sdk`; pre-`0.9.0` history and `v0.8.3` preserved on `v0.8-archive`.
- Retire legacy `Dispatcher`, `Orchestrator`, `execution_kernel`, `orchestrator`, and `observability` modules, multi-SQLite sidecar stores, and 4 KiB chunking; enforce static invariants (`<= 650` lines/file, zero `opencode`/third-party HTTP SDK imports in core, single `state.sqlite3`) via `scripts/lint_cleanroom_invariants.py`.
- Move persistence to a single DBOS Transact Python database (`dbos>=3.0.0,<4`, local `<state_dir>/state.sqlite3` or production `postgresql://...`), enforcing `< 16 KiB` structured DB handles (`MAX_DB_HANDLE_BYTES`) with large blobs stored in disk CAS (`.sdk/blobs/`) and bare Git (`.sdk/git/repo.git`).
- Introduce zero-I/O pure-function host state machines (`IntentMachine`, `ReapMachine`, `TicketLineageMachine`) with `MonotonicFence(invocation_id, attempt, fence)`.
- Retain full Agent Control Plane capabilities (`AgentApp`, `open_agents`, `ApplicationSpec` strict YAML/dict schema, `can_invoke`/`can_send`, 5-action default-deny ACLs across `invoke`/`send`/`read_artifacts`/`cancel`/`resume`, `PermissionJournal` subtree revocation, `openat2`/`O_NOFOLLOW` `FileTools`, `workspace_roots`/`shared_roots`, atomic `.AgentAppinfo` lease locks with `.git/info/exclude`, `ProcessGuard` POSIX subreaper + HMAC receipts + Windows Job Object, hierarchical `BudgetLedger`, `AdmissionController` parent-wait slot release & deadlock detection, `session.mode`, `completion.mode = "goal"`, `mailbox.policy`, `trigger.mode`, scoped `knowledge`, `preflight_agents`, and `dispatcher-agents` CLI).
- Add bidirectional ports (`AgentRuntimeAdapter` / `HostExecutionPort`), swappable `ModelClient` with zero-dependency `StdlibSSEClient`, embedded `BashHarnessAdapter`, and decoupled adapters under `dispatcher_sdk.adapters` (`CallableAgentAdapter`, `HeadlessCLIAdapter`, `OpenCodeAdapter`, `OpenSandboxBackend`).
- Introduce pure-Python reactive Workflow DSL (`@workflow`, `@subworkflow`, `@step(..., timeout_seconds=..., isolate_process=...)`, `ctx.exec(...)`, `Role[key]`, `ctx.all`, `ctx.effect`, `ctx.converge`), Immutable Triad `Snapshot[T]` (`data + ArtifactHandle + GitCommitRef` with dirty-workspace gate and 3-way bare merge), selective `input_lineage` rework + `CircuitBreakerPolicy` + `SupervisionPolicy`, and zero-token `testrun_workflow` with Mermaid/HTML export.

## 0.8.3

- Fix Orchestrator rollback safety by advancing new/upgraded Orchestrator
  stores to schema 7 (`list_chunks`/`dict_chunks` enabled) while continuing
  in-place schema 6 support with legacy non-chunked writes (`allow_chunks=False`),
  allowing older readers (`0.8.1`) to detect v7 incompatibility upfront and
  read newly written schema 6 revisions cleanly; scan all content-encoded AST
  columns (`sdk_content_objects`, `sdk_run_items`, `sdk_run_history`, `sdk_events`,
  `sdk_recoveries`) in `inspect_storage(check="full")` and `inspect_agent_state_dir`.
- Add whole-directory, sidecar-free read-only Agent state inspection and pre-open
  validation (`inspect_agent_state_dir`, `upgrade_agent_state_dir`, `run_preflight`,
  `dispatcher-agents upgrade-state-dir`), validate `.delivery.sqlite3`,
  `.settlements.sqlite3`, and `.observations.sqlite3` before mutating `control.sqlite3`,
  separate `sqlite3.OperationalError` (`ENV_STATE_DIR_UNWRITABLE` / `STORE_IO_ERROR`)
  from `STORE_CORRUPT`, normalize ancestor symlinks on `state_dir`, stage atomic
  `control.sqlite3` and `execution.sqlite3` (including `O6 -> O7`) upgrades with
  fresh verified backups, and release `host.lock` cleanly on confirmed pre-worker
  schema or binding rejections.
- Unify host-lock exclusivity in `upgrade_agent_store` when given a managed
  `control.sqlite3` file path, enforce consistent `0700` directory and `0600`
  database permissions, and add explicit `allow_detached_file=True` handling for
  offline standalone copies outside managed state directories.
- Fix Tier-1 idle transport pruning (`prune_internal_transport_ledgers` / `Dispatcher`)
  so `notification_inbox_messages` rows are never pruned for external sources,
  transactional `consume_results` mode, or while upstream `sdk_notifications`
  delivery settlement is still pending; guard `kernel_budget_sample_receipts`
  pruning against unsettled `.settlements.sqlite3` records and handle post-terminal
  budget checkpoint replay during `recover_completions`.
- Harden Kernel, Runtime, Process Supervision, and Orchestrator edge cases:
  enforce `"sdk-managed:"` and `kernel_managed_executions` lease authority checks
  across read-only fast paths, surface `supervisor_cleanup_pending`, lifecycle,
  and budget gates in `inspect_work_availability`, use `pidfd` lineage
  verification and non-blocking pipe draining in POSIX process cleanup, fix
  in-place thread/child semaphore expansion in `Runtime.register_handlers()`,
  support pre-flush `Task.cancel()` + `Task.wait()` in `Dispatcher`, propagate
  `CommandReceiptExpired` in `Orchestrator.get_command_receipt()`, align
  `inspect_work_availability` with claim predicates, enforce `.sdk-snapshot-readonly`
  and retired-store checks across all `SQLiteWALPool` and `ObservationJournal`
  writers, charge `ContentReadBudget` on re-materialized DAG subtrees, and clean
  settled observation/child rows in `prune_storage_lifecycle`.
- Emit single-object, credential-safe JSON diagnostics across `dispatcher-agents`
  CLI commands (`run --json`, `doctor --json`, `validate --json`, upgrade/inspect
  commands), add `DispatcherError` common base exception, `AgentApp.from_yaml`,
  strict `@overload` typing on `@sdk_handler`, and package-root exports matching
  `PUBLIC_API.md`.
- Bump build requirement to `setuptools>=69.3` for PEP 625 sdist filenames,
  update README installation commands to use GitHub Releases wheels, update
  schema version documentation (Kernel 20, Orchestrator 7, Agent control 2),
  and add a segmented latency benchmark (`scripts/benchmark_entrypoint_phases.py`).

## 0.8.2

- Upgrade Kernel SQLite storage to schema 20 and Agent control storage to
  schema 2 (with explicit `upgrade_agent_store` migration), add a chunked
  content codec for large payloads with depth and float validation fixes, and
  optimize Orchestrator/Agent queries, projection streaming, and retention
  pruning.
- Add Agent DX entry points (`AgentApp.from_yaml`, `AgentApp.run_once` with a
  120s default timeout), side-effect-free `run_preflight` (`PreflightError`,
  `DiagnosticItem`), ACL ergonomics, optional YAML loader guards, and expanded
  `dispatcher-agents` CLI commands.
- Fix core containment, shutdown, mounting, retention, storage, and upgrade
  edge cases, including settlement intent evidence cleanup on read timeout,
  immediate idle-prune races, POSIX `fcntl` lock handling, and `.dispatcher-state`
  symlink/gitignore guards.
- Improve Windows CI test portability and timeout jitter margins across the
  post-0.8.1 regression suites.

## 0.8.1

- Preserve the original sampling refusal when the serialized return deadline
  expires between SQLite admission attempts.
- Make the process admission cutoff regression advance a controlled timer so
  its assertions hold under runner scheduling delays.
- Synchronize the Windows guard and coordinator fault-injection tests with their
  readiness signals. Check thread return against its original elapsed-clock
  budget when it expires before the local timer projection.
- Exercise native worker capacity with both slots occupied before submitting
  the next task. Isolate supervisor fault injection from unrelated file handles.

## 0.8.0

- Recover interrupted SQLite settlement writes when reopening a managed Run,
  preserving the original invocation and its committed result.
- Retry temporary Windows worker entry-file read refusals within the existing
  watchdog deadline before accepting a handler result.
- Prevent a monitor timeout from retrying a command whose deadline has passed
  according to its validated elapsed clock.
- Add declarative Agent Control (`dispatcher_sdk.agents`, `AgentApp`,
  `ApplicationSpec`, `AgentHost`, `AgentClient`, `dispatcher-agents` CLI):
  task and service invocations, automatic dependency graphs, dynamic groups,
  explicit rework routing, goal validation, persistent keyed sessions,
  additive `AgentApp` reopen and live `update_config()`, canonical path plus
  `.sdk-workspace-id` workspace continuity, native OpenCode activity tracking,
  and scoped token/turn/call budgets.
- Return the specified invocation's result from Agent IPC wait, add a separate
  Run wait and read-only invocation discovery in the host, client and CLI, and
  resume retained Runtime cleanup within caller close timeouts.
- Add single-engine hybrid mounting and programmable supervision:
  `@sdk_handler(isolation="thread"|"process")`, `Runtime.register_handlers()`,
  shared-engine `Orchestrator.mount_agents()` / `Dispatcher.mount_agents()`
  returning `MountedAgents` without an inner `execution.sqlite3`, unconditional
  `NativeActivity` forwarding to outer `ObservationJournal`, and expanded
  `SUPPORTED_METRICS` / `SUPPORTED_ACTIONS`.
- Upgrade Kernel storage to schema 19 (preserving Orchestrator schema 6 and
  Settlement Journal schema 4 / v8 provenance delivery), adding true WAL
  single-writer / per-thread `mode=ro` reader pooling (`SQLiteWALPool`),
  `durability="tiered"` with explicit settlement and close sync barriers,
  zero-write `HandlerContext.budget` with explicit `checkpoint_budget()`,
  lock-free `cancelled()`, adaptive empty-queue anti-stampede backoff with fast
  `wake()`, and bounded `entry_admission_timeout` control redelivery that does
  not consume business `RetryPolicy.max_attempts`.
- Add 4 KiB `sdk_content_objects` deduplication, single-copy
  `application_state` references in `sdk_events`, streaming SQL retention,
  default Tier-1 idle internal-ledger pruning, opt-in Tier-2
  `RetentionPolicy.sliding_window(...)` with `CommandReceiptExpired` tombstones
  and 5-store `prune_storage_lifecycle(...)`, 64 KiB
  `MAX_APPLICATION_STATE_BYTES` enforcement (`ApplicationStateTooLargeError`),
  controlled live `Orchestrator.upgrade_run(...)`, and per-handler
  `handler-v1:` command bindings.

## 0.7.3

- Add explicit copy upgrades to Kernel schema 12, Orchestrator schema 6 and
  Settlement Journal schema 4. Existing stores are never silently adopted or
  upgraded; the source writer and independent sidecars remain host-owned.
- Add controlled split-store Run adoption, pause, revision installation,
  activation and resume. Managed application operations atomically submit
  tasks, update application state and advance the consumer cursor under host
  authority, lease, generation and budget checks.
- Persist exact-generation lifecycle producer reservations and event delivery
  receipts. Host-authorized recovery records missing-evidence uncertainty;
  explicit retirement and bounded pruning require a quiescent generation.
  A provably unstarted supervisor can settle with a distinct `not_invoked`
  resolution, while ambiguous process creation keeps cleanup unresolved.
- Add application budget declarations, scoped admissions and durable usage
  reconciliation, plus bounded inspection of control, cancellation, execution
  origin and diagnostic cost. Unknown usage, incomplete scans and missing
  receipts remain explicit rather than becoming successful evidence.
- Improve child execution, cancellation, result handoff and stop reporting
  across nested process runs and storage restarts. Stop reports expose bounded
  local diagnostic uncertainty without claiming remote Run completion.

Real old-Run host integration and platform CI results are tracked separately
from these SDK changes.

## 0.7.2

- The public acceptance example polls Windows marker files within its original
  wait deadlines when sharing temporarily prevents reading. Definite access
  denial remains immediate; persistent refusal preserves the original error.
- Cancellation reports read the Runtime's durable native process cleanup notes
  when cancellation receipts lack cleanup proof. Matching execution ID, attempt,
  fence and Kernel store binding are required, including after restart and without
  an attached Runtime. Evidence sources and note IDs remain visible separately
  from cancellation receipt IDs.
- Cleanup inspection queries the current generation directly, so unrelated
  diagnostic pages cannot hide its confirmation. Missing, mismatched, oversized
  or malformed evidence remains unknown; unresolved sandbox cleanup remains
  pending even when local process cleanup is confirmed.
- Native Windows descendant cleanup treats `ERROR_ACCESS_DENIED` as an exit race
  only when the same acquired process handle is signaled. A live process or any
  other termination error remains a cleanup failure.
- Native Windows result-file reads retry temporary or unclassified permission
  refusals within the existing watchdog deadlines. Persistent refusal prevents
  success after containment; definite access denial remains an immediate error.
  Primary invocation failures retain secondary native and directory cleanup
  causes, including when a readable result packet contains malformed JSON.
- Settlement-note pages avoid repeatedly encoding earlier notes. Inspection
  retains its original time and byte limits, cursors and incomplete evidence rules.
- Committed observation-batch replays use a read-only sequence proof. A missing
  proof falls back to the atomic write using the same connection and original deadline;
  malformed input, binding and permanent storage failures remain errors.
- Final telemetry receipts propagate incomplete or unfinished process collection.
  Persisted activity batches and closed sources remain separate facts; collection
  failure cannot certify complete telemetry or overwrite the handler's result.
- Admitted child-result waits on the built-in file-backed SQLite Kernel inspect
  parent authority and ancestor clock guards without a writing transaction.
  Exact lease checks and original deadlines remain enforced; pending result
  publication is recovered separately without reinvoking handlers.
  Expired factual delivery recognizes a never-claimed queued or cancelled child
  as undeliverable, preserving the original refusal instead of reporting its
  legal zero attempt/fence as malformed ancestry.
- Active development and GitHub's default branch use `main`. Versions are
  identified by release tags such as `v0.7.2`.
- The portable process observability example uses finite startup and delivery
  margins for native Windows, checks the returned child output, and prints its
  full bounded observation on failure. SDK budget rules remain unchanged.
- The public observability consumer retains raw child, progress and cancellation
  failures, SQLite error codes and supplied budgets without retrying failures.
  Cancellation failures preserve bounded driver stacks and original control-call
  timings before cleanup; diagnostic and close errors do not replace the cause.
- Native cleanup acceptance checks the original Job descendant's acquired
  process handle at return. Sampling preparation distinguishes refusal before
  control entry from an entered or rolled-back operation; existing execution
  and inspection budgets remain unchanged.

## 0.7.1

- Kernel storage uses layout schema 5 and Orchestrator storage uses schema 4.
  Kernel execution records retain their public v2 contract.
- Execution activity records handler entry, output, waits, tool and model use,
  progress, and bounded script-output facts. Read APIs remain separate from
  execution control. Durable sampling guards keep recovery from restoring time
  after an interrupted or unacknowledged clock sample.
- Bounded child-result recovery uses a read-only final check of the parent,
  child and ancestry after its one result read. It can return a result completed
  within the original window without rerunning business work or extending its
  budget; publication acknowledgement remains a separate obligation.
- Optional managed stall supervision reserves independent capacity and enforces
  native memory limits. It preserves the original notice and business budgets
  and reports capacity shortages and pending cleanup. Linux limits worker address
  space; Windows uses Job committed-memory limits. Validation results and
  previous development-version evidence are recorded in the acceptance index.
- Cancelled result recovery archives its original obligation within the same
  bounded operation window. Transient archive failures retain both the business
  rejection and archive error, and permanent storage failures keep their cause.
  Per-record storage timeouts stay at or below the original 0.1-second cap,
  including when floating-point deadline subtraction rounds upward.
- The Effect recovery example checks durable result publication after a worker
  returns a pending outcome, within the original execution deadline and without
  repeating the file mutation.
- Formal GitHub publishing reuses the exact successful candidate's tested wheel
  and source distribution, without repeating the matrix or rebuilding packages.
  Source distributions include the linked public CI recipes and historical
  documentation measurements.
- See [execution activity and supervision](docs/EXECUTION_OBSERVABILITY.md) and
  the [acceptance index](docs/EXECUTION_OBSERVABILITY_ACCEPTANCE.md) for behavior,
  validation evidence and remaining gates.

## 0.7.0.dev0

- `Dispatcher` is the primary managed application entry point: stable request
  submission, startup binding checks, owned Host lifecycle and durable inbox.
- Background result callbacks retry independently of execution; transactional
  local SQL consumption hides notification leases and commits with its ACK.
- Read-only operational diagnostics and reproducible multiprocess SQLite
  contention measurements expose backlog, capacity and verification limits.
- Explicit authenticated local snapshot activation retires participating source
  writers before enabling a single successor. It is not cross-machine failover.
- README quick starts use the managed API and document Orchestrator schema 3.
  See [0.7 design, compatibility and validation](docs/DEV_0_7.md).

## 0.6.0 (developer preview, unreleased)

- Structured shutdown reports preserve stop/error contracts and expose worker,
  final-pump, resource-close and notification phases without post-timeout scans.
- Explicit schema/binding/full inspection levels, cooperative scan budgets and
  progress; file-only capacity reads avoid implicit page attribution.
- Bounded read-only execution/result origin lookup across same-store segments.
- Request/result correlation and independent explicit caller receipts compose
  the existing inbox schema. Delivery does not imply reception or review approval.
  See [reliability APIs](docs/SDK_RELIABILITY.md).

- Orchestrator schema 3 stores large application-state children by content digest,
  sharing history/event payloads without changing logical reads or command digests.
  Existing schema 2 requires explicit copy upgrade; Kernel remains schema 2.
- Bounded read-only storage usage and retention planning; maintenance leases guard
  validated, idempotent history/event pruning and unreachable internal-object GC.
- Non-overwriting copy upgrade/compaction, authenticated component snapshot and
  read-only restore, and conservative registry-backed terminal-Run disposal.
  See [storage maintenance scope and limits](docs/STORAGE_RETENTION.md); full
  quotas, resumable large migrations and restore activation remain unimplemented.

- Runtime identity and independent storage read/execute/resume preflight verdicts;
  unsupported Kernel/Orchestrator schemas are checked before configuring WAL.
- Synchronous `ProjectionConsumer` persists complete pages before ACK, safely
  replays idempotent effects, and drains to a fixed high-water boundary.
- Read-only work-availability and cancellation reports expose scheduling causes,
  pending delivery, execution generations, uncertainty and cleanup evidence.
- Opt-in cancellation journal schema 1 is a separate file; it does not itself change core schemas. Runtime process/thread registrations are fenced by invocation
  generation so older invocations cannot supply newer cleanup evidence.
- Typed operation constructors and Run/event views, with a packaged `py.typed` marker.
- Optional notification callback for `OrchestratorHost`: omitted callbacks leave
  notifications queued while execution and synchronization continue.
- Read-only `inspect_recoveries(run_id)` joins application task identity with
  authoritative execution and current effect records, including their revisions.
- Reliable audit consumption example and integration FAQ covering independent
  cursors, durable acceptance, replay, draining and application-owned dependency approval.
- Per-handler `handler-v1:` bindings through `Runtime.command()` and atomic,
  exactly replayable `Orchestrator.submit_task()` with optional watch/dispatch.
- Orchestrator schema 2 stores incremental Run history and compact receipt
  references; paged reads and explicit linked continuation bound active segments.
  Loading a full Run still takes work proportional to the segment's content.
- SQLite writers default to WAL/FULL, with explicit NORMAL opt-in. Read-only
  storage preflight, non-overwriting backup and SQL export support upgrades.
- Durable notification inbox with source-scoped deduplication, fenced leases,
  processing retries and atomic business SQL plus consumed marker.
- Linux supervisor cleanup uses `waitpid(..., __WALL)` and ECHILD proof instead
  of the quiet interval. Real detached fork/clone and teardown-race tests cover
  success, timeout and cancellation boundaries; parent fallback limitations remain.
- Native Windows process/script execution via Job Objects, verified on Windows
  11 x64 build 10.0.26100.9168 with Python 3.12.10. The full suite passed with
  324 tests and 30 platform-specific skips; the native runtime module passed
  16 cases with only the non-Windows refusal case skipped. Storage, Run and
  sandbox checks, packaging and five installed examples also passed. See the
  [native validation scope](docs/WINDOWS_RUNTIME.md).
- Persistent sandbox lifecycle and recovery, with an optional OpenSandbox
  adapter. The core retains zero runtime dependencies; the `opensandbox` extra
  installs `opensandbox==0.1.16` and needs an external service.

Dictionary operations and explicit dependency routing remain supported.
Orchestrator storage changes to schema 2. Applications must drain older
unversioned databases and start a new store; there is no automatic migration.
Kernel storage and execution contracts remain version 2. See [storage and upgrades](docs/STORAGE_AND_UPGRADES.md),
[task submission](docs/TASK_SUBMISSION.md), [notification inbox](docs/NOTIFICATION_INBOX.md),
[Run storage measurements](docs/RUN_STORAGE_VALIDATION.md), and [sandbox runtime](docs/SANDBOX_RUNTIME.md).

## 0.5.1 (developer preview)

This is the first standalone Dispatcher SDK release, extracted from Agent Dispatcher.
The distribution is `dispatcher-sdk` and the Python namespace is `dispatcher_sdk`.
Existing consumers must update imports and installation dependencies.

- SQLite-backed execution with leases, fences, cancellation, bounded retries,
  durable results and explicit recovery of uncertain external effects.
- Explicit Run/task operations, dependencies, waits, signals, command receipts,
  result delivery and task notifications.
- Runtime and orchestration hosts, plus process-isolated script handlers.
- Independent source and wheel builds, runtime tests, and runnable examples.

Execution contracts remain schema v2. Renaming the Python package can change
handler fingerprints. This release does not migrate live databases or frozen
commands from the original namespace; start with fresh storage and keep the
original deployment available for existing runs.

In 0.5.1, scripts required POSIX process isolation. Windows supported thread-mode handlers;
thread cancellation cannot forcibly stop a blocked external call. See
[public API and compatibility](docs/PUBLIC_API.md) for the supported boundary.
