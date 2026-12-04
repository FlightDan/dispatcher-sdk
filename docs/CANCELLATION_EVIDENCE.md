# Cancellation evidence and recovery reports

Cancellation is a sequence of facts: an intent can be committed before delivery,
execution authority can be revoked before process cleanup finishes, and an
external effect can remain unknown after a local process exits. The report records these facts separately and identifies the exact execution
generation.

## Storage design

The optional Runtime cancellation journal uses a separate SQLite file that the
caller explicitly configures. Current Kernel storage uses schema 20 and
Orchestrator storage uses schema 7 (with in-place schema 6 compatibility); existing sandbox storage uses schema 1.
Enabling cancellation evidence creates
a separate schema-1 journal without migrating an existing active
database. Existing SDK APIs keep their default behavior.

Journal schema 1 stores immutable cancellation requests and immutable phase
receipts. A journal binds to the caller's stable `source_id` and the resolved
Kernel path. Each request also binds to a canonical command digest, execution
ID, Kernel attempt/fence, expected revision and a unique receipt ID. Repeated
cancellation calls can have separate requests; a receipt never authorizes an
execution or replaces revision/fence checks.

- Creating a journal requires an explicit path distinct from the Kernel file.
  Existing partial, foreign or unsupported journals are rejected without repair.
- Phase receipts are appended only after the corresponding fact is observed.
  Missing receipts remain unknown. Kernel cancellation, process termination,
  provider calls and journal writes cannot be one atomic transaction.
- When the Kernel cancellation operation raises, Runtime preserves that exact
  exception and captures bounded local facts without another synchronous
  diagnostic write. `observe` exposes them as `local_cancellation_diagnostics`,
  separately from durable phase receipts. They have no authority and do not
  survive Runtime restart. A request receipt, if already persisted, remains
  durable; absent failure receipts do not prove that the control operation made
  no commit. The caller must inspect canonical authority before a new action.
- Optional cancellation diagnostics share the remaining control allowance. If
  neither diagnostic store saves a phase, the same bounded local buffer retains
  its original capture time and marks it unpersisted, even when cancellation
  succeeds. This does not replace an explicitly configured cancellation journal.
- The Runtime can proceed with Kernel cancellation if the initial request
  receipt could not be saved. After a confirmed Kernel commit, the Runtime uses
  that transaction's execution snapshot to revoke local authority and attempt
  cleanup. It reports evidence-write failures after attempting cleanup. Callers
  must re-read authority before retrying.
- If cancellation requires explicit effect recovery and a later evidence write
  also fails, the exact `EffectRecoveryRequiredError` remains the raised error.
  Its cause reports the evidence-write failure and retains that failure's cause.
  Required cleanup is attempted first; neither error authorizes replay.
- Diagnostic and receipt admission share the original control deadline, including
  the final producer drain. Expired work remains pending or explicitly local;
  a new storage admission does not receive a fresh timeout. In-flight operations
  and required cleanup can still finish after that deadline, so it is not a hard
  wall-clock limit on the entire cancellation call.
- Optional phase diagnostics share one 0.1-second flush allowance within that
  deadline. Later facts stay queued for a future drain, with bounded local facts
  exposed when persistence is unconfirmed. The explicitly configured cancellation
  journal keeps its required evidence contract and original remaining allowance.
- Process completion callbacks and the parent's outcome notification retain
  optional lifecycle facts without synchronous journal I/O. The owned background
  and close drains preserve their producer identity and order; execution-claim
  and pre-spawn obligations still require durable admission. A fact queued only
  in memory is not durable proof: a crash before its outbox append leaves it
  unknown. After an evidence-write error, physical reaping can therefore already
  be complete while a read-only cleanup report remains unknown. Confirm it only
  after the exact-generation receipt is actually persisted; result publication
  and cancellation cleanup do not wait for an optional diagnostic writer.
- Receipt identity includes the original fence. Old-generation cleanup evidence
  cannot establish cleanup for a newly claimed execution.
- After restart, cancellation reports can read the Kernel-bound settlement journal
  for the original execution ID, attempt and fence. A `runtime_supervisor_reaped`
  receipt records the Runtime parent's observation. On Linux the original
  subreaper can also commit its empty worker-tree observation (`ECHILD`) and
  its launch identity in one transaction. If the Runtime exits during a worker
  wait, its surviving subreaper wakes to contain the worker and its descendants.
- For `posix_containment_and_supervisor_gone`, the reader verifies that paired
  receipt and checks the original supervisor PID via `pidfd_open` in the same
  boot and PID namespace. Only `ESRCH` establishes absence. A still-allocated
  PID (including a zombie or a reused PID), inaccessible identity, or missing
  receipt leaves this check unknown. The report gives the containment note ID,
  its commit time and the time of the absence check. Pending Effects keep their
  own recovery requirements.
- When the SDK's Linux OpenCode adapter launches a guard inside such a worker,
  its original native authorization also records the enclosing launch. If the
  guard's private receipt file is missing on reopen, the authenticated operation
  binding and the enclosing subreaper's exact containment receipt can establish
  physical cleanup. This permits workspace reconciliation. Model results and
  Effect decisions require their own evidence. Historical operations without a
  launch binding still require their original guard receipt.
- Journal readers use a read-only connection and do not initialize a file,
  synchronize the Run, reap leases, or contact providers.
- When both attempt and fence are supplied, execution inspection can expose
  bounded raw supervisor handoff observations for that exact generation from
  the selected settlement journal. Missing, malformed or oversized observations
  remain unknown. A packet or disposition is not proof of accepted results or
  process cleanup; the host must independently verify reconciliation decisions.

The journal has no upgrade or conversion operation. Schema 1 is accepted
as-is or rejected. A future schema requires a separate version and conversion
design. New evidence is available only for calls made with the journal enabled;
existing records are not backfilled. A pre-increment SDK can continue using its
unchanged core databases, but it does not produce or consume cancellation phase
receipts. Do not describe its new cancellations as covered by the journal.

## Backup and restoration

Preserve the journal alongside the Kernel, Orchestrator and registered sandbox
journals. Stop all relevant writers for a coordinated backup set; individual
SQLite backups are not an atomic multi-file snapshot. Restore the original
source identity and Kernel path with that set. A journal/path mismatch is an
error. Restore the matching path rather than rewriting the binding. Independent forks require a
different source namespace and a newly configured journal. No automatic history
merge, rebinding or in-place downgrade is provided.

## Evidence boundaries

An explicit Linux subreaper containment receipt or Windows Job zero-active-process
proof supports local process-tree cleanup for that invocation. A dead supervisor
alone does not prove that orphaned workers are gone. Other POSIX backends retain
their process-group cleanup behavior, but the full-tree fact remains unknown.
An absent PID or a restarted Runtime with no supervisor is not evidence either.
A matching local thread invocation establishes that process-tree cleanup is not
applicable; it does not prove that a blocked Python call has terminated. The
cancelling Runtime's isolation configuration alone does not identify the actual
execution backend.

Sandbox outcome and disposal evidence come from the bound lifecycle journal;
unknown create responses stay unknown until resolved with provider evidence.
Known execution results can coexist with pending or failed disposal. Outcomes
for arbitrary external actions not recorded through Effects are outside the
report's coverage. Cancelling one Task does not cancel its Run or its siblings.

See [API usage](SDK_DIAGNOSTICS_AND_PROJECTIONS.md) and the
[scenario tests](../tests/test_cancellation_report.py). This design does not
authorize publishing a release or migrating existing deployment stores.
