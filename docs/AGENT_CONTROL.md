# Agent Control Plane (`0.9.0.dev1`)

The cleanroom Agent Control Plane replaces legacy custom WAL/outbox threads with **DBOS Transact Python**, deterministic pure-function host state machines (`IntentMachine`, `ReapMachine`, `TicketLineageMachine`), OS process-tree reaping (`PR_SET_CHILD_SUBREAPER` + HMAC-signed receipts on POSIX, Job Objects on Windows), and `openat2`/`O_NOFOLLOW` file confinement.

## Highlights

1. **Single Database (`state.sqlite3` or `postgresql://`)**: Zero sidecar `.sqlite3` files. Every DBOS workflow/step record and SDK control/workflow table shares one engine and transaction manager (`DatabaseManager`), storing only `< 16 KiB` (`MAX_DB_HANDLE_BYTES`) structured JSON handles while offloading large blobs and repository trees to disk CAS (`.sdk/blobs/`) and bare Git (`.sdk/git/repo.git`).
2. **Workspace Roots & `.AgentAppinfo` Mutex**:
   - Writable `persistent` and `shared` directories use a tiny JSON marker `.AgentAppinfo` (auto-ignored via `.git/info/exclude`) as an atomic lease instead of creating `workspace.sqlite3`.
   - Host startup validates `workspace_roots` strictly without mutating caller state (`preflight_workspace_roots`, read-only `read_persisted_roots_readonly`), allowing non-overlapping supersets and refusing shrinking roots when unfinished runs exist.
3. **Authorization & Governance**:
   - Default-deny 5-action ACLs (`invoke`, `send`, `read_artifacts`, `cancel`, `resume`, with `can_invoke` / `can_send` / `can_cancel` caller sugar) enforced inside `AgentApp.invoke` (including `resume_from`), `AgentApp.send`, `AgentApp.read_artifacts`, `AgentApp.cancel`, `Invocation`, and child-tool relays (`agent_call`, `agent_send`, `agent_wait`, `agent_cancel`).
   - `app.revoke_permissions(agent, request_id=...)` cancels active invocations across child subtrees and blocks queued work until restored.
   - Force termination & post-task cleanup: `AgentApp.terminate(...)`, `AgentRun.terminate()` / `.cancel()`, `Invocation.terminate()`, `WorkflowEngine.cancel_run(...)` / `WorkflowRun.cancel()`, and `dispatcher-agents terminate` / `dispatcher-agents cancel` CLI commands (`--invocation-id`, `--run-id`, `--agent`, `--all`, `--wait`).
   - `completion.mode: goal` validates results inside the same session via host-registered `validators`.
4. **Indeterminate Side-Effect Safety**:
   - External actions follow `not_launched -> performing -> completed | recovery_required`.
   - On startup or DBOS replay after a `SIGKILL` crash, active `performing` intents quarantine as `recovery_required`, preventing duplicate retries until manually cleared via `app.resolve_recovery(...)` or `dispatcher-agents resolve`.
5. **Swappable Model Client (`ModelClient`)**:
   - `StdlibSSEClient` streams OpenAI and Anthropic tool-calling SSE responses using only Python standard library modules (`urllib.request`, `http.client`).
   - Any external LLM SDK client implementing `ModelClient.complete_turn(...)` can be injected via `AgentApp(..., model_client=...)` or `open_agents(..., model_client=...)`.
