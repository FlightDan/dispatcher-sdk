# Dispatcher SDK 0.8.2 Audit Evidence Summary (2026-12-04)

## Scope

This plain-text summary records the test conditions, cross-version probes, and benchmark setups referenced by [SDK_0_8_2_AUDIT_20261204.zh-CN.md](../SDK_0_8_2_AUDIT_20261204.zh-CN.md) without embedding binary archive artifacts in the source distribution.

- Environment: Python 3.12.3, Linux x86_64, SQLite 3.45.1, OpenCode 1.18.32.
- Published wheels compared: `v0.8.1` and `v0.8.2` from `FlightDan/dispatcher-sdk` GitHub Releases in isolated virtual environments, plus PyYAML `6.0.4` for CLI configuration validation.

## Cross-version and Regression Probes

1. **Agent state directory upgrade (`0.8.1 -> 0.8.2`)**: Created completed, queued, and interrupted in-flight invocations under `0.8.1`, then tested `run_preflight`, `upgrade_agent_store`, `upgrade_storage`, same-process reopen, and fresh-process reopen under `0.8.2`.
2. **Schema-6 chunked content rollback**: Wrote a 3,000-element list projection under `0.8.1`, appended a new revision under `0.8.2`, and verified `0.8.1` `inspect_storage(check="full")` vs `get_run` behavior (addressed in `0.8.3` via Orchestrator schema 7 and AST chunk detection).
3. **CLI machine-readable diagnostics**: Exercised `dispatcher-agents doctor --json` and `dispatcher-agents run --json` against legacy state directories prior to model invocation.
4. **Native OpenCode & proxy backpressure**: Executed `test_agent_native_activity_e2e` and `test_agent_proxy_backpressure_e2e` against OpenCode `1.18.32` with local synthetic streaming endpoints.

## Entrypoint Latency & Contention Setup

- Compared LangGraph `1.2.25` (`langgraph-checkpoint-sqlite 3.1.3`), DBOS Transact Python `3.7.0`, `Orchestrator`, and `AgentApp` across 1 warmup + 12 serial two-step iterations on isolated SQLite databases.
- Executed `scripts/benchmark_sqlite_contention.py --workers 4 --items-per-worker 25 --payload-bytes 256 --durability full --capacity-limit-exercise` (100/100 succeeded, 0 busy errors).
