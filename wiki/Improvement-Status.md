# 0.8.3 release and acceptance status

[English](Improvement-Status.md) | [简体中文](Improvement-Status-zh-CN.md) | [Home](Home.md)

Updated 2026-12-04. This page records the v0.8.3 release scope and validation status, along with downstream acceptance that remains separate. See [GitHub Releases](https://github.com/FlightDan/dispatcher-sdk/releases) for published artifacts and tags, and [PUBLIC_API.md](../docs/PUBLIC_API.md) / [AGENT_CONTROL.md](../docs/AGENT_CONTROL.md) for current contracts.

## Version boundary

- v0.7.3 (Kernel schema 12) and v0.7.2 remain available for deployments pinned to those releases.
- v0.8.3 uses Kernel schema 20, Orchestrator schema 7 (with in-place schema 6 legacy non-chunked read/write compatibility), Agent control schema 2, and Settlement Journal schema 4: adding whole-directory Agent preflight/upgrade (`inspect_agent_state_dir`, `upgrade_agent_state_dir`), pre-worker host lock release, schema-versioned content chunking (`list_chunks`/`dict_chunks` gated to schema 7), unified host-lock semantics in `upgrade_agent_store`, structured CLI `--json` error reporting, and full functional contract coverage in CI shards.
- Source changes, candidate wheels, the release artifact, downstream installation, real Run access and product acceptance are separate states. Earlier `0.7.x` or `0.8.x` candidates do not verify `0.8.3`.

## Acceptance status

The v0.8.3 release includes full local regression, packaging, isolated-wheel consumer installation, cross-wheel (`0.8.1`/`0.8.2`/`0.8.3`) migration and binary rollback checks, typing (`mypy`), documentation checks, native OpenCode activity/backpressure acceptance, and the dedicated `--run-perf --json-report` tier. Real downstream ModPort on-host acceptance remains separate from SDK release testing; see [adoption guide](../docs/SPLIT_STORE_ADOPTION.md).

## Host responsibilities

- Keep every old writer and automatic restarter excluded throughout copy, coordination and cutover. Provide a real, continuously held coordination lease and verify final durable receipts; a PID disappearing or a local marker alone does not prove isolation.
- Supply trustworthy authorization, storage identity, original execution ownership, budget and absolute deadline from authoritative sources. Preserve the existing Run and execution identities, history, deadline and budget; keep unknown facts unknown.
- Enforce the single external operation, live deadline and authoritative usage accounting. The application budget ledger records reservations and reconciliation but does not meter or intercept an external provider call.
- For external application storage, provide atomic source-version comparison, write fencing and durable receipts. The host must also constrain participants that can read the complete Run projection.
- Verify handler entry, execution settlement and business acceptance separately. SDK implementation or a successful activation call alone does not prove that the product accepted the resumed work.

Before opening or upgrading a database with v0.8.3, read [storage and upgrades](../docs/STORAGE_AND_UPGRADES.md) and [storage retention](../docs/STORAGE_RETENTION.md). v0.8.3 uses Kernel schema 20, Orchestrator schema 7 (with in-place schema 6 compatibility), Agent control schema 2, and Settlement Journal schema 4; explicit copy upgrade does not adopt a Run, retire the source or stop already-open writers.
