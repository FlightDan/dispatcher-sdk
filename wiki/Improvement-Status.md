# 0.8.0 release and acceptance status

[English](Improvement-Status.md) | [简体中文](Improvement-Status-zh-CN.md) | [Home](Home.md)

Updated 2026-11-30. This page records the v0.8.0 release scope and validation status, along with downstream acceptance that remains separate. See [GitHub Releases](https://github.com/FlightDan/dispatcher-sdk/releases) for published artifacts and tags, and [PUBLIC_API.md](../docs/PUBLIC_API.md) / [AGENT_CONTROL.md](../docs/AGENT_CONTROL.md) for current contracts.

## Version boundary

- v0.7.3 (Kernel schema 12) and v0.7.2 remain available for deployments pinned to those releases.
- v0.8.0 is the current release (Kernel schema 19, Orchestrator schema 6, Settlement Journal schema 4): adding declarative Agent control (`AgentApp`, `Orchestrator.mount_agents`), WAL 1-writer/N-reader pooling, `durability="tiered"`, zero-write `HandlerContext.budget`, 4 KiB content deduplication, dual-tier `RetentionPolicy.sliding_window` compaction, `Orchestrator.upgrade_run`, per-handler `handler-v1:` bindings and the 64 KiB `application_state` guardrail.
- Source changes, candidate wheels, the release artifact, downstream installation, real Run access and product acceptance are separate states. Earlier `0.7.x` candidates do not verify `0.8.0`.

## Acceptance status

The v0.8.0 release includes full local regression, packaging, isolated-wheel consumer installation, typing (`mypy`), documentation checks, and synthetic acceptance for WAL concurrency, sliding-window storage lifecycle, single-engine hybrid agent mounting and live upgrade/guardrails. Historical v0.7.3 split-store adoption interfaces (`Orchestrator.apply_managed_operations`, `Orchestrator.upgrade_run`, cancellation and recovery) remain preserved. Real downstream ModPort on-host acceptance remains separate from SDK release testing; see [adoption guide](../docs/SPLIT_STORE_ADOPTION.md).

## Host responsibilities

- Keep every old writer and automatic restarter excluded throughout copy, coordination and cutover. Provide a real, continuously held coordination lease and verify final durable receipts; a PID disappearing or a local marker alone does not prove isolation.
- Supply trustworthy authorization, storage identity, original execution ownership, budget and absolute deadline from authoritative sources. Preserve the existing Run and execution identities, history, deadline and budget; keep unknown facts unknown.
- Enforce the single external operation, live deadline and authoritative usage accounting. The application budget ledger records reservations and reconciliation but does not meter or intercept an external provider call.
- For external application storage, provide atomic source-version comparison, write fencing and durable receipts. The host must also constrain participants that can read the complete Run projection.
- Verify handler entry, execution settlement and business acceptance separately. SDK implementation or a successful activation call alone does not prove that the product accepted the resumed work.

Before opening or upgrading a database with v0.8.0, read [storage and upgrades](../docs/STORAGE_AND_UPGRADES.md) and [storage retention](../docs/STORAGE_RETENTION.md). v0.8.0 uses Kernel schema 19, Orchestrator schema 6 and Settlement Journal schema 4; explicit copy upgrade does not adopt a Run, retire the source or stop already-open writers.
