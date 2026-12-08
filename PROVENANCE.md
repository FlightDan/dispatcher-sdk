# Source provenance

Dispatcher SDK was originally extracted on 2026-09-07 from the generic SDK and kernel in
[FlightDan/agent_dispatcher](https://github.com/FlightDan/agent_dispatcher) and refactored in
cleanroom form for `0.9.0.dev0`. Pre-`0.9.0` history and the legacy `v0.8.3` codebase remain
archived on the local `v0.8-archive` branch.

- Distribution name: `dispatcher-sdk` (import package: `dispatcher_sdk`, `src/` layout).
- Core persistence: DBOS Transact Python (`dbos>=3.0.0,<4`) over a single `<state_dir>/state.sqlite3` database or PostgreSQL (`postgresql://...`).
- Core HTTP/SSE client (`StdlibSSEClient`) uses only the Python standard library; optional runtime/adapter integrations live in `dispatcher_sdk.adapters` or extras (`[agents]`, `[opensandbox]`).
- `LICENSE` and `NOTICE` retain the Apache-2.0 license and copyright attribution.
