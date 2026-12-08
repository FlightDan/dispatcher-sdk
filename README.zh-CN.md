# dispatcher-sdk（`0.9.0.dev1`）

基于 **DBOS Transact Python**、内置 FreeHand 范式 **BashHarness**（标准库 `StdlibSSEClient`）、不可变三元组交接（`Schema data + CAS Artifact + Git Commit SHA`）、零 Token `testrun` 仿真与操作系统级 Agent 治理的极简响应式智能体工作流 SDK。

## 核心特性（`0.9.0.dev1`）

- **DBOS 单库持久化**：默认本地单文件 `<state_dir>/state.sqlite3`（无任何伴生 `.sqlite3`），生产环境原生兼容 PostgreSQL（`postgresql://...`）。
- **Python 极简响应式工作流（`@workflow` / `@subworkflow` / `@step` / `Role[key]`）**：
  - 零内存挂起与重放，按 `input_lineage` 精确局部返工并保留 `keyed` 会话上下文。
  - `ctx.converge(...)` 与 `turn.decide(...)` 统一裁决（`ok` / `rework` / `retry` / `wait` / `waive` / `escalate` / `abort`），内置熔断器与分支督导（`SupervisionPolicy`）。
  - 不可变三元组交付与临时裸 Git 检出、三路合并及脏工作区拦截。
- **保留的两项确定性步骤小功能**：
  - `ctx.exec(cmd, timeout=...)`：支持环境凭证隔离、工作目录约束、硬超时与进程树清理的子进程执行。
  - `@step(timeout_seconds=..., isolate_process=True)`：可选子进程隔离执行、硬超时强杀与进程树回收。
- **零 Token 干跑与可观测图导出**：`testrun_workflow` 与 `dispatcher-agents testrun` 可发现 `dead_agent`、`empty_rework_targets`、`lost_session_continuity`、`broken_handoff`，支持导出 Mermaid 与交互式 HTML SVG。
- **Agent 控制面与解耦适配器**：默认拒绝 `can_invoke` / `can_send`、动态吊销权限、`.AgentAppinfo` 原子工作区锁、子进程回收证明、外部副作用不确定性隔离（`IntentMachine`），以及完全解耦的 `adapters/`（`CallableAgentAdapter`、`HeadlessCLIAdapter`、`OpenCodeAdapter`、`OpenSandboxBackend`）。

> **`0.9.0.dev0` 退役说明**：直接退役旧版 `Dispatcher`、`Orchestrator`、`execution_kernel` 与 `orchestrator`，相关进程隔离与超时控制由 `ctx.exec` 与 `@step(..., timeout_seconds=..., isolate_process=True)` 承担。

## 快速开始

- 工作流示例：[examples/quickstart_workflow.py](examples/quickstart_workflow.py)
- 控制面示例：[examples/quickstart_agents.py](examples/quickstart_agents.py)
- 公开 API 文档：[docs/PUBLIC_API.md](docs/PUBLIC_API.md)
- Agent 控制面文档：[docs/AGENT_CONTROL.md](docs/AGENT_CONTROL.md)
