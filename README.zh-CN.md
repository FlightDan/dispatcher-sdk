# dispatcher-sdk（`0.9.0.dev2`）

基于 **DBOS Transact Python**、内置 FreeHand 范式 **BashHarness**（标准库 `StdlibSSEClient`）、不可变三元组交接（`Schema data + CAS Artifact + Git Commit SHA`）、零 Token `testrun` 仿真与操作系统级 Agent 治理的极简响应式智能体工作流 SDK。

## 核心特性（`0.9.0.dev2`）

- **DBOS 单库持久化**：默认本地单文件 `<state_dir>/state.sqlite3`（无任何伴生 `.sqlite3`），生产环境原生兼容 PostgreSQL（`postgresql://...`）。
- **Python 极简响应式工作流（`@workflow` / `@subworkflow` / `@step` / `Role[key]`）**：
  - 零内存挂起与重放（`snap = await role[key](...)`、`batch = await ctx.all([...])`），按 `input_lineage` 精确局部返工并支持有界 `keyed` 会话轮转与连续上下文。
  - 扁平化 `await` + `if snap.fault:`（或 `if not snap.ok:`）内联故障语法糖：开启 `ctx.converge(..., inline_faults=True)` 或 `with ctx.inline_faults():` 后无需嵌套 `try/except`，直接读取 `Snapshot.ok` / `.fault` 与 `SnapshotBatch.ok` / `.fault`，配合重放安全的事务计数器 `ctx.counter(...)`（支持 `+= 1`）与状态变量 `ctx.var(...)`，按阶段独立统计并调用 `turn.dispatch_fault(...)`、`turn.review(...)` + `turn.apply(...)` 或 `turn.park(...)`。
  - `ctx.converge(...)` 与 `turn.decide(...)` 统一裁决（`ok` / `rework` / `retry` / `wait` / `waive` / `escalate` / `abort`），内置熔断器、分支督导（`SupervisionPolicy`）与声明式返工冲突策略（`rework_conflict_policy`）。
  - 不可变三元组交付与临时裸 Git 检出、三路合并及脏工作区拦截。
- **保留的两项确定性步骤小功能**：
  - `ctx.exec(cmd, timeout=...)`：支持环境凭证隔离、工作目录约束、硬超时与进程树清理的子进程执行。
  - `@step(timeout_seconds=..., isolate_process=True)`：可选子进程隔离执行、硬超时强杀与进程树回收。
- **零 Token 干跑与可观测图导出**：`testrun_workflow` 与 `dispatcher-agents testrun` 可发现 `dead_agent`、`empty_rework_targets`、`lost_session_continuity`、`broken_handoff`，支持导出 Mermaid 与交互式 HTML SVG。
- **Agent 控制面与解耦适配器**：默认拒绝 `can_invoke` / `can_send`、动态吊销权限、`.AgentAppinfo` 原子工作区锁、子进程回收证明、外部副作用不确定性隔离（`IntentMachine`），以及完全解耦的 `adapters/`（`CallableAgentAdapter`、`HeadlessCLIAdapter`、`OpenCodeAdapter`、`OpenSandboxBackend`）。

> **`0.9.0.dev0` 退役说明**：直接退役旧版 `Dispatcher`、`Orchestrator`、`execution_kernel` 与 `orchestrator`，相关进程隔离与超时控制由 `ctx.exec` 与 `@step(..., timeout_seconds=..., isolate_process=True)` 承担。

## 快速开始

支持纯正 Python 风格的 `await` 响应式拉取与扁平 `if snap.fault:`（`if not snap.ok:`）内联故障分支语法糖：

```python
@workflow
async def build_and_verify(ctx, spec: dict):
    build_faults = ctx.counter("build_faults", reset_on_reopen=True)
    for turn in ctx.converge("dev", inline_faults=True):
        code = await coder["main"](spec)
        if code.fault:  # 等价于 `if not code.ok:`；并发批次可用 `batch = await ctx.all([...]); if not batch.ok:`
            build_faults += 1
            if build_faults > 3:
                await turn.park("构建故障次数超限", fault=code.fault)
            await turn.dispatch_fault(code.fault)

        verdict = await turn.review(reviewer, code)
        if verdict.fault:
            await turn.dispatch_fault(verdict.fault)
        if verdict.ok and await turn.apply(verdict):
            return code.data
        await turn.apply(verdict)
```

- 工作流示例：[examples/quickstart_workflow.py](examples/quickstart_workflow.py)
- 控制面示例：[examples/quickstart_agents.py](examples/quickstart_agents.py)
- 公开 API 文档：[docs/PUBLIC_API.md](docs/PUBLIC_API.md)
- Agent 控制面文档：[docs/AGENT_CONTROL.md](docs/AGENT_CONTROL.md)
