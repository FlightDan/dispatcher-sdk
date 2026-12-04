# Dispatcher SDK

[English](README.md) | [简体中文](README.zh-CN.md) | [Wiki](wiki/Home-zh-CN.md) | [Agent 接入导航](DocsforAgents/README.md) | [API 文档](docs/SDK.md)

Dispatcher SDK 是面向多 Agent 编程与自动化系统的嵌入式 Python 编排与持久化执行引擎。它提供多 Agent 协同调度、跨平台进程级任务隔离、全链路资源配额核算与基于 SQLite 的状态持久化能力。

核心运行时仅依赖 Python 标准库与内置 SQLite，无需额外部署消息队列、外部数据库或独立调度服务，可作为基础运行时直接集成至研发工具链、CLI 客户端、桌面应用与后端服务。

## 核心特性

- **零外部设施的嵌入式架构**：单包内置任务队列、WAL 状态存储、事件通知收件箱与会话管理，无需维护 Redis、PostgreSQL 或独立工作流集群。
- **多模式 Agent 协同编排**：支持通过 Python API 或 YAML 定义多角色拓扑，提供基于输出与版本化制品（Artifact）的数据依赖触发、运行期受控动态调用与显式返工路由。
- **权限边界与工作区隔离**：采用默认拒绝（Default-Deny）的跨角色访问控制（ACL），内置受管文件读写路径校验及私有、持久、共享工作区所有权锁，避免多 Agent 并发写冲突。
- **全链路配额与进程级回收**：统一管控请求链截止时间、Agent 调用次数、模型推理轮次、并发上限与内存预留；超时或取消时通过平台原生机制（Linux `subreaper` / Windows `Job Object`）清理受管子进程树。
- **确定性的故障恢复语义**：执行状态、会话上下文与外部副作用回执全程落盘；进程重启后支持按稳定 `request_id` 幂等续接，对结果未决的外部操作显式保留 `recovery_required` 状态以待核验。

## 架构定位对比

| 评估维度 | 常规多 Agent 编排框架 | 分布式工作流系统 | Dispatcher SDK |
| --- | --- | --- | --- |
| 基础设施与依赖 | 进程内运行，第三方依赖链较重 | 需额外部署调度服务端与外部存储 | **Python 标准库 + SQLite 嵌入式运行**，核心零第三方依赖 |
| 编码环境与进程管控 | 聚焦对话与状态图，缺乏子进程回收与目录锁 | 面向通用微服务，无内置编码工作区与角色权限模型 | **内置工作区所有权锁、文件工具边界与系统级子进程树清理** |
| 资源与预算治理 | 需在业务层自行维护计数与超时透传 | 支持步骤超时，无模型轮次与多级调用配额核算 | **全链路自动继承时间窗口、调用次数、模型轮次与内存预留** |
| 任务混编能力 | 确定性工具多作为普通内联函数执行 | 擅长确定性步骤，缺少原生多 Agent 协同原语 | **支持多 Agent 工作流与确定性 Python 任务共享同一持久化内核** |

## 安装

环境要求：Python 3.10 及以上版本。正式版本通过 [GitHub Releases](https://github.com/FlightDan/dispatcher-sdk/releases) 分发 wheel 包（未配置公开 PyPI 发布）。

```sh
# 从 GitHub Releases 安装核心执行与编排引擎（零第三方依赖）
python3 -m pip install https://github.com/FlightDan/dispatcher-sdk/releases/download/v0.8.3/dispatcher_sdk-0.8.3-py3-none-any.whl

# 安装可选的 YAML 配置解析支持（声明式多 Agent）
python3 -m pip install "dispatcher-sdk[agents] @ https://github.com/FlightDan/dispatcher-sdk/releases/download/v0.8.3/dispatcher_sdk-0.8.3-py3-none-any.whl"

# 或从本地源码目录安装
python3 -m pip install -e ".[agents]"
```

使用默认编码运行时驱动真实模型任务前，需确保宿主环境已安装 `opencode` 可执行文件，并配置对应的模型服务凭据（如环境变量 `OPENAI_API_KEY` 或 `ANTHROPIC_API_KEY`）。如需对接远程沙箱服务，可选装 `python3 -m pip install "dispatcher-sdk[opensandbox] @ https://github.com/FlightDan/dispatcher-sdk/releases/download/v0.8.3/dispatcher_sdk-0.8.3-py3-none-any.whl"`。

## 快速开始

### 1. 声明并调用单个编程 Agent

通过 `ApplicationSpec` 与 `AgentSpec` 定义一个受限于指定代码目录的 `coder` 角色，并通过 `AgentApp` 启动本地受管宿主执行任务：

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "coder": AgentSpec(
            "coder",
            files={"read": ["src", "tests"], "write": ["src"]},
            tools={"shell": False},
        )
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    task = app.coder("分析 src 目录下的代码结构并给出优化建议")
    print(task.wait(timeout=120))
```

同等配置也可声明为 `agents.yaml`：

```yaml
schema_version: 1
defaults:
  runtime:
    model: openai/gpt-4o
agents:
  coder:
    files:
      read: ["src", "tests"]
      write: ["src"]
    tools:
      shell: false
```

通过 `AgentApp.from_file("agents.yaml")` 在 Python 中加载并同步调用：

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp

with AgentApp.from_file("agents.yaml", state_dir="./agent-state") as app:
    print(app.run_once("coder", "分析 src 目录下的代码结构并给出优化建议", timeout=120))
```

或直接使用内置命令行工具完成无副作用环境预检与单次调用：

```sh
dispatcher-agents doctor -f agents.yaml
dispatcher-agents run -f agents.yaml -a coder "分析 src 目录下的代码结构并给出优化建议"
```

### 2. 多 Agent 协同与任务交接

Dispatcher SDK 支持**声明式数据流交接**与**运行期受控委派**两种多 Agent 协作模式。

**（1）声明式数据依赖交接（DAG）**

下游角色通过 `inputs` 引用上游角色的输出（`output`）或已发布制品（`artifacts.<name>`）。引擎自动解析依赖拓扑，在上游节点完成且必需制品就绪后调度下游节点：

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "planner": AgentSpec("planner"),
        "coder": AgentSpec(
            "coder",
            inputs={"plan": {"ref": "planner.output"}},
            files={"read": ["src", "tests"], "write": ["src"]},
            output={"declared": {"patch": {}}, "required": ["patch"]},
        ),
        "reviewer": AgentSpec(
            "reviewer",
            inputs={
                "plan": {"ref": "planner.output"},
                "patch": {"ref": "coder.artifacts.patch"},
            },
        ),
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    root = app.planner("为订单结算模块补充幂等校验方案")
    root.run.wait(timeout=300)
    for invocation in root.run.invocations:
        snap = invocation.snapshot
        print(snap["agent"], snap["state"])
```

**（2）运行期动态委派（ACL 授权调用）**

跨角色主动调用默认拒绝。通过 `can_invoke`（同步调用并等待结果）或 `can_send`（异步派发并共享当前 Run 预算）显式声明调用权限后，主控 Agent 可在执行过程中按需调度子 Agent：

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "lead": AgentSpec("lead", can_invoke=["coder", "reviewer"]),
        "coder": AgentSpec("coder", files={"read": ["src"], "write": ["src"]}),
        "reviewer": AgentSpec("reviewer"),
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    task = app.lead("定位并修复登录接口超时重试缺陷，修改完成后交由 reviewer 复核")
    print(task.wait(timeout=300))
```

### 3. 资源配额治理与确定性任务托管

**（1）Agent 并发度、内存预留与预算控制**

应用层可统一设定最大活跃并发数、内存预留准入池及单次请求链预算（截止时间、Agent 调用上限、模型推理轮次）；单个角色可在此范围内进一步收紧配额。当父 Agent 等待子调用返回时，会自动释放活跃执行槽位并保留内存预留，引擎同步检测潜在的资源等待环：

<!-- example-requires: opencode -->
```python
from dispatcher_sdk.agents import AgentApp, AgentSpec, ApplicationSpec

spec = ApplicationSpec(
    {
        "coder": AgentSpec(
            "coder",
            concurrency={"agent": 2},
            workspace={"mode": "private"},
            budget={"seconds": 300, "model_turns": 20},
        )
    },
    defaults={
        "runtime": {"model": "openai/gpt-4o"},
        "concurrency": {"application": 4},
        "resources": {
            "memory": {
                "capacity_bytes": 2 * 1024**3,
                "reservation_bytes": 512 * 1024**2,
            }
        },
        "budget": {
            "seconds": 600,
            "agent_calls": 16,
            "model_turns": 40,
        },
    },
)

with AgentApp(spec, state_dir="./agent-state") as app:
    task = app.coder("重构日志序列化模块并验证兼容性")
    result = task.wait(timeout=300)
    usage = task.run.usage
    print("result:", result)
    print("agent_calls:", usage["agent_calls"]["spent"], "/", usage["agent_calls"]["allowance"])
    print("model_turns:", usage["model_turns"]["spent"], "/", usage["model_turns"]["allowance"])
```

**（2）本地 Python 任务的进程隔离与断点恢复**

对于确定性的本地函数或脚本执行，可直接使用 `Dispatcher` 接口（亦可通过 `app.mount_agents(...)` 将上述多 Agent 编排挂载至同一 `Dispatcher` 引擎）。任务默认在独立进程中受控运行，超时自动回收，且重启应用后可通过原 `request_id` 直接读取持久化结果：

```python
from pathlib import Path
import tempfile
import time

from dispatcher_sdk import Dispatcher, sdk_handler


@sdk_handler(revision="check-v1")
def run_check(payload, context):
    if payload.get("slow"):
        time.sleep(5)
    return {"files_checked": len(payload["files"])}


def main():
    with tempfile.TemporaryDirectory() as directory:
        db = Path(directory) / "tasks.sqlite3"
        with Dispatcher(db, {"check": run_check}) as app:
            stuck = app.submit("check", {"files": ["a.py"], "slow": True}, request_id="chk-1", timeout_seconds=0.5)
            stuck.wait(timeout=10)
            print("stuck:", stuck.state)

            ok = app.submit("check", {"files": ["a.py", "b.py"]}, request_id="chk-2", timeout_seconds=5)
            print("ok:", ok.wait(timeout=10)["value"])

        with Dispatcher(db, {"check": run_check}) as reopened:
            recovered = reopened.task("chk-2")
            print("reopened:", recovered.state, recovered.wait(timeout=5)["value"])


if __name__ == "__main__":
    main()
```

```text
stuck: timed_out
ok: {'files_checked': 2}
reopened: succeeded {'files_checked': 2}
```

## 架构分层

SDK 按职责划分为三层公共接口，业务系统可按需组合接入：

| 模块层级 | 核心接口 | 职责说明 |
| --- | --- | --- |
| **多 Agent 控制层** | `AgentApp`、`ApplicationSpec`、`AgentServer`、`dispatcher-agents` | 负责角色定义、依赖拓扑调度、持久会话、访问控制、工作区锁、Goal 验证与多维配额治理 |
| **托管应用与混编层** | `Dispatcher`、`Task`、`@sdk_handler`、`mount_agents` | 提供单库托管执行、幂等任务提交、持久化通知收件箱，以及确定性任务与多 Agent 的单引擎混合挂载 |
| **编排与执行内核层** | `Orchestrator`、`Kernel`、`ScriptSpec`、`SandboxBackend` | 提供底层状态机原语、进程隔离控制、外部副作用回执裁决（`effects.execute_once`）、分级 WAL 存储与远程沙箱适配 |

## 运行与安全边界

- **进程隔离与安全沙箱的区别**：默认进程隔离用于管理可信代码的执行生命周期（超时控制、取消与后代进程清理），不构成针对不可信代码的文件系统或网络隔离沙箱。执行不可信生成代码需结合宿主审查或接入远程 [沙箱后端](docs/SANDBOX_RUNTIME.md)（如 [OpenSandbox 适配器](docs/SANDBOX_ADAPTERS.md)）。
- **工具权限的作用范围**：`files.read` 与 `files.write` 作用于 SDK 内置文件工具的路径与句柄校验（拒绝通配符、路径越界与符号链接替换）；若宿主显式授予 `tools.shell` 或本地 MCP 服务权限，对应原生进程不受 SDK 文件工具路径策略限制。
- **未决外部副作用的恢复策略**：SDK 不自动回滚已发生的外部写入或网络调用。当进程中断导致外部操作结果不确定时，任务将进入 `recovery_required` 或隔离状态，需由宿主依据外部证据执行显式裁决（详见 [恢复与副作用指南](docs/SDK_RECOVERY.md)）。
- **版本升级与存储迁移**：后台任务运行期间宿主进程需保持存活。跨版本打开既有状态目录或 SQLite 数据库前，请先查阅 [存储与升级指南](docs/STORAGE_AND_UPGRADES.md) 与 [公开 API 兼容性说明](docs/PUBLIC_API.md) 并执行显式迁移。

## 文档索引

- **多 Agent 控制层**：[Agent 控制层参考文档](docs/AGENT_CONTROL.md) | [Wiki：Agent 控制指南](wiki/Agent-Control-zh-CN.md)
- **托管任务与通知消费**：[统一应用接口](docs/MANAGED_APPLICATION.md) | [原子任务提交](docs/TASK_SUBMISSION.md) | [持久化通知收件箱](docs/NOTIFICATION_INBOX.md)
- **运行观测与停滞监管**：[执行观测与监管指南](docs/EXECUTION_OBSERVABILITY.md) | [进程清理证据说明](docs/CANCELLATION_EVIDENCE.md)
- **底层编排、恢复与沙箱**：[SDK 编排操作](docs/SDK.md) | [故障恢复与外部副作用](docs/SDK_RECOVERY.md) | [远程沙箱运行时](docs/SANDBOX_RUNTIME.md) | [Windows 运行时说明](docs/WINDOWS_RUNTIME.md)
- **存储维护与工程接入**：[存储与升级](docs/STORAGE_AND_UPGRADES.md) | [存储保留策略](docs/STORAGE_RETENTION.md) | [Coding Agent 接入索引](DocsforAgents/README.md)

参与开发与测试请阅读 [CONTRIBUTING.md](CONTRIBUTING.md)，安全漏洞报告请参见 [SECURITY.md](SECURITY.md)，源码溯源记录见 [PROVENANCE.md](PROVENANCE.md)。

## 许可证

Dispatcher SDK 基于 [Apache License 2.0](LICENSE) 开源发布。完整许可条款见 [LICENSE](LICENSE)，版权与署名声明见 [NOTICE](NOTICE)。
