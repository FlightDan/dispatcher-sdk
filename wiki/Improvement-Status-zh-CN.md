# 0.8.0 发布与验收状态

[English](Improvement-Status.md) | [简体中文](Improvement-Status-zh-CN.md) | [首页](Home-zh-CN.md)

更新于 2026-11-30。本页记录 v0.8.0 发布范围与验证状态，以及仍单独推进的下游接入验收。发布制品和标签见 [GitHub Releases](https://github.com/FlightDan/dispatcher-sdk/releases)，详细契约见 [公共 API 文档](../docs/PUBLIC_API.md) 与 [Agent 控制文档](../docs/AGENT_CONTROL.md)。

## 版本边界

- v0.7.3（Kernel schema 12）与 v0.7.2 仍供固定使用历史版本的部署查阅。
- v0.8.0 是当前发布版（Kernel schema 19、Orchestrator schema 6、Settlement Journal schema 4）：新增声明式 Agent 控制层（`AgentApp`、`Orchestrator.mount_agents`）、WAL 单写多读连接池、`durability="tiered"`、零写入 `HandlerContext.budget`、4 KiB 内容去重、双层 `RetentionPolicy.sliding_window` 清理、`Orchestrator.upgrade_run`、每处理器独立 `handler-v1:` 绑定及 64 KiB `application_state` 上限护栏。
- 源码修改、候选 wheel、正式发布制品、下游安装、真实 Run 接入和产品验收是不同状态；历史版本验证不能替代当前发布版测试。

## 验收状态

v0.8.0 包含完整本地单元测试、打包与独立隔离 wheel 消费者安装套件、`mypy` 类型检查、文档与示例检查，以及 WAL 并发、滑动窗口生命周期、单引擎混合挂载、在线受控升级与护栏验收测试。v0.7.3 的分离存储接入（`Orchestrator.apply_managed_operations`、`upgrade_run`、取消与恢复）能力完整保留。真实下游 ModPort 现场验收与 SDK 发布测试分别核对，具体约束见[接入说明](../docs/SPLIT_STORE_ADOPTION.md)。

## 宿主责任

- 在复制、协调和切换期间持续排除所有旧 writer 和自动重启者。提供真实且持续持有的协调租约，并核验最终持久化回执；PID 消失或本地标记本身不能证明隔离。
- 从权威来源提供可信授权、存储身份、原执行归属、预算和绝对 deadline。保留原 Run 和执行身份、历史、截止时间及预算；未知事实继续标为未知。
- 执行唯一外部操作、实时期限和权威用量记账。应用预算账本可以记录预留及对账，但不会计量或拦截外部服务调用。
- 使用外部应用存储时，适配器必须提供原子源版本比较、写入 fencing 和持久回执。宿主还须约束能够读取完整 Run 投影的参与方。
- 分别核验 handler 已进入、执行已结算和业务验收通过。SDK 实现完成或激活调用成功，本身不能证明产品接受了恢复后的工作。

使用 v0.8.0 打开或升级数据库前，先阅读[存储与升级](../docs/STORAGE_AND_UPGRADES.md)与[存储保留与维护](../docs/STORAGE_RETENTION.md)。v0.8.0 使用 Kernel schema 19、Orchestrator schema 6 和 Settlement Journal schema 4；显式复制升级不会接入 Run、退役源库或停止已经打开的 writer。
