# 0.8.3 发布与验收状态

[English](Improvement-Status.md) | [简体中文](Improvement-Status-zh-CN.md) | [首页](Home-zh-CN.md)

更新于 2026-12-04。本页记录 v0.8.3 发布范围与验证状态，以及仍单独推进的下游接入验收。发布制品和标签见 [GitHub Releases](https://github.com/FlightDan/dispatcher-sdk/releases)，详细契约见 [公共 API 文档](../docs/PUBLIC_API.md) 与 [Agent 控制文档](../docs/AGENT_CONTROL.md)。

## 版本边界

- v0.7.3（Kernel schema 12）与 v0.7.2 仍供固定使用历史版本的部署查阅。
- v0.8.3 使用 Kernel schema 20、Orchestrator schema 7（同时在现有 schema 6 库上保留传统非分块读写兼容性）、Agent 控制存储 schema 2 与 Settlement Journal schema 4：新增 Agent 状态目录整包预检与升级（`inspect_agent_state_dir`、`upgrade_agent_state_dir`）、worker 启动前构造失败释放 `host.lock`、按 schema 门控的分块内容格式（`list_chunks`/`dict_chunks`）、`upgrade_agent_store` 统一目录与文件宿主锁语义、CLI `--json` 结构化错误输出以及将可重复功能契约测试完整纳入 CI 门禁。
- 源码修改、候选 wheel、正式发布制品、下游安装、真实 Run 接入和产品验收是不同状态；历史版本验证不能替代当前发布版测试。

## 验收状态

v0.8.3 包含完整本地单元测试、打包与独立隔离 wheel 消费者安装套件、跨版本 wheel（`0.8.1`/`0.8.2`/`0.8.3`）迁移与回退验证、`mypy` 类型检查、文档与示例检查、真实 OpenCode 活动/背压验证以及 `--run-perf --json-report` 专用性能验证。真实下游 ModPort 现场验收与 SDK 发布测试分别核对，具体约束见[接入说明](../docs/SPLIT_STORE_ADOPTION.md)。

## 宿主责任

- 在复制、协调和切换期间持续排除所有旧 writer 和自动重启者。提供真实且持续持有的协调租约，并核验最终持久化回执；PID 消失或本地标记本身不能证明隔离。
- 从权威来源提供可信授权、存储身份、原执行归属、预算和绝对 deadline。保留原 Run 和执行身份、历史、截止时间及预算；未知事实继续标为未知。
- 执行唯一外部操作、实时期限和权威用量记账。应用预算账本可以记录预留及对账，但不会计量或拦截外部服务调用。
- 使用外部应用存储时，适配器必须提供原子源版本比较、写入 fencing 和持久回执。宿主还须约束能够读取完整 Run 投影的参与方。
- 分别核验 handler 已进入、执行已结算和业务验收通过。SDK 实现完成或激活调用成功，本身不能证明产品接受了恢复后的工作。

使用 v0.8.3 打开或升级数据库前，先阅读[存储与升级](../docs/STORAGE_AND_UPGRADES.md)与[存储保留与维护](../docs/STORAGE_RETENTION.md)。v0.8.3 使用 Kernel schema 20、Orchestrator schema 7（并保持 schema 6 兼容）、Agent 控制 schema 2 与 Settlement Journal schema 4；显式复制升级不会接入 Run、退役源库或停止已经打开的 writer。
