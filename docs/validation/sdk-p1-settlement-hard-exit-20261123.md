# P1 原子结算交接硬退出验证

2026-11-23 在 Linux 隔离环境验收。宿主使用 ModPort v144 候选和实际 MCP 客户端、服务端。SDK 从独立虚拟环境的 `site-packages` 加载候选 `dispatcher-sdk 0.8.1` wheel。

控制器让独立结算库持有真实 SQLite 写锁。原生进程工作器返回后，控制器通过只读连接确认 Kernel 已提交原终态、独立日志尚无回执，随后向本次夹具的 Runtime 进程发送 `SIGKILL`。退出码为 `-9`。两个 MCP 进程保持运行。恢复进程打开同一组数据库，调用 `recover_completions`。 [故障注入记录](/tmp/dispatcher-p1-native-mcp-hardexit.7AP2JS/candidate-hard-exit/mcp-hard-exit/driver-journal-fault.json) · [强制退出后快照](/tmp/dispatcher-p1-native-mcp-hardexit.7AP2JS/candidate-hard-exit/mcp-hard-exit/observed-after-sigkill.json)

- 旧 wheel 在同一故障窗口退出。重开后调用恢复 51 次，独立结算日志仍无原回执。 [基线证据](/tmp/dispatcher-p1-native-mcp-hardexit.7AP2JS/baseline-claim-retry/mcp-hard-exit/evidence.json)
- 候选 wheel 在 Kernel 提交事务内保存待投递回执。重开后约 0.57 秒内补写一条 `recorded` 回执并确认投递，保留原 attempt/fence `1/1`、结果 ID `e0db5cdc72a0478b9855248094082a4e`、预算证据和已确认的进程回收。 [候选证据](/tmp/dispatcher-p1-native-mcp-hardexit.7AP2JS/candidate-hard-exit/mcp-hard-exit/evidence.json)
- MCP 原始请求 `682711f7-8444-4a92-b9ac-a78e78e4ece1` 发出后 14.10 秒收到原始业务错误。测试丢弃首次响应后两次重取，结果完全相同，均在原截止时间前约 137.3 秒完成。子业务入口只记录一次。 [宿主验收日志](/tmp/dispatcher-p1-native-mcp-hardexit.7AP2JS/candidate-hard-exit.log) · [宿主夹具](/tmp/dispatcher-p1-native-mcp-hardexit.7AP2JS/candidate/tests/test_p1_mcp_hard_exit.py)
- SDK 的两条原生进程测试分别覆盖正常结果与最终尝试耗尽后的原始错误。两条均在补写独立日志后丢弃投递确认，第二次重开保留相同回执、版本与业务入口次数。 [SDK 用例](/root/dispatcher-sdk/tests/test_native_settlement_hard_exit.py:83) · [安装包复验日志](/tmp/dispatcher-hardexit-sdk.A9qYYf/installed-hard-exit-recheck.log)

候选安装包在首轮及补跑中共通过 79 项 SDK 用例。补跑修正了测试处理器的版本声明和测试模块搜索路径。剩余一项旧版生命周期迁移用例在候选和旧 wheel 上均报出 v11 存储中多出 `kernel_budget_sample_receipts`。 [首轮日志](/tmp/dispatcher-hardexit-sdk.A9qYYf/installed-regression.log) · [生命周期补跑](/tmp/dispatcher-hardexit-sdk.A9qYYf/installed-lifecycle-recheck.log) · [迁移用例基线](/tmp/dispatcher-hardexit-sdk.A9qYYf/legacy-lifecycle-baseline.log)
