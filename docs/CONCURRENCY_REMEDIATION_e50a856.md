# SDK 并发审计修复与验证

基线为 `e50a8564613fdbfad7ffdac0d461126e38ebee09`。原始反例和严重度见[审计报告](CONCURRENCY_AUDIT_e50a856.md)。下文的行为适用于本次工作区实现。

## 修复计划和验收条件

1. **先封住重复执行窗口（F01、F03、F04）。** 将逻辑操作键、执行代和结果持久化。在“结果落库前”和“结果落库后”分别终止解释器，用重启后的实际动作次数及返回值验收。
2. **再修复控制权与资源争用（F02、F05–F08、F14）。** 固定取消目标，核实执行所有权，按会话串行写入，保护 Blob 从发布到结算的整个窗口。分别用事务回滚、活跃执行者、两个 worker、并行 GC 和真实数据库行锁验收。
3. **最后修复跨组件交接（F09–F13、F15）。** 检查调用的订阅者、通知接收者、Git 调用方、DBOS 路由及后继工作区所有者实际拿到的结果。
4. **检验兼容性。** 从基线生成旧数据库后运行新迁移，回放旧回执、旧效果缓存和旧队列参数。保留原审计材料，运行 Linux 回归、类型检查和仓库结构检查。

## 逐项结果与验证方法

| 项目 | 持久化边界或行为变化 | 回归观察点 |
|---|---|---|
| F01 HIGH | AgentApp 的 Headless CLI 和 OpenCode 可重放完整 `RuntimeResult` 或已记录的失败。历史精简回执保留原文，可另存经核实的结果。 | CLI 写外部计数，再分别于写 SDK 回执前后杀死 worker。恢复后读取原结果或对账结果，计数为一。 |
| F02 HIGH | 在取消事务中冻结 Run、reopen 代和 invocation ID 集合，包含当时已存在的活跃后代。提交后发信号，进程重启可重投。 | 回滚后原调用仍能执行；在提交与信号之间重开 Run，新调用收不到旧取消。 |
| F03 HIGH | 直连适配器使用同一持久 Intent 协议。操作键绑定 Run、epoch、ticket、rev 和 step，物理 attempt 另行围栏。旧库中运行到一半的直连票据首次进入原生操作时等待对账。 | 独立进程运行真实 CLI，完成边界前后分别中断并接续同一票据。检查外部计数、旧版升级和恢复值。 |
| F04 HIGH | `ctx.effect()` 在进入用户函数前提交 claim，以操作所有权覆盖执行及对账，结果与 claim 一起结算。旧缓存优先。 | 用户回调写外部账本后直接退出；重启先 parked，取得证据后返回缓存结果。 |
| F05 HIGH | 接管的 driver 持久化取消请求，保留活跃调用及票据。清理未确认时 Run 进入 `InvocationCleanupPending`。 | 在另一 engine 接管时阻塞原 handler；观察原调用仍为 running，释放后由执行者完成终态。 |
| F06 HIGH | 预算事务由数据库行锁串行化，计量和父子预算提交共用该规则。 | PostgreSQL 的 `pg_blocking_pids` 证实第二个连接正在等行锁；持锁事务还能继续计量并提交，两笔用量均保留。 |
| F07 HIGH | `session_turns` 按会话记录当前 invocation 和 generation，读取基线、保存、提交、回滚均核对所有权。 | 两个独立进程竞争同一 session，最终历史按顺序包含两个成功轮次。 |
| F08 HIGH | 发布时持久 pin，快照提交后释放。在线 GC 持发布锁，结合 pin、待结算文件和数据库引用重新计算可删对象。 | 在结算前后调用 GC，再打开旧快照读取原文。旧活集在在线模式被拒绝，独占离线窗口可以回收无引用内容。 |
| F09 MEDIUM | `replace_pending` 的取消终态与订阅 outbox 在同一事务提交。 | 真实订阅角色收到原 invocation ID 对应的 cancelled 事件。 |
| F10 MEDIUM | 消息领取及确认分别提交，用户回调在事务外运行。消息 ID 和 claim token 支持去重及防止迟到确认。 | 两个消费者争同一消息，回调可重入数据库。只有获得领取权的消费者确认。 |
| F11 MEDIUM | 每次 Git 导入通过私有 ref 固定本次 fetch 的 commit。返回该 SHA，并在结束后清理私有 ref。 | 同一共享目标 ref 连续接受两次导入。第一个调用延迟返回后，仍得到自己的 commit。 |
| F12 MEDIUM | 新仓库 ID 通过完整写入后的文件独占发布。竞争者读取胜方发布的 ID。 | 强制两个 GitStore 同时发布，两个实例及磁盘中的 ID 相同。 |
| F13 MEDIUM | DBOS 按数据库与 `application_key` 派发。同一逻辑应用可注册多个实例，关闭一个后选取仍存活的实例。旧任务的两个参数映射到默认空键。 | 同进程打开两个同键实例和一个异键实例，关闭后继续派发，并执行旧参数工作流。 |
| F14 MEDIUM | PostgreSQL 在检查邮箱前按角色取得事务级 advisory lock，空邮箱第一次提交也受保护。 | 两个事务同时向空 `reject` 邮箱提交；最终一次接受、一次拒绝。 |
| F15 MEDIUM | 工作区 marker 先写入私有文件，再以不可覆盖的方式发布。 | 子进程在发布系统调用前退出，继任者可直接获得工作区；先前有效的所有者记录继续受保护。 |

对应的五条不变量分别由 F02/F05（I1 执行代）、F01/F03/F04（I2 副作用）、F07/F08/F11/F12（I3 引用与历史）、F05/F06/F07/F14/F15（I4 资源与所有权）、F09/F10/F13/F14（I5 关联状态）覆盖。定向回归位于 [test_concurrency_e50a856.py](../tests/test_concurrency_e50a856.py)。

## 调用方如何接入对账

`AgentApp(..., reconciler=...)`、`open_agents(..., reconciler=...)` 和 `WorkflowEngine(..., reconciler=...)` 接受同一个 `Reconciler` 协议。恢复回调收到 `RecoveryOperation`，包含 kind、稳定操作键、run、step、invocation、原回执和 generation。将同一策略传给运行原生操作的 AgentApp 与运行 workflow effect 的 engine。普通流程在效果函数内部用 `current_operation_key()` 获取稳定键。Headless CLI 收到环境变量 `DISPATCHER_OPERATION_KEY`，OpenCode 请求收到 `Idempotency-Key`。

以下示例中的 `ledger` 是调用方的外部账本接口。判断“未执行”需要能排除仍在执行或即将提交的旧请求，临时查不到记录应返回 unknown。

```python
from dispatcher_sdk import RecoveryOutcome, RetryAuthorization

def reconcile(op):
    evidence = ledger.lookup(op.key)
    if evidence.completed:
        return RecoveryOutcome("succeeded", result=evidence.result)
    if evidence.failed:
        return RecoveryOutcome("failed", error=evidence.error)
    if evidence.proves_not_executed:
        return RecoveryOutcome("retry", RetryAuthorization(op.key, op.generation, "not_executed"))
    if ledger.guarantees_idempotency(op.key):
        return RecoveryOutcome("retry", RetryAuthorization(op.key, op.generation, "external_idempotency"))
    return RecoveryOutcome("unknown")
```

原生结果可返回 `RuntimeResult` 以保留 output、session_id 和 metadata。SDK 核对重试授权的键、代和依据，持久化授权并在下一次启动时消费。外部账本及服务的幂等契约由调用方验证；已完成的旧退出码回执只接受结果补录。自定义原生适配器先调用 `prepare_native()` 和 `replay_native(key)`；命中时直接返回已有结果，首次执行才调用 `authorize_native(key)`。成功后可直接 `complete_native(key, result=runtime_result)`。

### fallback agent 与原 agent 的回执路径

```python
from dispatcher_sdk import AgentRecoveryPolicy

def original_role(op):
    if op.invocation_id:
        invocation = app.get_invocation(op.invocation_id)
        if invocation:
            return app.agent(invocation["agent"])
    return app.agent("payments")  # 此应用中负责 workflow effect 回执的角色

policy = AgentRecoveryPolicy(
    reconcile=reconcile,
    fallback_agent=app.agent("recovery_review"),
    original_agent=original_role,
    verify=verify_evidence,
)
app.reconciler = policy
engine.reconciler = policy
```

主回调无法确认或出错时，fallback 收到 `decide_recovery`。它可返回 `{"action": "park", "reason": "..."}`、`receipt`、`retry` 或 `request_receipt`。最后一项会向调用方选择的原 agent 发送 `provide_existing_receipt`。请求进入原角色的新会话，携带原操作键和可用的 invocation ID。该角色应有读取原回执所需的权限。两次请求分别使用按原操作和代生成的稳定 request ID。收到 `receipt` 或 `retry` 后，SDK 将建议交给宿主的 `verify_evidence(op, decision)`，该函数使用外部证据返回 `RecoveryOutcome`。agent 单独声称“可重试”、过期依据、超时和无结论均保留待裁决状态。

对已取得的人工回执，使用 `app.resolve_native(key, outcome)` 或直连 engine 的 `resolve_native`，workflow effect 使用 `engine.resolve_effect(run_id, scoped_key, outcome)`。工作流再以原 `run_id` 调用 `engine.run(...)`。AgentApp 注册新策略后可用 `app.reconcile_startup()` 重新检查现有待裁决调用。SDK 在原 invocation 下恢复派发。缺少工作区文件、Git 结算或原所有者的退出证据时，这些证据仍须单独核实。

## 存储及投递语义

- 在线回收调用 `engine.gc_blobs()`。显式离线回收需先关闭使用该 Blob 根的 engine，再在 `with blobs.offline_maintenance():` 中计算当前完整引用集并调用 `blobs.gc(live_sha256s)`。本地 step 明确失败并退出后释放本次 pin。进程崩溃、发布者状态仍未知时保留 pin，代价是占用磁盘空间。
- 通知投递为至少一次。接收端如需抵御“回调产生效果后、确认前崩溃”导致的重投，可用 `with_message_id=True` 并以稳定消息 ID 在自己的事务中去重。
- 同一数据库内的不同逻辑 AgentApp 传入不同的 `application_key`，同一应用的接续实例使用相同键和配置。兼容旧记录的应用使用默认空键。
- 升级时应停止旧 worker，避免旧二进制继续写入只存在于内存的执行状态。旧库中仍处于活动状态的 Run，同一 reopen 代第一次遇到缺少缓存的 effect 时会等待证据。未开始的新 Run 正常领取并执行。

## 已执行的独立验证

- **旧库升级。** 在独立 Python 进程中以基线源码创建 SQLite、PostgreSQL 旧库，写入旧格式排队调用、未投递消息、完成的 effect、运行中票据。修复版打开后，队列归入默认应用，消息仍待投递，缓存返回原值，缺少执行日志的操作等待对账。
- **PostgreSQL 与 DBOS。** 在 PostgreSQL 16.16 新库上启动真实 DBOS，两个同键 AgentApp 先后完成派发；关闭后开的实例，前一实例继续处理。另一个工作流接续同 Run 的 effect，第二次运行返回原结果，在线 GC 正常完成。
- **跨进程会话。** 为两个独立 DBOS worker 指定不同 executor ID，测试驱动将两个调用分别投递到指定进程。使用实际 BashHarness 和确定性模型客户端。两个 `Invocation.wait()` 均成功，第二次模型调用读到第一次回复，关闭并重开数据库后两条助手消息顺序一致。
- **验证范围。** 实际环境为 Linux、Python 3.12.3、SQLite 和 PostgreSQL。OpenCode 故障通过本地 HTTP 服务产生；fallback 与原 agent 通过实际 SDK 派发和确定性处理器执行。Windows 文件锁与发布路径、外部模型服务及断电持久性未实测。

Linux 工作区完整回归共 **234 项通过，0 项失败、0 项跳过，耗时 301.53 秒**。其中 25 项为本次审计的定向测试，其余包含既有回归和工作区同期加入的双后端及故障注入矩阵。仓库 CI 的 mypy 命令通过（78 个源码与类型样例文件），cleanroom 结构检查通过（76 个源码文件），`compileall`、`git diff --check` 通过。逐项 JUnit 结果及原始输出保存在本地 `build/concurrency-e50a856/`。
