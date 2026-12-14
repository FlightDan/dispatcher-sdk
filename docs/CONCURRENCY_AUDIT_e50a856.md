# Dispatcher SDK 并发与状态机审计

审计基线为本地 `main` 的 `e50a8564613fdbfad7ffdac0d461126e38ebee09`，父提交为 `fe090301148046c6820c90fe3f5efda020376b8e`。范围涵盖 `src/dispatcher_sdk` 的 69 个 Python 文件。按状态写入入口追踪 Agent、Workflow、适配器、数据库、进程和工作区；纯模型、编解码、配置和渲染代码用于核对调用与数据约束。

**本次记录 15 项，8 HIGH、7 MEDIUM。** 每项都有可达入口、成立条件和源码交错。所有行号相对于该提交，缩写路径以 `src/dispatcher_sdk/` 为根。修复片段描述拟议改动，涉及新表或新返回类型时注明所需协议。证据等级为源码推演。文末另列实测的已有保护。

## 1　状态空间

### 持久状态载体

18 张表均定义在 [core/_tables.py](../src/dispatcher_sdk/core/_tables.py#L184)。下表列出完整列名，便于核对同一行中独立更新的状态。JSON 列中的关键子状态在下一表展开。

| 表与定义 | 字段 |
|---|---|
| [sdk_kv_meta](../src/dispatcher_sdk/core/_tables.py#L184) | `namespace`、`k`、`v`、`updated_at` |
| [sdk_intents](../src/dispatcher_sdk/core/_tables.py#L194) | `intent_key`、`invocation_id`、`step_key`、`attempt`、`fence`、`state`、`payload_json`、`result_json`、`error_json`、`created_at`、`updated_at` |
| [sdk_budgets](../src/dispatcher_sdk/core/_tables.py#L214) | `scope_id`、`parent_scope_id`、`root_run_id`、`limits_json`、`used_json`、`reserved_json`、`updated_at` |
| [sdk_permissions](../src/dispatcher_sdk/core/_tables.py#L226) | `agent`、`generation`、`denied`、`updated_at` |
| [sdk_permission_decisions](../src/dispatcher_sdk/core/_tables.py#L235) | `request_id`、`agent`、`action`、`reason`、`content_json`、`receipt_json`、`created_at` |
| [sdk_sessions](../src/dispatcher_sdk/core/_tables.py#L247) | `session_key`、`agent`、`instance_key`、`native_session_id`、`config_epoch`、`state`、`messages_json`、`metadata_json`、`updated_at` |
| [sdk_knowledge](../src/dispatcher_sdk/core/_tables.py#L261) | `name`、`version`、`value_json`、`created_at` |
| [sdk_invocations](../src/dispatcher_sdk/core/_tables.py#L275) | `invocation_id`、`request_id`、`run_id`、`agent`、`state`、`parent_invocation_id`、`session_id`、`input_json`、`output_json`、`artifacts_json`、`error_json`、`metadata_json`、`cancel_requested`、`deadline`、`created_at`、`updated_at` |
| [sdk_mailbox](../src/dispatcher_sdk/core/_tables.py#L300) | `msg_id`、`target_key`、`run_id`、`invocation_id`、`payload_json`、`state`、`created_at` |
| [state_trigger_outbox](../src/dispatcher_sdk/core/_tables.py#L312) | `request_id`、`source_invocation_id`、`source_run_id`、`target_role`、`session_key`、`payload_json`、`state`、`target_invocation_id`、`error_json`、`created_at`、`updated_at` |
| [wf_runs](../src/dispatcher_sdk/core/_tables.py#L328) | `run_id`、`workflow_name`、`status`、`request_json`、`result_json`、`error_json`、`parked_report_json`、`revision`、`driver_owner`、`driver_epoch`、`reopen_epoch`、`created_at`、`updated_at` |
| [wf_tickets](../src/dispatcher_sdk/core/_tables.py#L358) | `run_id`、`ticket_id`、`scope_path`、`role`、`instance_key`、`kind`、`reworkable`、`owner_loop_key`、`current_rev`、`settled_rev`、`state`、`input_digest`、`input_lineage_json`、`payload_json`、`rework_feedback_json`、`last_session_id`、`last_invocation_id`、`last_head_sha`、`error_json`、`updated_at` |
| [wf_snapshots](../src/dispatcher_sdk/core/_tables.py#L402) | `run_id`、`ticket_id`、`rev`、`role`、`instance_key`、`input_digest`、`input_lineage_json`、`data_json`、`artifacts_json`、`git_commit_json`、`session_id`、`invocation_id`、`waived`、`created_at` |
| [wf_converge_loops](../src/dispatcher_sdk/core/_tables.py#L446) | `run_id`、`loop_key`、`current_round`、`max_rounds`、`state`、`converged_round`、`input_digest`、`stagnant_rounds`、`best_metric_json`、`target_rework_counts_json`、`tripped_reason`、`blocker_report_json` |
| [wf_decisions](../src/dispatcher_sdk/core/_tables.py#L472) | `run_id`、`decision_key`、`source_kind`、`loop_key`、`round_num`、`reviewer_ticket_id`、`action`、`target_ticket_id`、`instructions`、`wait_key`、`waive_fallback_json`、`report_json`、`reason`、`progress_metric_json`、`data_json`、`allowed_targets_json`、`applied`、`created_at` |
| [wf_waits](../src/dispatcher_sdk/core/_tables.py#L512) | `run_id`、`wait_key`、`state`、`payload_json`、`created_at`、`released_at` |
| [wf_effects](../src/dispatcher_sdk/core/_tables.py#L528) | `run_id`、`effect_key`、`value_json`、`created_at` |
| [wf_trace](../src/dispatcher_sdk/core/_tables.py#L538) | `run_id`、`seq`、`event_type`、`ticket_id`、`rev`、`payload_json`、`created_at` |

| 文件或内存所有者 | 其他参与决策的状态 | 生存期或边界 |
|---|---|---|
| `core/db.py:178,211,526`、`agents/app.py:42,150,164` | DBOS 活动 URL、应用名、引用计数、实例的 DBOS 租用标志和队列缓存；按 URL 注册的 AgentApp；应用的关闭、触发器暂停标志 | 进程、对象。DBOS workflow ID 的 PENDING、ENQUEUED、CANCELLED 等状态另由 DBOS 保存 |
| `agents/app.py:152`、`agents/_execution_owner.py:40,84`、`agents/_lifecycle.py:187` | 提交中的 ID、执行中的 ID、工作流句柄、取消事件、会话锁与 owner；数据库 `agent_execution_owner` 或 PG advisory lock；SQLite 续租时间、owner UUID、PID 与进程启动时间 | 调用、进程及事务；会话键和 invocation ID 是两种独立的键 |
| `agents/_session_store.py:26,65,104,145`、`agents/bash_harness.py:319` | 当前会话消息、`round_base[round_key]`、`inv_base[invocation_id]`、本轮模型消息与完成结果 | 持久历史、可回滚前缀和线程内工作副本 |
| `agents/_state_triggers.py:22,178`、`agents/permissions.py:103` | retry thread、stop/requested；每角色 `last_slot`、`next_cron_fire`；权限 generation、denied 和 request receipt。触发器按源、终态和目标生成稳定 ID | 调度游标在内存；状态订阅投递记录在库 |
| `core/budget.py:80,170,229,344` | 范围树、绝对 deadline、剩余调用深度、tokens/model_turns/agent_calls 用量；内存预留、活跃槽位、角色分配、wait-for 图 | 预算跨进程；admission 的 Condition 和图属于一个 controller |
| `workflows/engine.py:148,392,407,592`、`workflows/store.py:38`、`workflows/_definitions.py:14`、`workflows/_dsl.py:264` | driver 的取消事件、pass token、future→ticket、子工作流等待集合、重放计数与依赖；定义/租约 ContextVar；事务连接、pending trace、after_commit 队列 | driver、重放轮、线程。已领取且无存活 future 的 Ticket 由重启协调程序判读 |
| `workflows/_run_lease.py:92,156,173`、`workflows/_store_ops.py:227,265` | `wf_run_lease` 与 `wf_driver_history` 保存 owner、期限与释放记录；Run 的 driver/reopen epoch；`wf_effects` 同时保存重开代、指派数、Ticket attempt、豁免谱系及用户 effect 值 | DB 行与进程内活动 owner 表相互配合 |
| `core/machines.py:147`、`core/process_guard.py:186,331`、`core/_subreaper_worker.py`、`core/_windows_job.py:349`、`core/workspace_guard.py:313,413` | 子进程、监控线程、控制 FD、退出状态、已核验回执、Windows Job 成员；工作区 marker 的主机、PID、启动时间、调用、attempt、fence 与句柄的 released 标志 | DB 终态、OS 进程退出、子树回收和 marker 释放是不同事件 |
| `workflows/_runtime_bridge.py:65,91,214,372`、`agents/_runtime_support.py:58,122` | 直连端口的内存 Intent、绑定会话、已发布产物和最后回收状态；封装适配器的 settlement 缓存、临时文件与最终文件；AgentApp 端口的持久 Intent fence | 工作区、线程和进程；只有持久证据可供下一进程采用 |
| `workspace/blobs.py:42,95,258`、`workspace/git_store.py:65,181`、`workspace/_git_overlay.py`、`agents/host_services.py:523` | Blob 临时文件、最终对象、调用方提供的存活集合；Git 仓库 ID、索引、可变 ref 与不可变 commit；输出文件及其 DB 指针 | 对象发布、引用发布、读者读取和维护删除各有独立边界 |
| `agents/host_services.py:39,286`、`agents/files.py:64`、`adapters/` | 网关及代理的 server/thread、工具授权、回调和 publication 字典；CLI 子进程或 OpenCode 请求是否已提交；OpenSandbox 操作键、远端资源 ID 与删除确认 | HTTP 处理线程、进程、远端服务。一次网络调用返回和本地事务提交各自独立 |

### 核心转移矩阵

| 当前状态 | 事件、函数与实际守卫 | 目标状态 | 同时或随后发生的副作用 |
|---|---|---|---|
| Run 不存在／可驱动 | `create_or_get_run` 校验身份；`acquire_run_lease` 锁 Run、核对请求和活动 owner | running；新 driver_epoch | 登记租约、历史和取消事件。已在 waiting 的 Run 也可取得租约 |
| Run running | `park_run_waiting_if_blocked` 事务内复查 running Ticket、未预期的 pending 和 wait | waiting | revision 增一；`release_wait_atomic` 释放 gate、恢复匹配 Ticket，符合条件时回到 running |
| Run running/waiting | driver 在当前 owner/epoch 下结算、超时或处理监督决策 | succeeded / failed / parked_action_required | 更新结果或错误与 trace。成功释放 open waits；超时另收尾 active tickets |
| 可取消 Run | `cancel_run` 锁 Run，跳过 succeeded/cancelled；指定 failed 也可封存 | cancelled | DB 内收尾 Ticket、wait、标记调用，DB 外广播与终止。前后边界见 F02 |
| 允许重开的 Run | `_reopen` 校验 cancelled 的显式许可，succeeded 要求 reset_stage；自动恢复另核对 revision/epoch/open wait | running，新 reopen_epoch | 清前 owner、重置选中 Ticket 和 loop；提交后通知旧 driver |
| Ticket 不存在／失效 | `register_or_invalidate_ticket`；`claim_ticket_for_execution` 要求 Run 可运行、pending 且 rev 相等 | pending → running | 保存输入谱系、提交 future；重放可复用同 rev/digest 的 settled 快照 |
| Ticket running 等 | `settle_ticket` 锁 Run 与 Ticket，核对 rev、取消状态和已有同键快照 | settled；settled_rev=rev | 在同一事务插入快照、更新 Ticket、清 attempt 并记 trace |
| Ticket、loop、decision | `apply_unified_decision` 锁 Run，按 decision_key 重放或应用 ok/rework/retry/wait/waive/escalate/abort | 活跃／收敛／熔断，或 Ticket pending/invalidated/waiting/parked/failed/settled | 更新轮次、谱系、gate、快照或父 Run；记录 applied 和 trace |
| Invocation 不存在 | `invoke` 检查请求、父调用、权限、邮箱和预算 | queued，稍后 DBOS 入队 | 登记预算、会话、request ID；启动时协调 queued 与 DBOS |
| Invocation queued/running | `mark_invocation_running` 要求未请求取消；worker 返回并结算，或有未决 Intent | running → succeeded/failed/cancelled/recovery_required | 清理资源、保存输出；常规终态写入与订阅 outbox 同事务。替换请求例外见 F09 |
| Intent 无记录／not_launched | `begin_intent` 唯一插入或守卫更新；执行后指定 invocation/attempt/fence 和当前状态提交 | performing → completed | 已提交回执由 DB 保存；确认未启动可退回 not_launched；结果不明进入 indeterminate/recovery_required，显式裁决进入 resolved_succeeded/failed |
| state outbox / 维护通知 | `_deliver_pending` 使用稳定 request_id 验证目标；`deliver_notifications` 调用外部 callback | pending → delivered/rejected，或保留 pending | 两条投递路径使用不同表和确认协议，见 F09、F10 |
| budget / admission / session | 成功初始化预算或沿祖先链扣减、退款；槽位和内存满足条件时占用；取得 session guard 后读历史 | 用量更新／资源占用／会话写回 | 释放槽位、预留和等待边；会话可提交或回滚检查点，见 F06、F07 |
| 进程与工作区 | `ReapMachine` 根据核验回执推进；marker 持有者匹配后释放 | not_spawned → live → reaping → reaped 或 unknown_orphan | `not_spawned/reaped` 允许正常释放；unknown_orphan 需进一步确认 |
| 产物与代码 | publish、harvest、settle、import、gc | staged → 对象存在 → 快照引用；或对象被回收 | Blob 数据、DB 引用、Git ref 和返回的 commit handle 分别发布，见 F08、F11、F12 |

### 系统不变量

| ID | 对合法执行与恢复的约束 |
|---|---|
| I1　执行代隔离 | 控制命令与结算只影响其提交时选中的执行身份和代际。回滚的控制操作不得留下已生效的取消信号。 |
| I2　副作用可恢复 | 同一逻辑操作的确认结果可重放。若外部动作可能已发生，恢复必须复用结果、以稳定键对账或显式等待裁决。 |
| I3　引用与历史一致 | 已发布快照所引用的内容可读；返回的仓库、commit 和会话历史属于这次操作。两个成功的会话轮次都有可追溯的提交。 |
| I4　资源与所有权 | 每个受约束资源只有获准的所有者；等待同一资源的正常操作可以结束。结束所有权需要当前执行代的退出或交接证据。 |
| I5　关联状态原子性 | 一次被接受的终态转换与应产生的通知同生共死；调用执行者、对外终态、outbox 及邮箱策略的状态彼此相容。 |

HIGH 表示可能重复不可逆工作、丢失已发布数据、误终止后继执行，或使正常提交与计量相互永久等待。MEDIUM 表示影响限于特定维护、初始化、订阅或策略场景。

## 2　经源码时序证实的缺陷

### F01　[Severity: HIGH] 已完成的原生操作在调用恢复时再次执行

**根因与坐标**　回执到适配器的交接丢失，违反 I2。见 [core/db.py:310](../src/dispatcher_sdk/core/db.py#L310)、[agents/_runtime_support.py:168](../src/dispatcher_sdk/agents/_runtime_support.py#L168)、[agents/_executor.py:90](../src/dispatcher_sdk/agents/_executor.py#L90)、[adapters/headless_cli.py:111](../src/dispatcher_sdk/adapters/headless_cli.py#L111)。条件为同一 invocation 在 DBOS 重入时仍为 running。

| Step | Worker A | Worker B／恢复 | 共享状态 |
|---|---|---|---|
| 1 | `adapters/headless_cli.py:115,151` 正常完成 CLI，将 returncode 写为回执 | — | Intent=completed |
| 2 | 进程在 `adapters/headless_cli.py:152` 返回至 `agents/_executor.py:504` 写调用终态之前退出 | `agents/app.py:47–52` 重新进入同一 invocation；`agents/_executor.py:100–104`、`agents/_lifecycle.py:38,50` 只阻止未决 Intent | Invocation=running，已有 completed 回执 |
| 3 | — | `core/db.py:310–316` 返回旧回执，`agents/_runtime_support.py:170` 丢弃返回值；`adapters/headless_cli.py:111–115` 再执行 CLI | 一条 completed 行，两次外部执行 |
| 4 | — | 第二次完成再经 `core/db.py:449–450`，终态拒绝 commit_receipt（`core/machines.py:131–134`） | 第二次动作已经发生，即使本地报错也无法撤销 |

OpenCode 的同类路径为 `adapters/opencode.py:199–201,214–218`。应在执行授权接口返回“新许可／已有回执”，让旧回执根本到不了外部调用。回执应保存可重建的 RuntimeResult 或持久对象引用，包括失败结果。历史上只有 returncode 的回执应产生明确的“结果不可恢复”诊断，保留已有 Intent 终态。

```python
# HostPort 与两个原生 adapter 共同采用的新返回契约
record = host_port.authorize_native(intent_key)
if record.state == "completed":
    return decode_saved_result_or_raise(record.result)
result = perform_once()
host_port.complete_native(intent_key, result=encode_durable_result(result))
return result
```

### F02　[Severity: HIGH] Run 取消可以越过 reopen 边界，也可以早于事务提交生效

**根因与坐标**　同一取消操作有三个可见时刻，违反 I1。[workflows/engine.py:351](../src/dispatcher_sdk/workflows/engine.py#L351) 先发本地事件，中间提交 Run，最后重新枚举 Agent 调用。[workflows/_store_control.py:235](../src/dispatcher_sdk/workflows/_store_control.py#L235)、[agents/_termination.py:138](../src/dispatcher_sdk/agents/_termination.py#L138)。

| Step | Worker A／取消旧 Run | Worker B／重开同一 Run | 共享状态 |
|---|---|---|---|
| 1 | `workflows/engine.py:355` → `workflows/_store_control.py:249–265` 提交取消，尚未进入下一行的 AgentApp 清理 | — | Run=cancelled，epoch=e |
| 2 | — | 显式 allow_cancelled，`workflows/_store_control.py:99–120` 提交 e+1；新 driver 在 `workflows/_executor.py:418–427` 提交新调用 J | Run=running，J=queued，request ID 包含 e+1 |
| 3 | `workflows/engine.py:357` 按 run_id 调用 terminate；`agents/_termination.py:138–144,195–210` 重新选中并取消 J | — | J=cancelled，旧命令影响了新一代 |

独立的回滚窗口：A 在 `workflows/engine.py:352–354` 设置旧 driver 的 Event；B 在 `workflows/engine.py:425–426` 退出循环；A 的 Run 写事务在 `workflows/store.py:98–115` 回滚。最终数据库可仍为 running，而 `workflows/engine.py:603–604` 已释放 driver。这个窗口在无 AgentApp 时也存在。

**原子化改造**　在现有 Run 行锁内冻结原调用 ID，把取消与其待发送记录放入同一事务。driver 信号只经现有 after_commit 传递，并携带选中的代。清理按冻结 ID 精确投递，重试从持久记录继续。若要等待，等这些 ID 及其清理回执。

```sql
-- 两条语句与 Run、Ticket、wait 的状态转换属于同一事务。
INSERT INTO run_cancel_targets(operation_id, invocation_id)
SELECT :op, invocation_id FROM sdk_invocations
 WHERE run_id = :run AND state IN ('queued','running');
UPDATE sdk_invocations SET cancel_requested = 1
 WHERE invocation_id IN
 (SELECT invocation_id FROM run_cancel_targets WHERE operation_id = :op);
```

新表主键为 `(operation_id, invocation_id)`。若 API 允许重复调用，返回已持久化的相同操作或无变化结果。投递端不再按 Run 或子树动态扩大范围。

### F03　[Severity: HIGH] 直连 RuntimeAdapter 的 Intent 在进程重启后消失

**根因与坐标**　直连端口仅在内存记录原生操作，违反 I2。[workflows/_runtime_bridge.py:91](../src/dispatcher_sdk/workflows/_runtime_bridge.py#L91)、[workflows/_executor.py:470](../src/dispatcher_sdk/workflows/_executor.py#L470)、[workflows/_supervision.py:418](../src/dispatcher_sdk/workflows/_supervision.py#L418)。适用于 `WorkflowEngine(adapter=...)` 直连分支。

| Step | Worker A | Worker B／下一 driver | 共享状态 |
|---|---|---|---|
| 1 | `workflows/_executor.py:471,493,497,524` 分配 attempt、创建直连端口；`workflows/_runtime_bridge.py:184–196` 在字典登记 performing | — | Ticket=running，DB 中没有这次直连操作的 Intent |
| 2 | 例如 OpenCode 在 `adapters/opencode.py:201–202` 收到响应，进程在 Ticket 结算 `workflows/_executor.py:531` 前退出 | — | 跟踪字典消失，外部请求已经处理 |
| 3 | — | `workflows/engine.py:395`、`workflows/_supervision.py:428–436` 将 running 改回 pending；`workflows/_executor.py:471,493,524` 用新 attempt、新 ID 再调用 | 相同 Ticket 修订可能产生两次外部结果 |

**原子化改造**　在两种端口共用的数据库中按逻辑动作登记执行意图。逻辑键包含 Run、reopen 代、Ticket、revision、step/goal round；attempt 只作为所有者代号。业务显式重试可另分配逻辑动作。用唯一键竞争首次执行许可，再按 owner CAS 保存可恢复回执。

```sql
INSERT INTO workflow_native_ops(op_key, owner_attempt, state)
VALUES (:logical_key, :attempt, 'performing')
ON CONFLICT (op_key) DO NOTHING RETURNING op_key;
```

只有插入成功才发起外部动作。冲突时，completed 重建结果，performing 进入对账／恢复；普通的 driver 重启不得重新授权。完成时须在 `WHERE op_key=:key AND owner_attempt=:attempt AND state='performing'` 下写回执。

### F04　[Severity: HIGH] WorkflowContext.effect 的缓存无法保护已经执行的回调

**根因与坐标**　先调用回调，随后才登记结果，违反 I2。[workflows/_dsl.py:523](../src/dispatcher_sdk/workflows/_dsl.py#L523)、[workflows/_store_ops.py:42](../src/dispatcher_sdk/workflows/_store_ops.py#L42)。影响条件为回调含非幂等副作用；纯计算只会重复计算。

| Step | Worker A | Worker B／恢复重放 | 共享状态 |
|---|---|---|---|
| 1 | `workflows/_dsl.py:527–530` 读空并调用 fn，外部服务成功确认 | — | 外部动作计数=1，wf_effects 无行 |
| 2 | 在 `workflows/_dsl.py:532` 持久化之前退出 | `workflows/engine.py:584–588,602,439–446` 重新驱动相同 Run | 仍无 effect 值 |
| 3 | — | `workflows/_dsl.py:527–532` 再执行 fn；`workflows/_store_ops.py:70–76` 最后只发布一条结果 | 外部动作计数=2，数据库仅有一条结果 |

**原子化改造**　沿用现有缓存键，增加唯一意图行。既有 `wf_effects` 命中仍直接返回；若无缓存，首次持久化意图后才可运行回调。以下两次写入在同一结算事务中执行。外部系统支持幂等键时透传该键，不支持时保留未决操作，交给有证据的恢复路径。

```sql
INSERT INTO wf_effect_claims(run_id, effect_key, owner, state)
VALUES (:run, :key, :owner, 'performing')
ON CONFLICT (run_id, effect_key) DO NOTHING RETURNING owner;
-- fn 返回后，另开结算事务。CAS 未命中时中止整个事务。
UPDATE wf_effect_claims SET state='completed'
 WHERE run_id=:run AND effect_key=:key AND owner=:owner AND state='performing'
 RETURNING effect_key;
INSERT INTO wf_effects(run_id,effect_key,value_json,created_at)
VALUES (:run,:key,:result,:now);
```

### F05　[Severity: HIGH] 接管的 driver 会把其他进程仍在执行的调用写成 cancelled

**根因与坐标**　将本进程集合缺项当作跨进程退出证据，违反 I4、I5。[workflows/_supervision.py:440](../src/dispatcher_sdk/workflows/_supervision.py#L440)、[agents/_execution_owner.py:40](../src/dispatcher_sdk/agents/_execution_owner.py#L40)、[agents/_termination.py:215](../src/dispatcher_sdk/agents/_termination.py#L215)。条件是 workflow driver 中断，但独立的 Agent worker 仍在执行，例如正在等待一个正常返回的同步 handler。

| Step | Worker A／Agent 进程 | Worker B／新 driver | 共享状态 |
|---|---|---|---|
| 1 | `agents/_executor.py:79–86,149,395` 持有 invocation owner 并进入适配器；同步 handler 在 `adapters/callable.py:65` 执行 | `workflows/engine.py:395` 进入启动协调 | J=running，A 仍拥有执行权 |
| 2 | 尚未返回 | `workflows/_supervision.py:450–458` 看不到 A 的本地集合；设置取消并等 0.1 秒；`agents/_termination.py:215–224,246–262` 返回 still_active | J=running，cancel_requested=1 |
| 3 | handler 仍在运行 | `workflows/_supervision.py:459–467` 在 B 自己的集合里再次查不到 J，于是 `agents/_lifecycle.py:406–415` 发布 cancelled | 订阅者可收到终态，A 仍持有 owner，尚未完成清理 |

无 AgentApp 的接管分支 `workflows/_supervision.py:469–485` 同样在发起终止后直接写终态。两条分支随后还可能在原执行者收尾前回滚会话。

**原子化改造**　保留 cancel_requested；由 owner 的正常 finally 发布终态。接管者必须在同一事务取得恢复权、核对原执行代的退出／回收证据和未决 Intent，才可回滚会话、发布终态。以下给出接管条件及更新谓词；`cleanup_confirmed` 必须来自原执行代的持久回执。无证明时保留待恢复状态。

```python
with db.begin() as conn:
    if not recovery_can_claim(conn, invocation_id):
        return "cancelling"
    if not cleanup_confirmed(conn, invocation_id, attempt, fence):
        return "cleanup_pending"
    if has_unresolved_intent(conn, invocation_id):
        return "recovery_required"
    changed = conn.execute(sa.update(sdk_invocations).where(
        sdk_invocations.c.invocation_id == invocation_id,
        sdk_invocations.c.state == "running",
        sdk_invocations.c.cancel_requested == 1,
    ).values(state="cancelled", updated_at=time.time()))
    if changed.rowcount == 1:
        persist_cancel_event_and_session_rollback(conn, invocation_id)
```

### F06　[Severity: HIGH] PostgreSQL 预算行锁与 Python RLock 形成等待环

**根因与坐标**　外层事务跨越两次 ledger 调用，违反 I4。[agents/app.py:288](../src/dispatcher_sdk/agents/app.py#L288)、[core/budget.py:92](../src/dispatcher_sdk/core/budget.py#L92)、[agents/_runtime_support.py:90](../src/dispatcher_sdk/agents/_runtime_support.py#L90)。条件是同一个 AgentApp 的两个正常操作使用同一父预算或其祖先。SQLite 在 `core/db.py:234–240` 先取得写事务，本轨迹只涉及 PostgreSQL。

| Step | Worker A／提交子调用 | Worker B／模型计量 | 共享状态 |
|---|---|---|---|
| 1 | `agents/app.py:337–344` 传入外层 conn；`core/budget.py:92,104–108,167–168` 对父预算 P 做 FOR UPDATE，方法返回、释放 Python 锁 L | — | A 的外层事务继续持有 P |
| 2 | — | `agents/_runtime_support.py:90–91` 对 P 或其后代计量；`core/budget.py:187,190–198` 持有 L，等待 P | A 持 P；B 持 L |
| 3 | `agents/app.py:345–346` 通过同一 ledger 进入 `core/budget.py:187`，等待 L，无法退出 `agents/app.py:288` 的事务 | 等 A 提交释放 P | A→L→B→P→A；PG 只看得到 B 的数据库等待 |

**原子化改造**　这三个方法只修改数据库行。删除 `BudgetLedger` 的进程内锁，保留事务、PG 的祖先链行锁及 SQLite 的 BEGIN IMMEDIATE。admission 的内存 Condition 是另一把锁。所有修改预算树的操作保持相同的子→父遍历顺序。

```diff
 class BudgetLedger:
-        self._lock = threading.RLock()
@@ initialize_scope
-        with self._tx(conn) as tx, self._lock:
+        with self._tx(conn) as tx:
@@ charge
-        with self._tx(conn) as tx, self._lock:
+        with self._tx(conn) as tx:
@@ refund
-        with self._tx(conn) as tx, self._lock:
+        with self._tx(conn) as tx:
```

### F07　[Severity: HIGH] 同一 keyed session 在两个 worker 进程中丢失已完成的对话

**根因与坐标**　锁的作用域为 AgentApp 实例，历史的作用域是共享数据库，违反 I3、I4。[agents/_lifecycle.py:197](../src/dispatcher_sdk/agents/_lifecycle.py#L197)、[agents/_session_store.py:26](../src/dispatcher_sdk/agents/_session_store.py#L26)、[agents/bash_harness.py:323](../src/dispatcher_sdk/agents/bash_harness.py#L323)。条件为两个 DBOS worker 使用同一数据库、相同 keyed session、不同 invocation 和独立工作区。

| Step | Worker A | Worker B | 共享状态 |
|---|---|---|---|
| 1 | `agents/_executor.py:79,132–139` 取得自己的执行权和 session guard | B 对不同 invocation 做同样操作；`agents/app.py:157,444–448` 的锁表属于 B 自己 | 两把锁均成功，同一 session 的消息为 H |
| 2 | `agents/bash_harness.py:323–329,409` 读取 H 后等待模型 | 同样从 H 开始生成回答 | 模型调用跨越读、写两个事务 |
| 3 | `agents/bash_harness.py:543–550`、`agents/_session_store.py:74–89` 写 H+A | 随后用同样的 UPSERT 写 H+B | 两次调用均可成功，历史仅有 H+B |

**原子化改造**　在数据库按 session_key 取得独占轮次，附带 owner 和递增代号。首次创建或空闲行才允许领取；占用时先释放数据库事务再等待。调用模型期间仅持业务所有权，结算和释放使用同一 CAS。所有 commit/reset/rollback 路径共用该所有权；恢复占用时核实原 invocation 的执行状态。仅在最终 UPDATE 加版本校验会在模型已消耗资源后才发现冲突。

```sql
INSERT INTO session_turns(session_key, owner, generation)
VALUES (:key, :inv, 1)
ON CONFLICT (session_key) DO UPDATE
SET owner=excluded.owner, generation=session_turns.generation+1
WHERE session_turns.owner IS NULL RETURNING generation;
-- 最终结算事务先执行下面的 CAS；未返回行则回滚。
UPDATE session_turns SET owner=NULL
 WHERE session_key=:key AND owner=:inv AND generation=:g RETURNING session_key;
-- 同事务写 sdk_sessions.messages_json 与本轮检查点，再提交。
```

### F08　[Severity: HIGH] 并发 Blob GC 能删除已成功结算的快照内容

**根因与坐标**　存活集合的采集与删除之间缺少引用保护，违反 I3。[workflows/_store_control.py:318](../src/dispatcher_sdk/workflows/_store_control.py#L318)、[workspace/blobs.py:258](../src/dispatcher_sdk/workspace/blobs.py#L258)、[workflows/_dsl_core.py:156](../src/dispatcher_sdk/workflows/_dsl_core.py#L156)。成立条件是维护调用方在有生产者时使用 `live_blob_digests()` 和 `BlobStore.gc()`；SDK 中没有发现自动定时调用这两个方法的入口。

| Step | Worker A／维护者 | Worker B／普通 step | 共享状态 |
|---|---|---|---|
| 1 | `workflows/_store_control.py:320–327` 读取快照，得到存活集合 L | — | 新对象 D 不在 L |
| 2 | — | `workflows/_dsl_core.py:162–173`、`workspace/blobs.py:102` 安装 D；`workflows/_executor.py:358–370` 经 `workflows/store.py:569,577–589` 提交快照 | snapshot.artifacts 指向 D，文件存在 |
| 3 | `workspace/blobs.py:264–274` 使用旧 L 删除 D | 读者经 `workflows/contracts.py:185–188`、`workspace/blobs.py:199–204` 取内容 | 快照仍为 settled，读取报 missing or invalid blob |

**原子化改造**　建立按 digest 的目录记录和持久 pin。生产者先在短事务登记 pin，再安装对象；结算事务将 pin 转为快照引用。GC 按 digest 领取无引用、无 pin 的对象，并在与并发发布互斥的该 digest 锁内执行 unlink、完成回收，再允许复用相同名字。中断的 deleting 行需要可续做的清理。快照外仍在使用的输入、settlement 和通知也须登记。

```sql
UPDATE blob_catalog SET state='deleting', gc_owner=:owner
 WHERE digest=:d AND state='ready'
   AND NOT EXISTS (SELECT 1 FROM blob_pins WHERE digest=:d)
   AND NOT EXISTS (SELECT 1 FROM blob_refs WHERE digest=:d)
 RETURNING digest;
```

写 pin、写 ref 和上述领取必须先锁同一条 catalog 行；写者遇到 deleting 等回收完成后重装。已有对象先回填引用，旧的裸集合接口仅可用于调用方已经独占的离线维护。

### F09　[Severity: MEDIUM] replace_pending 丢失被替换请求的 cancelled 订阅

**根因与坐标**　一个合法终态入口绕过事务 outbox，违反 I5。[agents/_lifecycle.py:158](../src/dispatcher_sdk/agents/_lifecycle.py#L158)、[agents/app.py:413](../src/dispatcher_sdk/agents/app.py#L413)、[agents/_state_triggers.py:69](../src/dispatcher_sdk/agents/_state_triggers.py#L69)。条件是订阅已启用且未暂停。

| Step | 请求 A | 请求 B／订阅投递 | 共享状态 |
|---|---|---|---|
| 1 | `agents/app.py:387–405` 入库，因槽位占用仍 queued | B 调用同角色，邮箱策略为 replace_pending | A=queued |
| 2 | — | `agents/_lifecycle.py:158–171` 将 A 直接改为 cancelled，只把 ID 加入 to_cancel；`agents/app.py:413–414` 提交后发信号 | A=cancelled，无对应 outbox 行 |
| 3 | 稍后即便 worker 进入，`agents/_executor.py:93–99` 的终态写被 `agents/_lifecycle.py:411,415` 拒绝 | `agents/app.py:462` 的未启动收尾只更新 queued（`agents/_lifecycle.py:245–259`）；启动投递只查 pending outbox（`agents/_state_triggers.py:128–132`） | 订阅者永久缺少这次取消事件 |

**原子化改造**　在替换操作 CAS 成功时用现有 conn 写 outbox。提交后按源 ID 唤醒投递器；启动扫描可补投。区分 replace_pending 已终态的 ID 和 cancel_and_replace 仅请求了取消的 ID。

```python
# validate_and_prepare_invoke_tx 的 replace_pending 成功分支
if res.rowcount == 1:
    source_id = str(row["invocation_id"])
    persist_state_triggers(app, conn, source_id, "cancelled")
    to_cancel.append(source_id)
# invoke 提交并完成 signal 后，调用已有的 dispatch_state_triggers(app)。
```

### F10　[Severity: MEDIUM] 通知投递在写事务中执行回调，并发领取也不互斥

**根因与坐标**　回调既在事务中，又早于投递确认，违反 I2、I4。[workflows/_store_control.py:280](../src/dispatcher_sdk/workflows/_store_control.py#L280)、[workflows/store.py:98](../src/dispatcher_sdk/workflows/store.py#L98)。该维护接口要求已有匹配的 pending 邮件和外部消费者。SDK 树中只有消费者；没有找到自动生产此类通知的 SDK 路径。

| Step | 投递者 A | 投递者 B（另一个 PG Store） | 共享状态 |
|---|---|---|---|
| 1 | `workflows/_store_control.py:280–293` 普通 SELECT 取得 M | 同一位置取得 M，各自的 `workflows/store.py:39` 是不同实例锁 | M=pending，没人领取 |
| 2 | `workflows/_store_control.py:303` 调用 callback | 同样调用 callback | 两次回调可以同时处理同一 M |
| 3 | `workflows/_store_control.py:306–315` 确认为 delivered 并提交 | 随后更新同一行，WHERE 只匹配 ID、target 和 Run | M=delivered，两边均可报告成功 |

在同一 Store 上还有独立的等待环：A 在 `workflows/store.py:98` 持写锁，`workflows/_store_control.py:303` 的同步回调等线程 B 完成工作流写入；B 在 `workflows/store.py:98` 等 A 释放锁。SQLite 还会持有 BEGIN IMMEDIATE。此环要求回调确实等待该写入。

**原子化改造**　添加 claim_token、lease_until，使用短事务领取，提交后调用 callback，再用 token 确认。崩溃后的重投仍可能发生，须把稳定 msg_id 交给消费者，在消费者自己的副作用事务中去重；旧 callback 可通过兼容层接入。

```sql
UPDATE sdk_mailbox SET state='delivering', claim_token=:token, lease_until=:expiry
 WHERE msg_id=:id AND (state='pending' OR (state='delivering' AND lease_until<:now))
 RETURNING msg_id, payload_json;
-- 提交领取，执行外部 callback；另开事务确认。
UPDATE sdk_mailbox SET state='delivered', claim_token=NULL, lease_until=NULL
 WHERE msg_id=:id AND state='delivering' AND claim_token=:token;
```

### F11　[Severity: MEDIUM] 并发 import_repo 返回另一次导入的 commit

**根因与坐标**　fetch 写共享 ref 后单独做 rev-parse，违反 I3。[workspace/git_store.py:181](../src/dispatcher_sdk/workspace/git_store.py#L181)、[workflows/contracts.py:298](../src/dispatcher_sdk/workflows/contracts.py#L298)。两次调用可以使用同一个 GitStore，并采用默认目标 refs/sdk/base。

| Step | 导入 A | 导入 B | 共享状态 |
|---|---|---|---|
| 1 | `workspace/git_store.py:191` 将源提交 C1 fetch 到目标 ref，命令成功 | — | dest=C1 |
| 2 | — | 同一行把 C1 的后继 C2 fetch 到相同目标，合法快进 | dest=C2 |
| 3 | `workspace/git_store.py:192–199` 读取 dest，使用 C2 构造 base_sha、head_sha | — | A 的源为 C1；A 的返回句柄读取 C2 的文件 |

**原子化改造**　先 fetch 到每次操作独有的临时 ref，结果取自该 ref。对共享目标使用保留既有快进／冲突规则的发布，然后释放临时 ref。可以让第二个本地 fetch 沿用 Git 原有的目标命名空间和更新规则。

```python
private_ref = f"refs/sdk/imports/{uuid4().hex}"
try:
    self._run_git(["fetch", "--no-tags", str(src), f"{ref}:{private_ref}"])
    sha = self._run_git(["rev-parse", private_ref]).stdout.strip()
    self._run_git(["fetch", "--no-tags", str(self.repo_path), f"{private_ref}:{dest_ref}"])
    return GitCommitRef(repo_id=self.repo_id, base_sha=sha, head_sha=sha,
                        ref_name=dest_ref, changed_paths=(), _git_store=self)
finally:
    self._run_git(["update-ref", "-d", private_ref], check=False)
```

### F12　[Severity: MEDIUM] 两个 GitStore 可为同一个新仓库发布不同 repo_id

**根因与坐标**　一次性标识的存在性检查只受实例锁保护，违反 I3。[workspace/git_store.py:65](../src/dispatcher_sdk/workspace/git_store.py#L65)、[workflows/engine.py:123](../src/dispatcher_sdk/workflows/engine.py#L123)。两实例指向同一仓库；初始条件为 bare repo 已建立，身份文件尚未发布。

| Step | 实例 A | 实例 B | 共享状态 |
|---|---|---|---|
| 1 | `workspace/git_store.py:68,78` 取得自己的锁并观察文件不存在 | 同一位置也观察到文件不存在 | 尚无 repo_id |
| 2 | `workspace/git_store.py:79–80` 写入 X，读回 X 并缓存 | — | 磁盘=X，A=X |
| 3 | — | `workspace/git_store.py:79–80` 根据旧判断写 Y 并缓存 | 磁盘=Y，A=X，B=Y |
| 4 | `workspace/git_store.py:170–176` 可发行 repo_id=X 的 GitCommitRef | 同一仓库的 B 可发行 repo_id=Y 的句柄 | 同一个对象库出现两套持久身份 |

**原子化改造**　将完整候选值写到同目录临时文件，使用不覆盖既有目标的原子发布。所有调用方最后都读取获胜者。以下适用于支持硬链接的文件系统；其他受支持文件系统可用单仓库的 OS 文件锁完成相同协议。

```python
fd, tmp_name = tempfile.mkstemp(dir=id_file.parent)
try:
    with os.fdopen(fd, "wb") as f:
        f.write((uuid4().hex + "\n").encode("ascii"))
        f.flush()
        os.fsync(f.fileno())
    try:
        os.link(tmp_name, id_file)
    except FileExistsError:
        pass
    self._repo_id = id_file.read_text(encoding="ascii").strip()
finally:
    Path(tmp_name).unlink(missing_ok=True)
```

POSIX 上需要掉电持久性时同步父目录；已有合法标识应原样沿用。

### F13　[Severity: MEDIUM] 后开的 AgentApp 关闭后，仍打开的前一实例失去 DBOS 路由

**根因与坐标**　DBOS 生命周期使用引用计数，但执行分发表只存一个实例，违反 I4、I5。[agents/app.py:42](../src/dispatcher_sdk/agents/app.py#L42)、[core/db.py:183](../src/dispatcher_sdk/core/db.py#L183)、[agents/app.py:627](../src/dispatcher_sdk/agents/app.py#L627)。即使两实例的角色和配置完全相同，此问题也成立。

| Step | 应用 A | 应用 B | 共享状态 |
|---|---|---|---|
| 1 | `agents/app.py:164–168` 注册并启动 | 以同 URL 打开，覆盖同一个字典项；`core/db.py:184–189,208` 允许同 URL 增加引用 | refcount=2，route=B |
| 2 | 保持打开 | `agents/app.py:627–630` 删除字典项；`core/db.py:532–537` 将引用减到 1 | DBOS 存活，route 缺失，A._closed=False |
| 3 | `agents/app.py:387–405,421` 正常写 queued 并入队 | DBOS 在 `agents/app.py:47–52` 按 URL 查找，缺项直接抛错 | handler 未进入；SDK 行仍可为 queued |

若 API 保留多个同库实例，应用路由须有稳定的逻辑 application_key 并随入队参数持久化；相同配置的实例共享同一派发域，不同配置分别注册。关闭只删除本实例。若产品契约明确采用单实例，下面是更小的有界修复：第二个实例在获取任何调用权之前明确失败。此选择会改变当前可接受的输入，应由维护者决定。

```python
with _ACTIVE_APPS_LOCK:
    current = _ACTIVE_APPS_BY_URL.get(url)
    if current is not None and current is not self:
        raise WorkspaceBusyError("an AgentApp already owns this database route")
    _ACTIVE_APPS_BY_URL[url] = self
```

预留应置于构造期会改变共享状态的步骤之前，构造失败负责释放。多实例方案还须在启动时接续旧格式的 `(db_url, invocation_id)` 队列记录。

### F14　[Severity: MEDIUM] PostgreSQL 的 reject 邮箱可以同时接受两条新请求

**根因与坐标**　对当前活动调用做行锁，空集合无法提供角色级排他性，违反 I4、I5。[agents/_lifecycle.py:145](../src/dispatcher_sdk/agents/_lifecycle.py#L145)、[agents/permissions.py:62](../src/dispatcher_sdk/agents/permissions.py#L62)、[agents/app.py:286](../src/dispatcher_sdk/agents/app.py#L286)。条件为 PostgreSQL 默认 READ COMMITTED、同一角色、不同进程和不同 request_id；角色已有已提交的权限行。SQLite 的 BEGIN IMMEDIATE 和同一 App 的提交锁排除了各自范围内的这个交错。

| Step | Worker A | Worker B | 共享状态 |
|---|---|---|---|
| 1 | `agents/app.py:286–289,316–324` 开提交事务；`agents/permissions.py:65–75` 对角色行取共享读锁 | B 持另一个进程的提交锁，取得兼容的角色共享锁 | 角色 R 尚无 queued/running 调用 |
| 2 | `agents/_lifecycle.py:147–157` SELECT ... FOR UPDATE 返回空 | 同一查询也返回空 | 双方均通过 reject 守卫 |
| 3 | `agents/app.py:387–405` 插入 J1 | 同处插入 J2，调用 ID 和请求 ID 都不同 | 两行均可提交；第二个请求未收到 WorkspaceBusyError |

**原子化改造**　用一张以角色为主键的 mailbox_guard 表统一序列化该角色的所有提交策略。先获取各自的权限／父调用锁，再锁 mailbox_guard，再查询活动调用，直到新调用和替换操作一起提交。使用独立 guard 可避免把已有共享权限锁升级成互相等待的排他锁。

```sql
INSERT INTO mailbox_guard(role) VALUES (:role) ON CONFLICT (role) DO NOTHING;
SELECT role FROM mailbox_guard WHERE role=:role FOR UPDATE;
SELECT invocation_id FROM sdk_invocations
 WHERE agent=:role AND state IN ('queued','running') FOR UPDATE;
-- 对 reject 执行拒绝或插入，对 replace 执行替换及插入，最后提交。
```

### F15　[Severity: MEDIUM] 工作区所有者在 marker 初始化中退出，会留下无法自动接管的空文件

**根因与坐标**　磁盘上的存在性先于完整所有权记录对其他进程可见，违反 I4。[core/workspace_guard.py:442](../src/dispatcher_sdk/core/workspace_guard.py#L442)、[agents/_executor.py:149](../src/dispatcher_sdk/agents/_executor.py#L149)。以下针对 POSIX，同一工作区在旧进程退出后正常交给下一次调用。

| Step | Worker A／获取工作区 | Worker B／随后接管 | 共享状态 |
|---|---|---|---|
| 1 | `core/workspace_guard.py:443–445` 排他创建最终 marker，在 `core/workspace_guard.py:514–517` 写入 owner 前发生进程故障 | — | 文件已存在，长度 0；操作系统关闭 A 的 FD |
| 2 | — | `core/workspace_guard.py:452–459,468–470` 遇到刚创建的空 marker，仅做有限重试 | marker 仍为空 |
| 3 | — | 后续调用在创建宽限期过后能取得 flock；`core/workspace_guard.py:476–487` 无法解析 owner 并抛 WorkspaceBusyError | 没有活的所有者，也无法到达 `core/workspace_guard.py:488–498` 的合法回收分支；再次调用结果相同 |

**原子化改造**　先写完整 marker，再使用同目录的原子“不覆盖发布”。新申请者在发布前崩溃只留下未公开的临时文件。成功发布后、返回前若崩溃，接管者可以用完整 owner 身份作现有核验。不要按文件年龄删除历史上的不可解析 marker。

```python
fd, tmp_name = tempfile.mkstemp(dir=ws_canon, prefix=".agent-lock-")
try:
    with os.fdopen(fd, "wb") as stream:
        stream.write(encoded)
        stream.flush()
        os.fsync(stream.fileno())
    os.link(tmp_name, marker)  # FileExistsError 交由现有争用和过期所有者检查处理
    return WorkspaceLockHandle(ws_canon, marker, payload)
finally:
    Path(tmp_name).unlink(missing_ok=True)
```

## 3　六类失败模式与验证边界

| 失败模式 | 具体发现 | 已核对的反向证据 |
|---|---|---|
| 先查后改、非原子读改写 | F07、F08、F10–F12、F14 | `WorkflowStore.claim_ticket_for_execution` 检查 pending 与 expected_rev；知识库相同版本的双插入受主键约束 |
| 锁或局部判断跨越 I/O | F02、F06、F07、F10、F11 | PG 和 SQLite 的写入边界分别追至行锁和显式 BEGIN IMMEDIATE |
| 重放、乱序、幂等 | F01–F04、F09、F10 | 已应用的决策依 decision_key 重放；同键同内容快照返回现有行，不一致内容拒绝 |
| 部分完成、恢复中间态 | F01–F05、F08、F09、F13、F15 | Run 终态与 trace 共用事务；queued 调用存在启动重入协调 |
| 非法组合状态 | F02、F05、F07–F09、F12–F14 | `run_snapshot` 用单条查询组合父状态、Ticket 计数和 open waits；`release_wait_atomic` 在同一事务处理关联行 |
| 锁序、取消与释放 | F02、F05、F06、F10、F13、F15 | driver 写入核对 owner/driver_epoch/reopen_epoch；旧 owner 的 lease 释放也核对身份 |

**实测**　Linux、Python 3.12.3，加载路径为当前工作区的 `src/dispatcher_sdk`。以下为两次独立的 pytest 运行，均退出 0。

| 已执行的用例 | 结果 | 对结论的作用 |
|---|---|---|
| `test_control_recovery.py` 的 2 项；`test_regressions_concurrency_4511307.py` 的 `test_09_return_snapshot_is_consistent_across_wait_release`、`test_10_snapshot_replay_is_idempotent_and_conflicts_roll_back`、`test_11_result_and_trace_commit_together` | 5 passed，1.83 秒 | 核对恢复守卫、外层事务对 reopen 通知的约束、单查询快照、不可变结算和 trace 回滚 |
| `test_core_and_workspace.py` 的 `test_pure_state_machines_exhaustive_matrix`、`test_budget_hierarchy_resource_meter_and_admission`、`test_git_store_three_way_merge_dirty_gate_and_build_cache_mount`；`test_pstack_agent_fixes.py` 的 `test_startup_settles_cancelled_unenqueued_invocation_and_delivers_trigger` | 4 passed，21.59 秒 | 核对 reducer、正常预算和 Git 操作，以及启动恢复走正常终态入口时订阅可投递 |

本次没有运行 PostgreSQL 服务、Windows Job Objects、真实外部模型或完整回归矩阵。报告中的 15 项发现的反例来自指定版本的源码交错，未做逐项故障注入。修复片段没有应用到生产代码，也未经回归验收。
