# Pi Thread 持久化与多 Worker 执行

本方案基于 `master` 的 Cellbox 空闲休眠实现和 `plan/pi-durable-thread-workers` 的提案。首版用预先绑定的 Box 验证 Pi Thread 跨 Worker 恢复，再扩展到自动资源生命周期。

## 首版范围

- 新入口 `a8s-pi-durable` 显式启用 PostgreSQL 队列，使用现有 Platform Session 和 Run Connect 契约。每个实例可以运行网关、Worker，或同时运行两者。多个实例可共用同一数据库、Workspace 和 Box。Worker 使用验证后的固定 AgentVersion，在独立子进程加载 Pi。现有固定 Harness 的 smoke 和 Codex 路径继续独立运行。
- Workspace 由可信配置绑定到一只专用、已启动的 Box。启用前确保旧 Harness 已停止，且 Box 不受旧调度器、休眠器或其他写入者操作。首版用新 Thread 创建流程，旧 JSONL 导入、版本切换、MCP、Cellbox 自动挂起和唤醒另行接入。Run 中断时由用户发一条新消息继续。
- Session ID 就是 Thread ID。PostgreSQL 是已提交上下文、Run 状态和事件的事实来源。Box 是文件和执行回执的事实来源。运行过程中已发生的 Box 变更可能先于 Pi 上下文提交。

## 数据与事务

- 沿用 `a8s_pi_workspaces`、`a8s_pi_bindings`、`a8s_pi_agent_versions`、`a8s_pi_sessions`、`a8s_pi_runs` 和 `a8s_pi_events`。Workspace 行记录当前占用的 Run、执行代数和最后事件序号。Run 固定 AgentVersion，记录输入、Worker、租约、执行截止时间和提交的上下文版本。
- `SendMessage` 在一个事务内按 Session 和请求键幂等入队，固定 AgentVersion，追加 `run.accepted` 和用户消息事件。同一个键和输入返回原 Run，不同输入返回冲突。同一 Session 最多有一个排队、执行或待隔离的 Run。共享可写 Workspace 同一时刻只允许一轮持有写入资格。
- Worker 短事务领取时先锁 Workspace（`FOR UPDATE SKIP LOCKED`），按创建时间、Run ID 领取最早的排队 Run，递增执行代数。事务提交后才启动 Pi。所有业务写入检查持有者、Run、代数和 PG 时间的租约。通知可以加速领取，轮询负责兜底。
- Pi 成功退出且工具已收尾时，在短事务中保存 Pi 原生 JSONL 和当前叶节点，递增 Session 上下文版本，记录 Run 终态并追加终态事件。失败、取消和未知结果保留公开事件及最后成功上下文。完成事务响应丢失后按 Run ID、代数和上下文版本核对，确认可重试时只重试完成事务。
- 首版每个 Session 保存一份最新的完整原生快照，设置 32 MiB 上限。导入时用 Pi SDK 校验 Session 身份并选择提交时的叶节点，包含原生 branch、tool result 和 compaction 记录。确认跨 Worker 冷恢复后，可改为已提交记录增量加 generation 基线。失败半轮和用户界面分片不参与 Pi 恢复。

## 租约、取消与工具回执

| 边界 | 默认值与行为 |
| --- | --- |
| Run 心跳 | 每 10 秒续租 45 秒，按 PG 时钟判断。心跳从领取开始，贯穿 Pi 准备、执行和取消清理。旧代数、过期租约无法续租。 |
| 整轮超时 | 领取后 15 分钟，Worker 发起取消，Box 清理有独立的有限等待时间。已排队尚未领取的 Run 可以直接取消。 |
| 工具超时 | 命令使用 Box 的超时与原 execution ID。文件请求按出站操作记录，失去回执时保留未知结果。 |
| 失联 | 过期 Run 转为 `OUTCOME_UNKNOWN`。Workspace 继续由同一 Run 占用，禁止启动下一轮。可信操作者确认旧 Worker 已停止且 Box 上已接收的写操作已停止或被隔离后解除占用，原 Run 保留未知结果。 |

- Worker 在工具实际出站前把工具调用 ID、命令 execution ID 或文件操作 ID、超时持久化。Pi 子进程只在宿主确认提交后下发命令、mkdir 或写文件。已进入取消或超时的 Run 不能取得新的下发许可。
- PG 代数只约束持久化和授予新的工具许可。PG 授权后旧进程暂停、随后继续出站的竞态由 Workspace 隔离覆盖。租约到期、Pod 查不到、Box 恢复健康和命令查询返回 404 均不足以解除占用。
- 旧轮有已确认回执或未知结果时，下一轮从最后成功快照加载。宿主生成独立的恢复说明，提示模型核对 Box 当前文件和已有结果，再决定如何继续。

## 事件与验收

- Workspace、Session、Run 使用同一 Workspace 级单调事件序号。写入事务在 Workspace 行锁内分配，按公开类型查询，继续使用签名 opaque 游标。持久化前合并相邻同一消息增量。首版保留聚合后的增量和最终消息，按已有 Connect 订阅回放。
- 私有快照与工具下发意图不参与公开查询。公开投影通过现有 Platform 类型过滤。后续根据 WAL、存储量和重连成本引入短期 `event_chunks`、显式过期游标重同步，以及 PG `LISTEN/NOTIFY`；首版只依赖 PostgreSQL。
- 验收覆盖幂等、两个 Worker 争领一个 Box、排队与执行中取消、租约和整轮超时、旧代数拒绝、工具下发前提交、完成事务断连、跨 Worker 恢复原生叶节点和 Box 文件、私有事件过滤、公开游标在重连时续读。故障恢复用坏掉的 Worker 和原始工具回执，确认占用无法靠时间自动解除。
