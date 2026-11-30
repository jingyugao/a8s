# Pi Thread 持久化与多 Worker 执行方案

状态：设计提案，尚未实现。当前 Pi Harness 在本地保存原生 Session JSONL 和 Run journal；Pi smoke Platform 使用内存 Store。本文讨论的是后续 a8s Pi 路径，不改现有 Codex 路径，也不要求 fork Pi。

## 目标与边界

- 一个 Thread 复用现有 Session ID。上游提交消息后立即得到 Run ID，可订阅 Thread 事件，不必连接持有 Pi 实例的 Worker。
- Pi 继续负责 agent loop、模型上下文组装、工具循环和压缩。Worker 只负责领取任务、恢复 Pi Session、挂载持久化 Hook、续租和提交；Hook 由宿主安装，不开放任意业务扩展。
- 任意 Worker 可以执行同一 Thread 的**下一轮**。首版不承诺执行一半的 Run 无缝接管，也不自动重放已发出、结果未知的输入或工具。
- 多 Worker 不意味着复制 Workspace：多个 Thread 仍可共享同一个 Cellbox Box；首版同一可写 Workspace 同时只允许一个执行中的 Run。Cellbox 管进程 checkpoint，a8s 管 Run 准入和线程上下文，两者互不替代。
- 首版只依赖 PostgreSQL。Redis 可以在出现广播压力后用作加速，不承担持久化、调度正确性或执行授权。

## 四张核心表

以下字段省略租户和项目作用域、时间戳及既有外键。已有 `workspaces`、`bindings`、`agent_versions` 继续复用；不新建 `jobs`、`workers`、`llm_calls`、`tool_calls` 或独立上下文表。调用是业务对象，通过事件中的 ID 关联。

| 表 | 关键字段 | 负责什么 |
| --- | --- | --- |
| `sessions` | `id`, `workspace_id`, `context_generation`, `context_revision`, `last_stream_seq` | Thread 身份、最新已提交上下文和流位置；不存会反复重写的历史大字段。 |
| `runs` | `id`, `session_id`, `actor_id`, `request_key`, `input_text`, `agent_version_id`, `status`, `worker_id`, `lease_until`, `execution_epoch`, `committed_context_revision`（可空） | 一次用户提交，也是持久化队列。提交时固定 AgentVersion；同一 Session 的请求键唯一。 |
| `events` | `session_id`, `stream_seq`, `run_id`, `kind`, `message_id` / `call_id`（适用时）, `payload`；Pi 恢复记录另带 generation 与条目顺序 | 长期记录：Run 状态、工具状态、最终消息、Pi 原生条目和必要的恢复元数据。面向上游只返回允许公开的类型和字段。 |
| `event_chunks` | `session_id`, `stream_seq`, `run_id`, `message_id`, `delta`, `created_at` | 短期流式文本，合批追加，用于生成中显示和短窗口断线补读；不用于 Pi 恢复。 |

事件不是原始模型供应商的 SSE 帧。由 Worker 将 Pi 回调投影为有类型的事件，复用现有 Platform Proto / 游标订阅。LLM 调用有 `call_id`；工具调用有 `tool_call_id`，可关联发起的模型调用；同一轮可能交替多次。默认不复制每次请求的完整 prompt。最终回复和工具结果若能从同一份 Pi 原生记录安全投影，就只存一份；页面默认折叠不构成服务端截断理由。敏感或私有字段由后端过滤，特别大的公开工具结果可按需读取，而不是强制随 SSE 发送。

## 提交、领取与写入

1. `SendMessage` 在一个短事务里写入 `QUEUED` Run 和用户消息事件，发 `run_ready` 通知后提交。相同请求键和相同输入返回原 Run，不同输入报冲突。同一 Thread 首版只允许一条排队、执行中或尚未解除恢复阻塞的 Run。
2. Worker 用 `FOR UPDATE SKIP LOCKED` 领取符合准入条件的 Run，在短事务里设置 `worker_id`、租约及递增的 `execution_epoch`，并通过既有 Workspace 行保证共享 Box 单写。事务完成后再唤醒 Box、加载上下文、调用 Pi `prompt()`。不持行锁等待模型或工具。
3. Pi 的事件 Hook 只把输出放入**有界缓冲**。常态约 200 ms 或达到字节上限时合并同一消息的相邻 delta，追加 `event_chunks`；遇到消息或工具边界先刷之前的增量。事务里校验当前执行代数与租约、分配顺序并写入。**有副作用的工具例外：在发送前同步持久化开始记录和可查询的执行 ID，不把它留在缓冲里。** 续租失败或写入失效时停止推进并尝试中止，不无限累积缓冲。
4. Pi 给出完整消息时追加最终事件，由前端按 `message_id` 替换已拼出的文本。**不回读分片来拼最终结果，也不持续 UPDATE 正在增长的正文。** 最终消息可以已显示，但这不代表整轮已纳入下次上下文。
5. Pi 已 settle 且工具清理已确认后，完成事务验证执行代数、租约、起始上下文版本，写齐原生记录、将本轮标为已纳入上下文、推进 Session 指针、更新 Run 终态并追加终态事件。若部分已生成的最终记录在运行中已追加，不重复写正文；用 Run 的 `committed_context_revision` 确认这一批记录。失败、取消或未知轮次默认不推进上下文；已公开的过程仍可回看。

建议给待领取 Run 建部分索引，给 Session 请求键和单活跃 Run 加唯一约束；事件与分片按 `(session_id, stream_seq)` 有序读取，Pi 恢复记录另建按 Session、generation 和条目顺序的索引。统一规定锁顺序，领取、续租、事件批次、终态的事务都保持短小。队列通知有低频扫表兜底。

## Pi 上下文恢复与 SSE

### Worker 恢复的是已提交的原生 Session

Pi 原生记录包括消息、模型工具调用、Pi 实际收到的工具结果，以及会话头、分支关系和压缩记录（例如摘要和 `firstKeptEntryId`）。压缩本身也是原生事件；当前对外的 `session.compacted` 通知不携带恢复所需的全部字段。Worker 不从前端 delta 反拼上下文，也不手动构造 `messages[]`。

- 正常路径只追加新增原生记录。若从本地 JSONL 提取，不能只看文件变长；应确认旧前缀未变，并验证压缩、分支等路径。无法作为尾部追加时写新 generation 的基线。完整基线可分为有序的有界记录，避免单条无上限。不要任意截断 JSONL。
- 冷 Worker 一次有序查询恢复当前基线和后续已提交记录，不是按轮次做 N 次查询。**不能仅用 `stream_seq <= 某值` 过滤**，否则前面失败轮次的半轮也会混入；必须按 generation 和已提交上下文归属过滤。
- Worker 本地缓存以 Thread、generation、revision 标记。相同版本直接用，落后只补新增记录，基线变化或不确定就重建。提交成功后才更新缓存标记；数据库是事实来源。200k token 不等于 20 万行，优先测恢复字节数、解析延迟和发给模型的 token 数；缓存只减少前两者的重复成本，不减少模型 prompt。

### SSE 历史与临时分片

同一个 Thread 的 `events` 和 `event_chunks` 共用 `stream_seq`，在短事务里串行分配并提交，防止晚提交的低序号被游标跳过。游标对客户端仍是 opaque；私有原生条目不能通过查询或序列化泄露给 SSE。网关按游标读公开事件，生成中的消息再补分片；已完成消息的历史只用最终事件。网关可用每进程一条专用 `LISTEN` 连接，在进程内分发唤醒，不给每条 SSE 分配 PG 连接。

每个写批次最多发一次 `NOTIFY`，只携带查库所需的标识，不放正文。通知是提示，不是消息传输；先注册监听再补读，并定时兜底。短期分片在最终事件提交后保留一个短窗口，超期重连时按最终消息重新同步；如果仍在生成且所需分片已无法补齐，显式提示重新同步，不静默把不完整文本当完整结果。失败轮次的临时输出也可以过期，不承诺逐段永久回放。不要把仍支撑当前 Pi 上下文的原生记录按分片的保留期删除。

## 工具超时、失联与用户「继续」

- `tool.started` 和终态按 `tool_call_id` 关联。自有 Box 命令等有执行回执时，在发请求前持久化 `execution_id`，以及超时边界。正常回执写 `tool.completed`，区分成功、失败、取消和已确认停止的超时。客户端等待超时只触发取消或核对；它既不证明没执行，也不回滚副作用。无可靠回执时写 `tool.outcome_unknown`。
- 租约过期不等于旧 Worker 已停止。执行代数能挡旧 Worker 回写数据库，但不能单凭它挡住外部工具；首版不把已开始的 Run 重新入队。在旧执行停止或被隔离前，阻止共享可写 Workspace 的新执行和空闲 checkpoint。即使之后可判定文件现状，也不能将其误报为上次操作已成功的回执。
- 上游可让用户发送新 prompt（如「继续」），而不是重放上一轮。安全准入后，从最后已提交的 Pi 上下文启动新 Run；宿主用持久化事件生成一条独立于用户消息的**运行时说明**，包括上一轮目标、可证实的回执或「结果未知」、以及先核对现状、不要直接重试的限制。未提交的旧 tool call 不在该上下文，所以不补发孤立的旧 `toolResult`。同 Run 接管若日后实现，才考虑在原调用点用匹配 ID 的工具结果继续。

## 最小交付与验收

1. PostgreSQL Store、幂等入队、租约领取与过期后的保守状态处理。保持现有 public API 形态，清楚区分排队与实际执行。
2. Pi 宿主 Hook、原生条目追加与恢复；两台 Worker 分别执行同一 Thread 的两轮，验证上下文与 Box 文件连续，成功终态和恢复数据原子可见。
3. SSE 短期分片与长期投影：验证运行中断线续传、分片清理后回放最终消息、通知丢失仍可补读、私有字段不会返回。
4. 故障验证：杀掉正在执行工具的 Worker，核对无工具重放、旧执行未停止时不放行；随后用「继续」验证模型收到真实回执或明确的未知说明。再测长 Thread 的冷读、批次提交 p95、WAL 速率和分片清理成本；有证据再引入 Redis、分区或额外调用投影表。
