# Pi 持久化表设计 v3（评审稿）

状态：设计评审稿，未实现。基于 `feat/pi-durable-thread-workers` 现有四表方案演进。
更新时间：2026-12-01

## 1. 设计原则

1. **四层模型**：thread → turn → step → llm sse chunk。
   - thread = 一条持久对话（现 Session）。
   - turn = 一次用户提交到终态（现 Run）。
   - step = turn 内一次模型调用或一次工具调用（现散在 events，提为独立表）。
   - chunk = 模型调用内的流式增量，短期即弃。
2. **结构化唯一存储，无黑盒**：上下文是结构化消息行，不再存 Pi 原生不透明字节。Pi 的 input 由 adapter 从结构化数据用时 build（`SessionManager.inMemory(entries)`），是可再生的派生物，不落黑盒。
3. **不可变消息流（纯 append）**：消息内容一旦写出不改。正确性靠 append + 提交边界保证，而非并发更新。
4. **内容与状态分离**：内容（消息正文、tool 输入）进 append-only 宽表（fillfactor 100）；执行状态（status/lease/时间）进独立窄行（fillfactor 留空闲做 HOT）。更新只落窄状态行。
5. **树支持回溯**：context_entries 用 `parent_id` 成树，thread 用 `leaf_id` 选活跃路径。回溯/分支 = 追加新条目 + 移 leaf，不改旧条目。线性产品可退化为 list。
6. **恢复靠结构化提交边界**：只在 turn 成功时把新消息提交进 context_entries；失败轮的消息不进流，下次 build 自然排除。取代 Pi 的 leaf 回滚（不依赖稳定 Pi entry id）。
7. **窄行 + 代理键 + 少索引**：热表用 bigint 代理键，父表保留自然键 UNIQUE；高频计数器拆窄行；热表索引最小化。

## 2. Pi 输入契约（已核实）

- Pi 是外部 SDK `@earendil-works/pi-coding-agent` / `pi-ai` / `pi-mcp`（1.6.1），`runtime/pi` 是 harness。
- Pi 输入是 **entry 树**（JSONL 文件 + leafId），不是 messages 数组：
  - Go 落盘 `Claim.Snapshot.JSONL`（`platform/thread/pirunner/runner.go:107-112`），Node `SessionManager.open(path)` + `branch(leafId)`（`runtime/pi/src/pi-session.ts:154-158`），SDK `buildSessionContext()` 把 entry 树投影成 LLM messages。
- **SDK 支持外部注入 entry**：`SessionManager.inMemory(cwd, options, entries)`（`session-manager.d.ts:393`，注释"from entries held outside the filesystem"）+ `appendMessage()`。entry schema 公开（v3：SessionHeader + `{type:"message", id, parentId, timestamp, message}`）。
  - → 结构化 build Pi input 可行，无需落盘黑盒。adapter 边界：Go `runner.go:107-112` 落盘前，或 TS `pi-session.ts openManager` 改用 inMemory。
- 黑盒所在：存储层 `NativeDiff` 只校验"每行是 JSON 对象"，把 JSONL 当不透明字节（`platform/thread/snapshot.go`、`storage/pi_thread_context.go`）。
- compaction / retry 在 durable 模式已关闭（`pi-session.ts:63`）。
- 需保留的 entry 类型：`model_change` / `thinking_level_change`（SDK 靠它恢复模型与 thinking level，`sdk.js:86-127`）、`usage`、`custom` 等。结构化上下文须存这些类型，不能只存聊天消息。
- Pi 原生恢复依赖稳定 entry id 的 branch/leaf（`pi-session.ts:162-170`、`harness.ts:536-543`）；本方案用结构化提交边界取代，故不依赖 Pi entry id 稳定。

## 3. 总览

```
workspaces ─┬─ threads ─┬─ turns ─── steps ─── step_state（窄，可变）
            │           │              │
            │           │              └─ chunks（即弃）
            │           └─ context_entries（不可变消息树，parent_id + leaf）
            └─ events（薄通知，公开游标）

辅助：workspace_seq / thread_seq（窄计数器）
复用：agents / agent_versions / bindings
```

内容流（append-only）：context_entries、steps、events、chunks。
可变窄行：turns（status/lease）、step_state、thread.leaf_id、计数器。

## 4. DDL

### 4.1 基础设施（沿用，加代理键）

```sql
CREATE TABLE a8s_pi_workspaces (
    workspace_key       bigint PRIMARY KEY,
    tenant_id           text NOT NULL,
    project_id          text NOT NULL,
    id                  text NOT NULL,
    agent_id            text NOT NULL,
    revision            bigint NOT NULL CHECK (revision > 0),
    service_kind        text NOT NULL DEFAULT 'pod',
    version_policy      text NOT NULL DEFAULT 'fixed',
    desired_version_id  text NOT NULL,
    available_version_id text,
    box_version_id      text NOT NULL,
    desired_state       text NOT NULL DEFAULT 'online',
    status              text NOT NULL DEFAULT 'ready',
    durable             boolean NOT NULL DEFAULT true,
    occupied_turn_key   bigint,
    execution_epoch     bigint NOT NULL DEFAULT 0,
    UNIQUE (tenant_id, project_id, id)
);
-- agents / agent_versions / bindings 沿用 storage/platform.sql，不重复。
-- agent_versions 对应用角色禁 UPDATE/DELETE（不可变历史引用）。
```

### 4.2 Thread

```sql
CREATE TABLE a8s_pi_threads (
    thread_key       bigint PRIMARY KEY,
    workspace_key    bigint NOT NULL REFERENCES a8s_pi_workspaces,
    id               text NOT NULL,
    agent_version_id text NOT NULL,
    status           text NOT NULL DEFAULT 'ready',
    leaf_id          bigint,                      -- 活跃路径 tip，FK 延迟加
    created_at       timestamptz NOT NULL,
    UNIQUE (workspace_key, id)
);
```

### 4.3 Turn

```sql
CREATE TABLE a8s_pi_turns (
    turn_key         bigint PRIMARY KEY,
    thread_key       bigint NOT NULL REFERENCES a8s_pi_threads,
    workspace_key    bigint NOT NULL REFERENCES a8s_pi_workspaces,
    id               text NOT NULL,
    request_key      text NOT NULL,
    actor_id         text,
    agent_version_id text NOT NULL,
    input_fingerprint text NOT NULL,              -- sha256，幂等比对；正文在 turn.accepted 事件
    status           text NOT NULL DEFAULT 'accepted',
    worker_id        text,
    execution_epoch  bigint NOT NULL DEFAULT 0,
    lease_until      timestamptz,
    deadline_at      timestamptz,
    cancel_pending   boolean NOT NULL DEFAULT false,
    outcome_code     text,
    committed_leaf_id bigint,                     -- 成功提交的 leaf
    isolation_evidence text,
    created_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL,
    started_at       timestamptz,
    finished_at      timestamptz,
    UNIQUE (workspace_key, id),
    UNIQUE (thread_key, request_key)
);
CREATE UNIQUE INDEX a8s_pi_active_turn ON a8s_pi_turns (thread_key)
    WHERE status IN ('accepted','running');
CREATE UNIQUE INDEX a8s_pi_workspace_running ON a8s_pi_turns (workspace_key)
    WHERE status = 'running';
CREATE INDEX a8s_pi_queue ON a8s_pi_turns (workspace_key, created_at, turn_key)
    WHERE status = 'accepted' AND worker_id IS NULL;
```

### 4.4 Step（append-only 下发记录）+ StepState（窄，可变）

```sql
CREATE TABLE a8s_pi_steps (
    step_key       bigint PRIMARY KEY,
    turn_key       bigint NOT NULL REFERENCES a8s_pi_turns,
    seq            int NOT NULL,
    kind           text NOT NULL CHECK (kind IN ('llm','tool')),
    call_id        text,                          -- tool: toolCallId
    message_id     text,                          -- llm: messageId
    tool_name      text,
    tool_input     jsonb,                         -- 内容，出站前写一次不改
    execution_id   text,                          -- Box execution ID
    timeout_s      int,
    model          text,
    created_at     timestamptz NOT NULL,
    UNIQUE (turn_key, seq)
);
-- 产出正文在 context_entries（step_key 关联），steps 不存正文、不设 output 列 → 纯 append。

CREATE TABLE a8s_pi_step_state (
    step_key       bigint PRIMARY KEY REFERENCES a8s_pi_steps,
    status         text NOT NULL DEFAULT 'pending',  -- dispatched/completed/outcome_unknown
    is_error       boolean,
    usage          jsonb,                         -- llm 结束写一次
    started_at     timestamptz,
    finished_at    timestamptz
);
```

### 4.5 不可变消息树

```sql
CREATE TABLE a8s_pi_context_entries (
    entry_id       bigint PRIMARY KEY,            -- 我们的稳定 id（分支/leaf 引用）
    thread_key     bigint NOT NULL REFERENCES a8s_pi_threads,
    parent_id      bigint,                        -- null = 根
    turn_key       bigint REFERENCES a8s_pi_turns,
    step_key       bigint REFERENCES a8s_pi_steps, -- 产出该消息的 step；user 消息为 null
    role           text NOT NULL,                 -- system/user/assistant/tool
    entry_type     text NOT NULL DEFAULT 'message', -- message/model_change/thinking_level_change/usage/custom
    content        jsonb NOT NULL,
    created_at     timestamptz NOT NULL
);
CREATE INDEX a8s_pi_ctx_thread_parent ON a8s_pi_context_entries (thread_key, parent_id);

ALTER TABLE a8s_pi_threads ADD CONSTRAINT a8s_pi_thread_leaf
    FOREIGN KEY (leaf_id) REFERENCES a8s_pi_context_entries DEFERRABLE INITIALLY DEFERRED;
```

写入规则：只在 turn 成功时 INSERT 新条目并推进 leaf。失败轮不写 → 无需 committed 标志、无需回滚。

### 4.6 Chunk（即弃）

```sql
CREATE TABLE a8s_pi_chunks (
    workspace_key  bigint NOT NULL,
    id             bigint NOT NULL CHECK (id > 0),  -- 与 events 共享公开游标空间
    step_key       bigint NOT NULL REFERENCES a8s_pi_steps,
    stream_seq     bigint NOT NULL,
    delta          text NOT NULL,
    created_at     timestamptz NOT NULL,
    PRIMARY KEY (workspace_key, id)
);
CREATE INDEX a8s_pi_chunks_step ON a8s_pi_chunks (step_key, id);
```

### 4.7 薄事件日志（公开游标）

```sql
CREATE TABLE a8s_pi_events (
    workspace_key  bigint NOT NULL,
    id             bigint NOT NULL CHECK (id > 0),
    thread_key     bigint NOT NULL REFERENCES a8s_pi_threads,
    stream_seq     bigint NOT NULL,
    turn_key       bigint REFERENCES a8s_pi_turns,
    step_key       bigint REFERENCES a8s_pi_steps,
    type           text NOT NULL,                 -- turn.accepted/started/终态, message.completed, tool.started/completed…
    payload        jsonb,                         -- turn.accepted 带用户输入；其余只放引用，正文在 context_entries
    created_at     timestamptz NOT NULL,
    PRIMARY KEY (workspace_key, id)
);
CREATE UNIQUE INDEX a8s_pi_event_stream ON a8s_pi_events (thread_key, stream_seq);
```

### 4.8 窄计数器

```sql
CREATE TABLE a8s_pi_workspace_seq (
    workspace_key  bigint PRIMARY KEY REFERENCES a8s_pi_workspaces,
    last_event_id  bigint NOT NULL DEFAULT 0
);
CREATE TABLE a8s_pi_thread_seq (
    thread_key     bigint PRIMARY KEY REFERENCES a8s_pi_threads,
    last_stream_seq bigint NOT NULL DEFAULT 0
);
```

发号：锁 workspace 主行（序列化）→ UPDATE 窄计数器 → INSERT events/chunks。宽行不被重写。
注意：事件 id / stream_seq 仍走行锁内计数器，**不用 PG 序列**（序列回滚留空洞会破坏游标校验）。代理键（workspace_key 等）可用序列（非游标，空洞无害）。

## 5. 存储参数

```sql
-- append-only，fillfactor=100（默认）：context_entries, steps, events, chunks
-- 窄可变行，留空闲保 HOT：
ALTER TABLE a8s_pi_step_state    SET (fillfactor = 70);
ALTER TABLE a8s_pi_turns         SET (fillfactor = 80);
ALTER TABLE a8s_pi_workspace_seq SET (fillfactor = 70);
ALTER TABLE a8s_pi_thread_seq    SET (fillfactor = 70);
-- chunks churn 激进清理：
ALTER TABLE a8s_pi_chunks SET (autovacuum_vacuum_scale_factor = 0.02);
-- jsonb 压缩：
ALTER TABLE a8s_pi_context_entries ALTER COLUMN content SET COMPRESSION lz4;
ALTER TABLE a8s_pi_steps ALTER COLUMN tool_input SET COMPRESSION lz4;
```

列顺序：8B 定长（bigint/timestamptz）前置，jsonb/text 居中，boolean 最后，减少对齐 padding。

## 6. 写入路径

| 动作 | 写什么 | 性质 |
|---|---|---|
| SendMessage | INSERT turn + INSERT turn.accepted 事件（带输入）+ UPDATE 计数器 | append + 窄更新 |
| Claim | UPDATE turn(status/lease) + UPDATE workspace(occupied) + INSERT 事件 | HOT |
| 心跳 Renew | UPDATE turn.lease_until | HOT，零索引写 |
| LLM step 开始 | INSERT step + INSERT step_state | append |
| SSE 增量 | INSERT chunks（批量）+ UPDATE 计数器 | append |
| LLM 结束 | INSERT context_entry（正文）+ UPDATE step_state(usage/状态) + INSERT 事件 | append + 窄更新 |
| Tool 出站前 | INSERT step(dispatched, execution_id) + INSERT step_state + INSERT 事件 | append |
| Tool 回执 | INSERT context_entry（结果）+ UPDATE step_state + INSERT 事件 | append + 窄更新 |
| Turn 成功 | INSERT context_entries（批量）+ UPDATE thread.leaf + UPDATE turn(终态) + INSERT 事件 | 一个事务 |
| Turn 失败 | UPDATE turn(终态) + INSERT 事件；context_entries 不动 | 窄更新 |
| 回溯 | INSERT context_entries(parent_id=历史) + UPDATE thread.leaf | append + 窄更新 |
| 清理 chunks | DELETE 批量（终态超 10 分钟） | — |

## 7. 恢复机制（结构化提交边界）

- 上下文只在 turn 成功时提交（INSERT context_entries + 推进 leaf）。失败/取消/失联轮的消息不进流。
- 下一轮 build Pi input 时 walk 到 leaf，自然只含已提交消息，失败轮被排除。无需 Pi leaf 回滚、无需稳定 Pi entry id。
- 失败轮干过什么由 **steps + step_state**（execution_id、status）+ Box 回执保留；宿主据此生成 recoveryNote 注入下一轮，提示模型核对 Box 文件与回执，不自动重放。
- 失联占用解除仍走操作者确认隔离（ConfirmIsolation），不靠时间自动解除。沿用现有租约/整轮超时/清理截止语义。

## 8. 回溯 / 分支

- 回溯到历史节点 X：新消息 `parent_id = X`，UPDATE thread.leaf_id 到新分支 tip。旧分支保留。
- 切回旧分支：UPDATE thread.leaf_id 回旧 tip。
- build Pi input：递归 CTE 从 leaf 走到根 → 反转 → 序列化成 Pi SessionEntry → inMemory(entries)。Pi 每轮只收一条线性路径，分支由本侧管理。
- entry_id 用本侧稳定 id；Pi 内部 entry id 每次 build 可新生成（不依赖其做分支/恢复）。
- compaction 若启用：追加摘要条目 + 移 leaf，不改旧条目，保持不可变。首版保持关闭。

## 9. Build Pi input adapter

- 输入：thread.leaf_id → 递归取 root→leaf 路径上 committed 的 context_entries。
- 序列化：按 Pi entry schema v3 生成 SessionHeader + message/model_change/usage 等 entry（本侧生成 id/parentId 链）。
- 注入：`SessionManager.inMemory(cwd, options, entries)`（TS 边界）或 Go 落盘前序列化成 JSONL（Go 边界）。二选一，建议 TS inMemory（免落盘）。
- 输出：Pi 跑完产生新 entry → 解析回结构化 context_entries（成功才提交）+ steps/step_state。
- 配套改动：完成时 leafId 回报（`ipc.go:76-80`、`harness.ts:367`）改为本侧 leaf；存储侧 generation/revision 绑定改为本侧提交边界。

## 10. 与现有代码映射

| 新表 | 现有 | 变化 |
|---|---|---|
| threads | a8s_pi_sessions | 去 context_jsonl/generation/revision，加 leaf_id |
| turns | a8s_pi_runs | 去 input_text（改 fingerprint + 事件），加 committed_leaf_id |
| steps + step_state | 无（散在 events） | 新表；内容 append、状态窄行 |
| context_entries | pi.context_entry 事件（bytea） | 结构化 jsonb + parent_id，替代黑盒 |
| chunks | a8s_pi_event_chunks | 去 message_id/run_id/session_id，只留 step_key |
| events | a8s_pi_events | 去 native_entry/context_*/agent_version_id，变薄 |
| workspace_seq / thread_seq | workspaces.last_event_id / sessions.last_stream_seq | 拆窄 |

## 11. 待定 / 下一步

- adapter 边界二选一（TS inMemory vs Go 落盘）需结合 pirunner 改造工作量定。
- 跨表 scope 一致性：单列代理 FK + 写入路径纪律（同 workspace 锁内派生）；是否加复合 FK 强约束待权衡（行宽 vs 强度）。
- 旧分支保留/清理策略（分支累积）。
- 超长对话活跃路径投影缓存（首版递归 CTE 即可）。
- 迁移：沿用 v2 的"先校验后变更"模式；存量 bytea 快照需解析成结构化 entry（一次性脚本，逐条校验）。
- 验收：幂等、两 Worker 争领、排队/执行中取消、租约/整轮超时、旧代数拒绝、工具出站前提交、完成事务断连、跨 Worker 恢复、回溯/分支切换、私有事件过滤、公开游标续读。