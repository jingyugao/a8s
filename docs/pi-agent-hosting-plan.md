# 基于 Pi Agent 的通用托管平台方案（本期范围）

> 状态：设计提案，不表示当前代码已经实现。
>
> 目标：a8s 负责通用 Agent 托管，CoCell 等上层只建设业务。Agent 作者主要维护
> `AGENTS.md`、Skills、MCP 和 Sandbox 声明，不需要理解 Pi、Harness、Box、会话文件、
> 执行路由或生命周期状态机。

## 1. 本期边界

本期只做一种工作负载和一种运行拓扑：

- `ServiceKind` 固定为 `pod`。
- 一个 Workspace 稳定绑定 **一个 Harness 和一个 Box**。
- Harness 与 Box 一对一，不共享给其他 Workspace。
- 一个 Workspace 下的多个 Session 共用这套 Harness/Box 和 Workspace 文件。
- 同一 Session 同时最多一个活跃 Run，不同 Session 可以并行。
- Harness 使用 Pi SDK；Box 提供远程文件、命令和 stdio MCP 执行。
- 支持 Agent 内容热更新、正常重启/升级、空闲回收和输入唤醒。

本期明确不做：

- 控制面或 Harness 多副本。
- 主备、跨节点调度、自动故障转移和活跃 Run 跨实例接管。
- 一个 Workspace 多个写 Harness，或一个 Harness 连接多个 Box。
- 其他 ServiceKind、AgentJob、分布式 step 调度和通用 Workflow 引擎。
- 备份容灾、跨实例 Session 复制和不确定工具请求自动重放。

幂等请求、持久事件、状态收尾和 writer fencing 仍属于基本正确性，不因“不做容灾”而省略。

## 2. 总体取舍

建议以 **a8s 为平台主仓库，Pi TypeScript SDK 为执行内核，CoCell 为首个业务应用**。
不要把 Codex App Server 协议换皮成通用 API，也不要把 CoCell 的项目、会话和 Sandbox 管理代码
整体搬进 a8s。

核心设计：

1. **内容与运行环境解耦**：AgentVersion、HarnessRelease、BoxRelease 分别版本化。
2. **Pi SDK 嵌入 Node Harness**：不 fork Pi，不向业务暴露 Pi RPC，不为每次输入启动一次性 CLI。
3. **Remote Box 是工具边界**：Harness 不挂载可写 Workspace，文件、命令和 stdio MCP 在 Box 执行。
4. **Run 固定 AgentVersion**：当前 Run 继续使用旧版本，空闲 Session reload 后，后续 Run 使用新版。
5. **一对一生命周期**：Workspace 是 Harness/Box 绑定、更新、回收和恢复的统一单位。
6. **平台统一收尾失败**：进程异常时 Run 不永久停留在 running；不自动重试结果不明的输入或工具。

Pi 负责模型循环、上下文、工具调用和会话树；a8s 负责发布、路由、持久化、执行状态和生命周期。

## 3. 当前代码如何复用

### 3.1 a8s

可保留并重构：

- `artifacts/`：OCI 包、digest 校验和内容 materialization。
- `control/resources/`：CAS 持久化、request fingerprint、durable intent。
- `control/controllers/`：prepare、close admission、drain、writer release、commit、cleanup。
- `control/ownership/`：Workspace、Instance 和 epoch 的所有权语义。
- `execution/`：request key、原 Binding 路由、OutcomeUnknown 和结果查询。
- `providers/contract/`、`providers/kubernetes/`：计算、存储和端点抽象。
- `storage/`、`sdk/`：PostgreSQL 与 Go/TypeScript 客户端基础。

需要替换：

- `agentc/codex/` 和 Codex 专用 history/turn 适配。
- 把 Agent 内容和运行环境固定在同一次 Replacement 中的公共模型。
- 只有 live subscription、没有持久游标的执行 API。
- 每个 Agent 一个 API Server 的开发安装方式。
- Guest/Codex 一体拓扑，改成独立 Harness 与 Box。

当前 a8s 的 general replacement、rollback 和跨实例恢复仍有未完成边界，本方案只要求正常、受控的
一对一升级流程，不扩展现有容灾目标。

### 3.2 CoCell

CoCell 已具备平台之上的项目、工作流、知识、报告、费用、归档、RBAC、文件和预览。当前分支的
`RuntimePlan` 已区分 `agentRevision` 与 `harnessRevision`，方向可以复用。

但 `SessionManager`、`SandboxRuntime` 和 native App Server relay 深度耦合 Codex。新路径应通过
a8s SDK 适配，而不是继续扩展这些 Codex 接口。

### 3.3 Pi 已具备的扩展点

本机 Pi 1.6.1 提供：

- `createAgentSession()`、`AgentSession`、`SessionManager`。
- `DefaultResourceLoader` 以及 AGENTS、Skills、Prompts、Extensions 的覆盖和追加路径。
- `AgentSession.reload()`，可保留 SessionManager 并重建资源运行时。
- read/write/edit/bash/find/ls 的远程工具扩展点。
- `createMcpExtension()`、`createCodemodeExtension()`、`createToolSearchExtension()`。
- `entry_appended` 和完整 Session Entry 树。

关键约束：

1. SDK Session 默认不加载 CLI 的 MCP 等内置扩展，必须显式加入并 `bindExtensions()`。
2. `reload()` 在 streaming 或 compacting 时拒绝执行，必须由 Harness 在空闲点调用。
3. `grep` 固定使用本地 ripgrep；远程搜索必须覆盖工具的 `execute()`，不能只提供
   `GrepOperations`。Pi 的 SSH 示例也没有覆盖完整工具集。

Pi Harness 镜像需要 Node.js 22.19+。CoCell 当前 Node.js 22.18+ 基线不必因此改变，两者使用独立
构建和镜像。

## 4. 对外模型与作者体验

### 4.1 公共资源

| 资源 | 职责 |
| --- | --- |
| Agent | 可持续发布、可回滚的逻辑 Agent |
| AgentVersion | 不可变内容版本，包含 AGENTS、Skills、MCP、Sandbox 声明和模型策略引用 |
| Workspace | 持久工作区，绑定 Agent 以及唯一 Harness/Box |
| Session | 独立 Pi 对话树，属于一个 Workspace |
| Run | 一次输入执行，记录实际 AgentVersion、HarnessRelease、Box 和结果 |
| Interaction | 结构化人工输入或审批 |
| Credential | 平台凭据引用，不包含 Secret 值 |

内部资源包括 HarnessRelease、HarnessInstance、BoxBinding、ExecutionTarget、epoch 和 Operation。
业务只需要看到发布状态、运行状态和可读错误。

Workspace 可选择跟随 Agent 最新版本或固定某个 AgentVersion。CoCell 项目默认映射为一个 Workspace。

### 4.2 Agent Package

```text
my-agent/
├── AGENTS.md
├── skills/
│   └── code-review/
│       ├── SKILL.md
│       └── scripts/
├── prompts/              # 可选
├── mcp.json              # 可选
└── sandbox.yaml
```

```yaml
# sandbox.yaml
serviceKind: pod           # 本期只能为 pod，可省略并使用默认值
image: registry.example.com/code-sandbox@sha256:...
resources:
  cpu: "1"
  memory: 2Gi
```

```json
{
  "mcpServers": {
    "docs": {
      "url": "https://docs.example.com/mcp",
      "credentialRef": "docs-reader",
      "exposure": "deferred"
    },
    "database": {
      "command": "database-mcp",
      "args": ["--readonly"],
      "credentialRef": "database-reader",
      "execution": "box"
    }
  }
}
```

`credentialRef`、`execution` 等字段由 a8s 校验和转换，不原样交给 Pi 执行。首版不接受任意
`.pi/extensions` 或自定义 Harness 代码。Pi Extension 与 Harness 同进程、同权限，业务自定义能力
优先通过 MCP 提供；平台 Extension 单独审核和发布。

Agentfile 可以保留为高级构建入口，但普通业务不需要编写 Dockerfile、安装 Pi 或管理 Node 依赖。
Skill 所需命令和依赖由 Box 镜像预装，不在 Run 中隐式安装 npm/pip 依赖。

### 4.3 命令体验

```bash
a8s agent publish code-assistant ./my-agent
a8s workspace create dev --agent code-assistant
a8s session create --workspace dev
a8s run send <session-id> --key <request-key> "阅读项目并运行测试"
a8s run events <run-id> --after <event-id>
a8s agent rollback code-assistant <version-id>
```

直接创建 Session 时可自动使用 Agent 的 default Workspace。每个 Workspace 仍只会创建一套
Harness/Box。

## 5. 运行架构

```text
CoCell / 其他业务 / CLI
          │ 稳定 Connect API + SDK
          ▼
a8s-server（本期单副本）
  ├─ Agent / Version / Package
  ├─ Workspace / Session / Run
  ├─ Execution Gateway
  ├─ Event Query / Subscribe(after_event_id)
  └─ Reconciler
          │
PostgreSQL + OCI Registry
          │
          │ 每个 Workspace 一套
          ▼
┌──────────────────┐         authenticated RPC         ┌──────────────────┐
│ Harness Pod      │ ◄────────────────────────────────► │ Box              │
│ Node 22.19+      │                                    │ sandboxd/boxd    │
│ pi-runtime       │                                    │ files/exec/search│
│ Pi AgentSession  │                                    │ stdio MCP        │
│ Session JSONL    │                                    │ Workspace volume │
│ ModelRuntime     │                                    │ tool Secrets     │
└────────┬─────────┘                                    └──────────────────┘
         │ model Secret
         ▼
   Model Provider
```

- 公共 API 和 SDK 延续 Go/Connect。
- Harness 是独立 Node 项目，锁定 Pi 版本，实现内部 gRPC/流式协议。
- Box 可由 a8s Provider 直接管理，也可在 Provider 后接 Cellbox；CoCell 不再直接操作 Box。
- Harness 持有模型凭据，Box 持有工具凭据。
- Harness 不挂载可写 Workspace；Pi 会话使用独立持久存储，不与业务文件混放。
- Session JSONL 的持久化用于正常重启、受控升级和空闲唤醒，不构成容灾承诺。

## 6. Harness 设计

### 6.1 一个 Harness 管当前 Workspace 的多个 Session

每个 Session 有独立：

- `AgentSession` 和 `SessionManager`。
- `VersionedResourceLoader`。
- 执行 mutex、排队输入和活跃 Run。
- MCP 连接生命周期。
- 当前已加载 AgentVersion。

模型客户端、Box 连接、内容缓存和指标客户端按 Harness 进程复用。不同 Session 可以并行，但同一
Session 不允许多个 Run 同时修改 Pi 会话树。

内部接口建议：

```text
Prepare / Inspect / Drain / Stop
SyncAgentVersion / ActivateAgentVersion
OpenSession / CloseSession / ReadSession
StartRun / GetRun / CancelRun / RespondInteraction
SubscribeHarnessEvents
InspectActivity
```

`StartRun` 只负责接受并启动，不等待整个 Run 结束。Pi SDK 的 `prompt()` Promise 在运行完成后才
resolve，不能把它误当成公共 API 的 accepted response。

事件处理以 `agent_settled` 判断一次 Pi 运行彻底稳定；`agent_end` 后仍可能发生自动重试、compaction
或排队工作。

### 6.2 VersionedResourceLoader

不要原地修改正在运行的 Session 的资源目录。Harness 为每个 Session 保存稳定 wrapper，内部按版本
创建 `DefaultResourceLoader`：

```text
/agent/versions/<digest>/
├── AGENTS.md
├── skills/
├── prompts/
└── generated/mcp.json
```

激活新版本时，wrapper 切换到新的 loader，随后 `session.reload()` 调用 wrapper 的 `reload()`。
Pi 看到的 Skill `baseDir` 始终包含内容版本，旧 Run 和新 Run 不共享一个会被改写的目录。

Harness 只加载平台 Extension、MCP/codemode/tool-search 和受控资源，不从 Agent Package 自动加载
任意 Extension。

### 6.3 Session 持久化

本期使用 Pi 官方 `SessionManager` 和 JSONL，不设计数据库版 SessionManager：

- 每个 Session 有固定 session ID 和文件路径。
- JSONL 放在 Harness 的独立持久卷中，Box 工具无权写入。
- 正常停止前等待已接受事件落盘，并调用受控 dispose/shutdown。
- Harness 受控重启或升级后，从相同持久卷重新打开 Session。
- Run 开始时记录 Session leaf；异常中断后从最近有效边界恢复后续新 Run。
- 恢复器必须处理半个 assistant/tool-call 上下文，可通过恢复分支或明确的 interrupted tool result
  修复，不能盲目继续协议不完整的上下文。

本期不做 Session 日志跨实例复制。节点或存储丢失不属于可恢复范围。

## 7. Remote Box

### 7.1 Pi 工具适配

| Pi 工具 | 实现方式 |
| --- | --- |
| read | `ReadOperations`，大文件使用 `createReadStream` |
| write | `WriteOperations`，Box 内原子写入 |
| edit | `EditOperations`，由 Pi 生成 diff，实际读写走 Box |
| bash | `BashOperations`，流式输出、timeout、abort 和 execution ID |
| find / ls | `FindOperations` / `LsOperations` |
| grep | 覆盖 `execute()` 调用远程 Grep |

Box API 至少包括：

```text
Execute / GetExecution / CancelExecution
Read / Write / Delete / Rename / Stat / List
Grep / Glob
Upload / Download
SyncAgentVersion / GetAgentVersionStatus
StartMcp / McpStream / StopMcp
InspectActivity / CloseAdmission / Fence
```

要求：

- Execute 携带 workspace、box、binding epoch、run、tool call、execution ID 和 request key。
- 网络断开后按原 execution ID 查询，不自动重放可能已执行的命令。
- 写操作使用临时文件和原子 rename，可选 expected digest 防止覆盖并发修改。
- 路径限制在授权根目录，防路径和符号链接逃逸。
- 输出、执行时长、文件大小和进程数均有上限。
- Cancel 只终止目标 execution 的受管进程组。
- Harness 与 Box 使用相同的只读 `/agent/versions/<digest>` 逻辑路径，Skill 路径可直接执行。

### 7.2 MCP

- HTTP/streamable HTTP MCP 由 Harness 经受控网络访问，或统一经 egress proxy。
- stdio MCP 默认在 Box 启动。Harness 中运行薄 stdio shim，将 Pi MCP 进程的 stdin/stdout 通过
  双向流桥接到 Box。
- shim 参数只包含 server 名、版本和非 Secret 配置。`credentialRef` 由 Box 侧凭据代理解析，
  不把工具 Secret 放进命令行、OCI 包或 Harness 环境。
- Box 内 MCP 进程以 `session + agentVersion + server` 为 key 管理，避免不同 Session 错误共享状态。
- MCP 更新随 Session 在空闲点 reload，旧 Run 不中途切换连接。

### 7.3 内容分发

Harness 和 Box 都先完整下载、校验一个 AgentVersion，再标记 available。任何一边失败，Workspace
继续使用旧版本。内容包不允许符号链接、特殊文件、私钥或 Secret 文件。

旧版本只有在没有活跃 Run、没有已加载 Session 引用并超过回滚保留窗口后才可回收。不能发布后立即
删除旧 Skill 目录。

## 8. 热更新与回滚

### 8.1 更新分类

| 更新类型 | 是否重建 Harness/Box | 是否 drain Run | 生效语义 |
| --- | --- | --- | --- |
| AGENTS.md / Skills / Prompts | 否 | 否 | 当前 Run 固定旧版，后续 Run 使用新版 |
| MCP 配置 / credential version | 否 | 否 | Session 空闲时重连，后续 Run 使用新版 |
| 模型策略 | 否 | 否 | 后续 Run 显式应用新策略 |
| Pi/HarnessRelease | 替换 Harness | 是 | Session 从持久 JSONL 恢复 |
| Box 镜像 / 资源 / 存储 | 替换 Box | 是 | Workspace 文件保留，Box epoch 提升 |

内容发布流程：

```text
校验目录 → 规范化 manifest/digest → 推送 OCI → 创建 AgentVersion
→ 更新 Workspace desired version
→ Harness/Box 预取并校验 → version available
→ 空闲 Session reload
→ 新启动的 Run 记录并使用该 version
```

发布 API 返回 Version 和 rollout 状态，不等待长 Run。Busy Session 在 `agent_settled` 后 reload。
Run 在真正开始时固定 AgentVersion；固定版本的 Workspace 不自动跟随发布。

### 8.2 Run 级内容一致性

目标是避免“当前 Run 的旧 AGENTS 配新 Skill”：

- Run 开始记录 `agent_version_id`。
- 当前 Run 的 ResourceLoader、MCP 配置和 Skill 路径都指向该版本。
- Box 同步与工具调用校验所需版本仍然存在。
- 当前 Run 不被 reload 或 MCP 重启打断。
- 回滚是重新激活已存在版本，不改写历史。

紧急禁用工具是显式管理操作：关闭 admission，并按授权 abort 受影响 Run，不伪装成普通热更新。

### 8.3 Harness 或 Box 受控升级

本期只做同一 Workspace 的受控替换，不做故障接管：

```text
关闭新 Run admission → 等待当前 Workspace 的 Run/工具结束
→ 停止并证明旧写者退出 → 如需换 Box，Fence(epoch + 1)
→ 启动替换 Harness/Box → 打开持久 Session → 提交新 Binding
→ 打开 admission
```

无法证明旧写者退出时停止升级并显示 blocked/quarantined，不自动强行接管。Box 替换保留 Workspace
文件，但不保留临时进程和未声明的镜像外环境。

## 9. 生命周期与异常语义

### 9.1 正常状态

```text
Creating → Ready → Draining → Stopped
             ▲                  │
             └──── Wake ────────┘

Ready → Upgrading → Ready
Ready/Upgrading → Blocked（需要人工处理）
```

- 创建 Workspace 时依次准备持久存储、Box、Harness、内容和 Binding。
- 删除 Workspace 先关闭 admission，再停止执行，按明确策略保留或删除数据。
- 用户 OFFLINE 与系统 IDLE 分开。

### 9.2 空闲回收

- 没有活跃 Run、排队输入、工具、MCP 活动或未知请求时才回收 Harness。
- Box 有命令、后台进程或 stdio MCP 活动时不得回收。
- 可以先停止 Harness、保留 Box；满足策略后再停止 Box、保留 Workspace 存储。
- 新输入或 Interaction 响应唤醒同一 Workspace 的 Harness/Box。
- 历史读取不唤醒执行环境。
- 观察失败时不按空闲处理。

### 9.3 异常而非容灾

Harness 或 Box 意外丢失时：

1. 控制面将受影响 Run 收尾为 `interrupted/failed`。
2. 工具结果无法确认时标记 `OutcomeUnknown`。
3. 不自动重放原输入，不创建备用实例接管活跃 Run。
4. 用户或业务显式触发重新启动/重建后，后续新 Run 可读取仍存在的持久 Session 和 Workspace。
5. 持久存储也不可用时，直接报告不可恢复，不伪造成功。

## 10. 稳定公共执行 API

```text
AgentService:
  PublishAgent / GetAgent / ListAgentVersions / RollbackAgent

WorkspaceService:
  CreateWorkspace / GetWorkspace / ListWorkspaces
  UpdateWorkspaceAgent / SetWorkspaceDesiredState / DeleteWorkspace

SessionService:
  CreateSession / GetSession / ListSessions / ReadSession / ForkSession

RunService:
  SendMessage / GetRun / LookupRun / CancelRun
  RespondInteraction / SubscribeEvents(after_event_id)
```

稳定事件：

```text
run.accepted / run.started / run.completed / run.failed
run.cancelled / run.interrupted / run.outcome_unknown
message.delta / message.completed
tool.started / tool.output / tool.completed
interaction.requested / interaction.resolved
session.compacted / usage.recorded
agent.version_activated
```

事件包含 scope、workspace、session、run、event ID、时间、AgentVersion 和结构化 payload。
不向业务透传 Pi/Codex 原始对象；大输出截断并链接到受控 artifact。

SendMessage 先持久化 request key 和 Run，再派发。相同 key/相同内容返回原 Run，相同 key/不同内容
返回冲突。事件订阅支持持久游标，断线后查询最终状态，不靠无条件重发输入修复连接问题。

## 11. CoCell 如何成为业务层

### 11.1 对象映射

| CoCell | a8s |
| --- | --- |
| AgentProfile / 一次编辑发布 | Agent / AgentVersion |
| Project | CoCell 自己保留 |
| Project 工作环境 | 一个 Workspace，对应一套 Harness/Box |
| Session | Session |
| Turn | Run |
| Sandbox 镜像选择 | AgentVersion Box 声明或 Workspace 环境策略 |
| 项目归档/恢复 | CoCell 编排 Workspace 保留、归档和恢复 |
| 事件与用量展示 | a8s 稳定事件和 Read API 的 CoCell 投影 |

CoCell 保存 `project_id ↔ workspace_id` 等映射，a8s 不引入 CoCell 类型。两个数据库通过 operation
ID、outbox 和 reconcile 对齐，不做分布式事务。

### 11.2 保留与替换

保留：

- 项目/任务、工作流、知识、报告、复盘、计费、通知、RBAC 和前端。
- 归档产品体验、项目授权和结果验收。
- CoCell Skill/MCP，作为普通 Agent Package 的组成部分，而不是 a8s 的 CoCell 特例。

新 Pi 路径逐步替换：

- `packages/agentcore` 的 Codex App Server 客户端。
- `SandboxRuntime` 中 Codex native thread/turn/history 细节。
- CoCell 对 Harness 发布、进程恢复、request receipt 和 Box fencing 的直接管理。

建议新增独立 `A8sAgentPlatform` adapter，按项目灰度，不在现有 Codex 类中继续增加分支。历史 Codex
会话可只读保留；转到 Pi 时创建带迁移摘要的新 Session，不承诺原生上下文无损转换。

### 11.3 上层业务开发方式

一个业务只需要：

1. 发布 Agent 内容和 MCP。
2. 创建或绑定 Workspace。
3. 用 SDK 创建 Session/Run，消费稳定事件。
4. 在自己的数据库中保存业务状态、任务、报告和费用映射。

业务不需要发布 Harness、理解 Pi Session JSONL、编写 Pod 控制器或实现异常状态收尾。

## 12. 实施顺序

### P0：Pi 技术验证

先写小型 `pi-runtime` spike：

- SDK 创建、落盘和重新打开同一 Session。
- 远程 read/write/edit/bash/find/ls/grep。
- stdio MCP 经 Box 桥接，HTTP MCP 可用。
- 活跃 Run 时不 reload；settle 后同 Session 更新 AGENTS/Skill/MCP。
- 验证 Node/Pi 锁定版本、退出清理和事件顺序。

### P1：一对一纵向链路

- 新 `a8s.package/v2` 和 Agent/AgentVersion/Workspace/Session/Run schema。
- pi-runtime、Box 执行代理、Remote Tools、基础模型策略。
- 固定 `ServiceKind=pod`，一个 Workspace 只创建一套 Harness/Box。
- publish → workspace → session → send → events 全链路。
- Harness 不挂载可写 Workspace，Skill 和 MCP 确实在 Box 执行。

### P2：可靠执行与热更新

- request key、持久 Run/Event、断点订阅。
- Run 固定 AgentVersion、双端预取、空闲 reload、回滚。
- Box execution 查询、取消和 OutcomeUnknown。
- 正常停止/重启后的 Session 恢复。

### P3：生命周期与受控升级

- 空闲回收和输入唤醒。
- Harness/Box drain、升级、epoch fencing 和 Workspace 保留。
- 内容缓存 GC、审计、配额和指标。
- 异常实例的 Run 收尾和显式重建，不做自动容灾。

### P4：CoCell 灰度接入

- a8s TypeScript SDK 和 CoCell adapter。
- 项目/会话/事件/文件/归档映射。
- 新项目优先 Pi，旧 Codex 项目只读或使用独立 legacy runtime。
- 最后删除确认无流量的 Codex 路径。

## 13. 本期验收清单

1. 作者只提供 AGENTS.md、Skills、MCP 和 Box 声明，不出现 Harness/Pi/Pod 运行配置。
2. 每个 Workspace 只有一套一对一 Harness/Box；多个 Session 上下文隔离并共享 Workspace 文件。
3. 所有文件和命令在 Box 执行，包括 grep/find/ls；Harness 没有可写 Workspace。
4. HTTP 与 stdio MCP 可用，Secret 不进入 OCI 包、命令行、事件或公开错误。
5. 重复 request key 不重复创建 Run；断线后可从事件游标继续并查询最终状态。
6. 发布新 AGENTS/Skill/MCP 时不重建 Harness/Box、不杀当前 Run；当前 Run 使用旧版，后续 Run 使用
   新版，旧 Session 上下文保持。
7. 回滚复用热更新链路，失败发布不影响旧版本。
8. 空闲回收后输入自动唤醒，历史与 Workspace 文件保持。
9. Harness/Box 受控升级可恢复 Session 和 Workspace，旧 Box epoch 写请求被拒绝。
10. 异常丢失后 Run 不一直 running；不确定工具结果不自动重放；平台只提供显式重建和后续新 Run，
    不宣称多副本或容灾。
11. CoCell 新项目可通过 a8s 完成会话、文件、归档、工作流、报告和费用归集，且不接触 Pi 原生协议。

## 14. 明确不做的事

- 不 fork Pi，不把 Pi RPC 直接暴露成公共业务 API。
- 不允许业务包在 Harness 中加载任意 Extension。
- 不引入第二种 ServiceKind 或一对多 Harness/Box 拓扑。
- 不做多副本、主备、跨实例接管、跨节点 Session 复制或容灾。
- 不承诺活跃 Run 跨版本、跨实例无损迁移。
- 不对未知结果的输入或有副作用工具做无条件自动重试。
- 不在 a8s 核心引入 CoCell 项目、报告、工作流等业务类型。
- 不在第一阶段建设通用 CRD、分布式 step 调度或复杂 warm pool。
