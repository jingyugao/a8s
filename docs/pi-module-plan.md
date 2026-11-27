# Pi Agent 平台模块分工（P0/P1）

> 本文是并行实现的协作契约。总体范围和语义见 `pi-agent-hosting-plan.md`。
> 已合并的实现、验证命令和剩余边界见 `pi-implementation-status.md`。
> 本期固定 `ServiceKind=pod`，每个 Workspace 一对一绑定一个 Harness 和一个 Box。
> 不做多副本、主备、跨实例接管或容灾。

## 模块与目录归属

| 模块 | 独立 worktree/branch | 允许修改 |
| --- | --- | --- |
| Contracts & Agent Package | `a8s-pi-contracts` / `feat/pi-contracts` | `agentpkg/`、`api/proto/a8s/platform/v1/`、`api/gen/a8s/platform/`、`sdk/ts/src/gen/a8s/platform/`、`cmd/a8s-agent/` |
| Pi Harness | `a8s-pi-harness` / `feat/pi-harness` | `runtime/pi/` |
| Box | `a8s-pi-box` / `feat/pi-box` | `box/`、`cmd/a8s-box/` |
| Platform | `a8s-pi-platform` / `feat/pi-platform` | `platform/`、`storage/platform*`、`cmd/a8s-platform/` |

不要修改其他模块目录、旧 Codex 链路、根 Makefile、部署文件或环境配置。不要部署、推送镜像、
访问生产资源或读取 Secret。每个代理只在自己的 worktree 工作，完成后运行本模块测试并 commit。

## 公共领域模型

```text
Agent(id, name, desiredVersionId)
AgentVersion(id, agentId, packageRef, packageDigest, manifestDigest, sandboxSpec)
Workspace(id, agentId, versionPolicy, desiredVersionId, harnessBinding, boxBinding, epoch, desiredState)
Session(id, workspaceId, agentVersionId, status)
Run(id, sessionId, requestKey, agentVersionId, status, outcome)
Event(id, workspaceId, sessionId, runId, type, payload, createdAt)
```

- AgentVersion 不可变，Workspace 可 followLatest 或 fixed。
- 一个 Workspace 只有一个 Harness Binding 和一个 Box Binding。
- Session 属于 Workspace；同 Session 同时最多一个活跃 Run。
- Run 固定 AgentVersion。
- 内容更新不替换 Harness/Box，不提升 Box epoch。
- Harness/Box 受控替换才 drain 并提升相应 Binding epoch。
- 请求超时不等于未执行；相同 request key 返回原结果，不同 payload 冲突。

## Agent Package v2

输入目录：

```text
AGENTS.md                  必需，普通文件
skills/<name>/SKILL.md     可选，每个 Skill 完整目录
prompts/*.md               可选
mcp.json                   可选，mcpServers 格式 + credentialRef/execution=box
sandbox.yaml               必需，serviceKind 仅允许 pod
```

manifest 使用 `a8s.package/v2`，记录排序后的路径、mode、size、SHA-256、SandboxSpec 和 MCP 非 Secret
配置。拒绝符号链接、特殊文件、路径逃逸、重复 Skill 名、明文 Secret 字段和非法 serviceKind。
OCI 发布可使用既有 `artifacts/` 的 registry 能力，但不得修改它。

## 内部 HTTP 契约

内部服务均使用 bearer token；token 只来自环境变量，不写日志。JSON 使用 camelCase。错误体为
`{"error":{"code":"...","message":"..."}}`，不返回堆栈或 Secret。

### Harness API（由 Harness 实现，Platform 调用）

```text
GET  /healthz
POST /v1/workspaces/prepare
     {workspaceId, box:{endpoint,token}, contentRoot, sessionRoot}
POST /v1/versions/sync
     {workspaceId, version:{id,digest,sourcePath}}
POST /v1/sessions
     {workspaceId, sessionId, agentVersion:{id,digest,sourcePath}}
POST /v1/runs
     {workspaceId, sessionId, runId, requestKey, text}
GET  /v1/runs/{runId}
POST /v1/runs/{runId}/cancel
GET  /v1/events?workspaceId=...&after=...
POST /v1/workspaces/drain
     {workspaceId}
```

P0/P1 的 `sourcePath` 是已经由平台安全 materialize 的不可变版本目录，用于本地纵向链路；OCI 运行时
拉取在后续替换该来源，不改变公共模型。Harness 不得接受任意宿主机路径：配置的 contentRoot 下的
`versions/<digest>` 才合法。Session JSONL 位于 sessionRoot。

`POST /v1/runs` 在 Run 接受后立即返回，不等待模型完成。Run 状态至少包括
`accepted/running/completed/failed/cancelled/interrupted/outcome_unknown`。

### Box API（由 Box 实现，Harness 调用）

```text
GET  /healthz
POST /v1/execute
     {executionId, command, cwd, env, timeoutSeconds}
     响应 NDJSON：accepted/output/completed；断连后可查询原 executionId
GET  /v1/executions/{executionId}
POST /v1/executions/{executionId}/cancel
POST /v1/files/read       {path} -> {contentBase64,mimeType?}
POST /v1/files/write      {path,contentBase64,expectedDigest?}
POST /v1/files/mkdir      {path}
POST /v1/files/access     {path,writable?}
POST /v1/files/stat       {path}
POST /v1/files/list       {path,limit?}
POST /v1/files/glob       {pattern,cwd,ignore,limit}
POST /v1/files/grep       {pattern,path,glob?,ignoreCase?,literal?,context?,limit?}
POST /v1/versions/sync    {workspaceId,version:{id,digest,sourcePath}}
POST /v1/mcp/stdio        后续流式桥接；P1 至少定义受控进程 key 和生命周期，不执行任意 shell 拼接
```

Box 的写根目录由服务启动配置指定；所有路径规范化并限制在 Workspace/只读内容根。写文件必须临时文件 +
原子 rename。执行记录至少保留到可查询，重复 executionId 相同 payload 返回原记录，不同 payload 冲突。

## Pi Harness 内部要求

- 使用 `@earendil-works/pi-coding-agent` SDK，不 fork Pi。
- 一个 Harness 可加载当前 Workspace 的多个 AgentSession；Session 级 mutex。
- 显式接入 `createMcpExtension`、codemode、tool-search 并 bindExtensions。
- `VersionedResourceLoader` 让 AGENTS/Skill/Prompt 路径包含版本 digest。
- 仅在 Session settle/idle 后 reload；当前 Run 固定旧版本。
- 远程 read/write/edit/bash/find/ls 使用 Box client；grep 覆盖 execute。
- Pi SessionManager 持久化在 sessionRoot；事件和 Run 元数据持久化到 Harness 本地 JSONL。
- 模型策略由后续 Platform 注入；测试不得依赖真实模型。

## 验收与集成

每个模块必须有单元测试，至少覆盖路径/身份/版本/request-key 的核心失败场景。最终主代理负责：

1. 逐个 review 和合并分支。
2. 修正跨模块契约差异。
3. 增加最小本地纵向 smoke（fake model 或真实 mock provider，不消耗真实 token）。
4. 运行 Go/TypeScript 测试、构建和 whitespace 检查。
5. 明确列出已实现与尚未实现，不把骨架声称为生产可用。
