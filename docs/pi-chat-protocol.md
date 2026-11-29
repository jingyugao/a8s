# Pi Chat 对话协议与前端 SDK

## 分层

```text
Pi AgentSession
  → Harness 内部事件
  → Platform Event（a8s.platform.v1.Event）
  → Connect RunService.SubscribeEvents
  → Pi Chat Node 后端
  → 浏览器 SSE + @PiChatClient/ConversationRenderer
```

公共 Platform 使用 Connect RPC。核心模型是 `Agent`、`Workspace`、`Session`、
`Run` 和 `Event`。一次 `SendMessage` 创建 Run；调用方必须提供稳定的
`requestKey`，相同 Session/key/输入返回原 Run，不同输入发生冲突。

Web 后端把 Platform Event 转为浏览器容易消费的 SSE。SSE 的 `id` 是 Platform
签发的 opaque cursor；客户端重连时携带最后处理的 ID，不自行解析或构造游标。

## 浏览器 API

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | `/api/workspaces` | Workspace 列表 |
| GET | `/api/sessions?workspaceId=…` | Session 列表 |
| POST | `/api/sessions` | 创建 Session |
| POST | `/api/messages` | 发送消息并返回 Run |
| POST | `/api/cancel` | 取消 Run |
| GET | `/api/events?sessionId=…&after=…` | SSE 回放并跟随事件 |

## 事件

| 事件 | 主要数据 |
| --- | --- |
| `RUN_ACCEPTED` / `RUN_STARTED` | Run ID、Session、AgentVersion、状态 |
| `RUN_COMPLETED` / `FAILED` / `CANCELLED` / `INTERRUPTED` / `OUTCOME_UNKNOWN` | 终态和结构化错误 |
| `MESSAGE_DELTA` | Assistant 文本增量 |
| `MESSAGE_COMPLETED` | 用户或 Assistant 的完整文本 |
| `TOOL_STARTED` | 工具名、调用 ID、安全输入摘要 |
| `TOOL_OUTPUT` | 有界工具输出 |
| `TOOL_COMPLETED` | 输出、diff、耗时、错误和截断标志 |
| `USAGE_RECORDED` | 输入/输出 token 和模型 |
| `AGENT_VERSION_ACTIVATED` | 新激活内容版本 |
| `SESSION_COMPACTED` | Session compaction 状态 |

工具详情是面向展示的**受控投影**：内置文件工具显示路径，Bash 显示经 Secret
redaction 和长度限制的命令，Edit 可以显示 diff。MCP、codemode 和自定义工具不会默认
透传任意参数。不要把原始 Pi 对象、Secret、内部 endpoint 或完整远程错误直接给浏览器。

## 浏览器 SDK

```js
import { PiChatClient, ConversationRenderer } from '/sdk/index.js';

const client = new PiChatClient();
const renderer = new ConversationRenderer(document.querySelector('#messages'), state => {
  // state: activeRun、status、version、usage
  console.log(state);
});

const sessions = await client.sessions('pi-smoke');
const session = sessions.at(-1);

let cursor = '';
await client.stream(session.id, cursor, event => {
  cursor = event.id;
  renderer.apply(event);
}, new AbortController().signal);
```

`ConversationRenderer` 处理 Run 分组、用户/Assistant 消息、流式 delta、工具明细、
错误和用量。`renderMarkdown` 支持标题、列表、引用、链接、行内代码和 fenced code；
原始 HTML 总是转义，链接仅允许 HTTP(S)。

SDK 源文件位于 `sdk/src/`：

- `types.ts`：浏览器事件和视图模型。
- `client.ts`：REST、发送/取消和带游标的 SSE 读取。
- `renderer.ts`：框架无关的 DOM 对话渲染。
- `markdown.ts`：安全 Markdown 子集。

当前 SDK 是该 demo 的内部浏览器模块，不是已发布 npm 包。通用生产 UI 还需要认证、
权限、限流和正式版本化策略。
