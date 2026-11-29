import { renderMarkdown } from './markdown.js';
import type { ChatEvent, RunStatus, ToolView } from './types.js';

type ToolState = ToolView & { status: 'running' | 'completed' | 'failed' };
type RunView = {
  id: string; version: string; status: RunStatus; user: string; assistant: string;
  tools: Map<string, ToolState>; error?: string;
};
export interface ConversationState { activeRun: string | null; status: string; version: string; usage: string }

export class ConversationRenderer {
  private runs = new Map<string, RunView>();
  private active: string | null = null;
  private version = '';
  private usage = '';
  constructor(private readonly container: HTMLElement, private readonly changed: (state: ConversationState) => void) {}

  reset() {
    this.runs.clear(); this.active = null; this.version = ''; this.usage = '';
    this.container.replaceChildren(); this.publish('就绪');
  }
  get empty() { return this.runs.size === 0; }
  private publish(status: string) {
    this.changed({ activeRun: this.active, status, version: this.version, usage: this.usage });
  }
  private run(id: string) {
    let run = this.runs.get(id);
    if (!run) {
      run = { id, version: '', status: 'ACCEPTED', user: '', assistant: '', tools: new Map() };
      this.runs.set(id, run);
    }
    return run;
  }
  apply(event: ChatEvent) {
    if (event.agentVersionId) this.version = event.agentVersionId;
    if (event.type === 'AGENT_VERSION_ACTIVATED') { this.publish('Agent 内容已更新'); return; }
    if (!event.runId) return;
    const run = this.run(event.runId);
    if (event.agentVersionId) run.version = event.agentVersionId;
    switch (event.type) {
      case 'RUN_ACCEPTED': case 'RUN_STARTED':
        this.active = run.id; run.status = event.run?.status ?? 'RUNNING';
        this.publish(run.status === 'ACCEPTED' ? '已接受，等待启动…' : 'Agent 正在工作…');
        break;
      case 'RUN_COMPLETED': case 'RUN_FAILED': case 'RUN_CANCELLED': case 'RUN_INTERRUPTED': case 'RUN_OUTCOME_UNKNOWN':
        run.status = event.run?.status ?? 'COMPLETED'; run.error = event.run?.error;
        if (this.active === run.id) this.active = null;
        this.publish(run.error ?? (run.status === 'COMPLETED' ? '就绪' : run.status));
        break;
      case 'MESSAGE_DELTA':
        run.assistant += event.delta ?? '';
        break;
      case 'MESSAGE_COMPLETED': {
        const message = event.message;
        if (!message) break;
        if (message.role === 'USER') run.user = message.text;
        // Empty tool-use assistant messages do not erase streamed/final text.
        else if (message.role === 'ASSISTANT' && message.text) run.assistant = message.text;
        break;
      }
      case 'TOOL_STARTED': case 'TOOL_OUTPUT': case 'TOOL_COMPLETED': {
        const view = event.tool;
        if (!view) break;
        const key = view.toolCallId || view.name;
        const previous = run.tools.get(key);
        run.tools.set(key, { ...previous, ...view,
          inputSummary: view.inputSummary || previous?.inputSummary || '',
          output: view.output || previous?.output || '',
          detail: view.detail || previous?.detail || '',
          status: event.type === 'TOOL_COMPLETED' ? view.error ? 'failed' : 'completed' : 'running' });
        this.publish(event.type === 'TOOL_COMPLETED' ? '工具调用完成' : `正在调用 ${view.name}…`);
        break;
      }
      case 'USAGE_RECORDED':
        if (event.usage) this.usage = `${event.usage.input + event.usage.output} tokens`;
        break;
    }
    this.render();
  }
  private element(tag: string, className: string, text?: string) {
    const node = document.createElement(tag);
    node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }
  private tool(view: ToolState) {
    const detail = this.element('details', 'tool-detail');
    const summary = this.element('summary', 'tool-summary');
    const icon = view.status === 'running' ? '◌' : view.status === 'failed' ? '✕' : '✓';
    summary.append(this.element('span', `tool-state ${view.status}`, icon), this.element('strong', 'tool-name', view.name));
    if (view.inputSummary) summary.append(this.element('code', 'tool-input', view.inputSummary));
    const meta = [view.toolCallId ? `call ${view.toolCallId.slice(0, 12)}…` : '', view.durationMs ? `${view.durationMs}ms` : ''].filter(Boolean).join(' · ');
    if (meta) summary.append(this.element('span', 'tool-meta', meta));
    detail.append(summary);
    const body = this.element('div', 'tool-body');
    if (view.detail) body.append(this.element('pre', 'tool-diff', view.detail));
    if (view.output) body.append(this.element('pre', 'tool-output', view.output));
    if (view.error) body.append(this.element('div', 'tool-error', view.error));
    if (view.truncated) body.append(this.element('div', 'tool-meta', '输出已截断'));
    if (!view.detail && !view.output && !view.error) body.append(this.element('span', 'tool-meta', view.status === 'running' ? '执行中…' : '工具已完成'));
    detail.append(body);
    return detail;
  }
  private render() {
    this.container.replaceChildren();
    for (const run of this.runs.values()) {
      const section = this.element('section', 'run-block');
      const meta = this.element('div', 'run-meta');
      meta.append(this.element('span', 'run-status', run.status), this.element('code', 'run-version', run.version));
      section.append(meta);
      if (run.user) {
        const user = this.element('article', 'message user');
        user.append(this.element('div', 'avatar', '你'));
        const body = this.element('div', 'message-body');
        body.append(this.element('div', 'author', '你'), this.element('div', 'bubble', run.user));
        user.append(body);
        section.append(user);
      }
      if (run.tools.size) {
        const tools = this.element('div', 'tool-list');
        for (const tool of run.tools.values()) tools.append(this.tool(tool));
        section.append(tools);
      }
      if (run.assistant || this.active === run.id) {
        const assistant = this.element('article', 'message assistant');
        assistant.append(this.element('div', 'avatar', 'π'));
        const body = this.element('div', 'message-body');
        body.append(this.element('div', 'author', 'Pi Agent'));
        const content = this.element('div', 'bubble markdown');
        if (run.assistant) content.innerHTML = renderMarkdown(run.assistant);
        else content.append(this.element('span', 'thinking', '正在思考…'));
        body.append(content); assistant.append(body); section.append(assistant);
      }
      if (run.error) section.append(this.element('div', 'run-error', run.error));
      this.container.append(section);
    }
    this.container.scrollTop = this.container.scrollHeight;
  }
}
