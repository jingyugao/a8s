import type { ChatEvent, RunStatus, Session, Workspace } from './types.js';

export class PiChatClient {
  constructor(private readonly baseUrl = '') {}

  private async request<T>(path: string, init: RequestInit = {}): Promise<T> {
    const response = await fetch(this.baseUrl + path, {
      ...init, headers: { 'content-type': 'application/json', ...init.headers },
    });
    const body = await response.json();
    if (!response.ok) throw new Error(body.error ?? `HTTP ${response.status}`);
    return body as T;
  }

  async workspaces(): Promise<Workspace[]> {
    return (await this.request<{ workspaces: Workspace[] }>('/api/workspaces')).workspaces;
  }
  async sessions(workspaceId: string): Promise<Session[]> {
    return (await this.request<{ sessions: Session[] }>(`/api/sessions?workspaceId=${encodeURIComponent(workspaceId)}`)).sessions;
  }
  async createSession(workspaceId: string, requestKey: string): Promise<Session> {
    return (await this.request<{ session: Session }>('/api/sessions', {
      method: 'POST', body: JSON.stringify({ workspaceId, requestKey }),
    })).session;
  }
  async sendMessage(sessionId: string, requestKey: string, text: string): Promise<{ id: string; status: RunStatus; agentVersionId: string }> {
    return (await this.request<{ run: { id: string; status: RunStatus; agentVersionId: string } }>('/api/messages', {
      method: 'POST', body: JSON.stringify({ sessionId, requestKey, text }),
    })).run;
  }
  async cancelRun(runId: string, requestKey: string): Promise<void> {
    await this.request('/api/cancel', { method: 'POST', body: JSON.stringify({ runId, requestKey }) });
  }

  /** One SSE connection. Call again with the last event ID after a disconnect. */
  async stream(sessionId: string, after: string, onEvent: (event: ChatEvent) => void, signal: AbortSignal): Promise<void> {
    const response = await fetch(this.baseUrl + `/api/events?sessionId=${encodeURIComponent(sessionId)}&after=${encodeURIComponent(after)}`, {
      signal, headers: after ? { 'last-event-id': after } : {},
    });
    if (!response.ok || !response.body) throw new Error(`Event stream HTTP ${response.status}`);
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    for (;;) {
      const { done, value } = await reader.read();
      buffer += decoder.decode(value, { stream: !done });
      let boundary = buffer.indexOf('\n\n');
      while (boundary >= 0) {
        const frame = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        let id = '', data = '';
        for (const line of frame.split('\n')) {
          if (line.startsWith('id: ')) id = line.slice(4);
          if (line.startsWith('data: ')) data += (data ? '\n' : '') + line.slice(6);
        }
        if (id && data) onEvent({ ...JSON.parse(data), id });
        boundary = buffer.indexOf('\n\n');
      }
      if (done) return;
    }
  }
}
