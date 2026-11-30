import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createNodeA8sClient } from '@a8s/sdk/node';
import { platform as pb } from '@a8s/sdk';

const root = fileURLToPath(new URL('../public', import.meta.url));
const listenHost = process.env.HOST ?? '0.0.0.0';
const port = Number(process.env.PORT ?? 8080);
const endpoint = process.env.A8S_ENDPOINT ?? 'http://pi-smoke-platform:8092';
const token = process.env.A8S_TOKEN;
if (!token || !Number.isInteger(port) || port < 1 || port > 65535) throw new Error('A8S_TOKEN and a valid PORT are required');
const scope = { tenantId: process.env.A8S_TENANT ?? 'default', projectId: process.env.A8S_PROJECT ?? 'pi-smoke' };
const requestTimeoutMs = Number(process.env.A8S_REQUEST_TIMEOUT_MS ?? 30_000);
if (!Number.isSafeInteger(requestTimeoutMs) || requestTimeoutMs < 1 || requestTimeoutMs > 300_000) throw new Error('Invalid A8S_REQUEST_TIMEOUT_MS');
const client = createNodeA8sClient(endpoint, { headers: { authorization: `Bearer ${token}` }, requestTimeoutMs });
const streams = new Set<AbortController>();

function json(res: ServerResponse, value: unknown, status = 200) {
  const body = JSON.stringify(value);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }).end(body);
}
function fail(res: ServerResponse, error: unknown) {
  const message = error instanceof Error && error.name === 'RequestError' ? error.message : 'Platform request failed';
  json(res, { error: message }, 400);
}
async function body(req: IncomingMessage) {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 256 * 1024) throw new Error('Request body too large');
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString() || '{}') as Record<string, string>;
}
function text(value: unknown, max = 256) {
  if (typeof value !== 'string' || !value.trim() || value.length > max) throw new Error('Invalid text field');
  return value;
}
function normalized(event: pb.Event) {
  const out: Record<string, unknown> = {
    id: event.id, type: pb.EventType[event.type], sessionId: event.sessionId,
    runId: event.runId, agentVersionId: event.agentVersionId,
  };
  switch (event.payload.case) {
    case 'message': {
      const value = event.payload.value;
      out.message = { id: value.id, role: pb.MessageRole[value.role], text: value.text, runId: value.runId };
      break;
    }
    case 'messageDelta':
      out.delta = event.payload.value.text;
      break;
    case 'tool':
      out.tool = { name: event.payload.value.name, output: event.payload.value.output, error: event.payload.value.error?.message,
        toolCallId: event.payload.value.toolCallId, inputSummary: event.payload.value.inputSummary,
        detail: event.payload.value.detail, durationMs: Number(event.payload.value.durationMs), truncated: event.payload.value.truncated };
      break;
    case 'run':
      out.run = { id: event.payload.value.id, status: pb.RunStatus[event.payload.value.status], error: event.payload.value.outcome?.error?.message };
      break;
    case 'usage':
      out.usage = { input: Number(event.payload.value.inputTokens), output: Number(event.payload.value.outputTokens), model: event.payload.value.model };
      break;
  }
  return out;
}
async function events(req: IncomingMessage, res: ServerResponse, url: URL) {
  const sessionId = text(url.searchParams.get('sessionId'));
  const supplied = req.headers['last-event-id'];
  const after = typeof supplied === 'string' && supplied ? supplied : url.searchParams.get('after') ?? '';
  const controller = new AbortController();
  streams.add(controller);
  const stop = () => controller.abort();
  req.once('close', stop);
  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8', 'cache-control': 'no-store',
    connection: 'keep-alive', 'x-accel-buffering': 'no',
  });
  res.write(': connected\n\n');
  const heartbeat = setInterval(() => res.write(': heartbeat\n\n'), 15_000);
  try {
    for await (const response of client.platform.run.subscribeEvents({ scope, target: { case: 'sessionId', value: sessionId }, afterEventId: after }, { signal: controller.signal })) {
      if (!response.event) continue;
      const event = normalized(response.event);
      res.write(`id: ${response.event.id}\nevent: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
    }
  } catch (error) {
    if (!controller.signal.aborted) {
      res.write(`event: error\ndata: ${JSON.stringify({ message: 'Event stream interrupted; reconnect with the last cursor' })}\n\n`);
    }
  } finally {
    clearInterval(heartbeat);
    streams.delete(controller);
    req.off('close', stop);
    res.end();
  }
}

async function api(req: IncomingMessage, res: ServerResponse, url: URL): Promise<boolean> {
  const path = url.pathname;
  if (!path.startsWith('/api/')) return false;
  if (req.method === 'GET' && path === '/api/health') return json(res, { status: 'ok' }), true;
  if (req.method === 'GET' && path === '/api/workspaces') {
    const result = await client.platform.workspace.listWorkspaces({ scope, pageSize: 100 });
    return json(res, { workspaces: result.workspaces.map((w) => ({ id: w.id, name: w.name, status: pb.WorkspaceStatus[w.status], agentId: w.agentId, agentVersionId: w.availableVersionId })) }), true;
  }
  if (req.method === 'GET' && path === '/api/sessions') {
    const workspaceId = text(url.searchParams.get('workspaceId'));
    const result = await client.platform.session.listSessions({ scope, workspaceId, pageSize: 100 });
    return json(res, { sessions: result.sessions.map((s) => ({ id: s.id, workspaceId: s.workspaceId, status: pb.SessionStatus[s.status], agentVersionId: s.agentVersionId, createdAt: s.createdAt ? new Date(Number(s.createdAt.seconds) * 1000).toISOString() : undefined })) }), true;
  }
  if (req.method === 'POST' && path === '/api/sessions') {
    const input = await body(req);
    const result = await client.platform.session.createSession({ scope, target: { case: 'workspaceId', value: text(input.workspaceId) }, requestKey: text(input.requestKey) });
    if (!result.session) throw new Error('Platform returned no Session');
    return json(res, { session: { id: result.session.id, workspaceId: result.session.workspaceId, agentVersionId: result.session.agentVersionId } }), true;
  }
  if (req.method === 'POST' && path === '/api/messages') {
    const input = await body(req);
    const result = await client.platform.run.sendMessage({ scope, sessionId: text(input.sessionId), requestKey: text(input.requestKey), text: text(input.text, 128 * 1024) });
    if (!result.run) throw new Error('Platform returned no Run');
    return json(res, { run: { id: result.run.id, status: pb.RunStatus[result.run.status], agentVersionId: result.run.agentVersionId } }, 202), true;
  }
  if (req.method === 'POST' && path === '/api/cancel') {
    const input = await body(req);
    const result = await client.platform.run.cancelRun({ scope, runId: text(input.runId), requestKey: text(input.requestKey) });
    if (!result.run) throw new Error('Platform returned no Run');
    return json(res, { run: { id: result.run.id, status: pb.RunStatus[result.run.status] } }), true;
  }
  if (req.method === 'GET' && path === '/api/events') {
    await events(req, res, url);
    return true;
  }
  return json(res, { error: 'Not found' }, 404), true;
}

const files: Record<string, [string, string]> = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/index.html': ['index.html', 'text/html; charset=utf-8'],
  '/app.js': ['app.js', 'text/javascript; charset=utf-8'],
  '/styles.css': ['styles.css', 'text/css; charset=utf-8'],
  '/favicon.svg': ['favicon.svg', 'image/svg+xml'],
};

const server: Server = createServer((req, res) => {
  void (async () => {
    const url = new URL(req.url ?? '/', 'http://localhost');
    if (await api(req, res, url)) return;
    const sdkModule = /^\/sdk\/[a-z]+\.js$/.test(url.pathname) ? url.pathname.slice(1) : undefined;
    const file = files[url.pathname] ?? (sdkModule ? [sdkModule, 'text/javascript; charset=utf-8'] : undefined);
    if (!file || req.method !== 'GET') return json(res, { error: 'Not found' }, 404);
    const content = await readFile(join(root, file[0]));
    res.writeHead(200, { 'content-type': file[1], 'cache-control': 'no-store' }).end(content);
  })().catch((error) => { if (!res.headersSent) fail(res, error); else res.destroy(); });
});
server.listen(port, listenHost, () => console.log(`Pi Chat listening on ${listenHost}:${port}`));
const shutdown = () => {
  for (const controller of streams) controller.abort();
  server.close(() => process.exit(0));
};
process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);
