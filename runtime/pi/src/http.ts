import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { posix } from 'node:path';
import { type Harness, sameToken } from './harness.ts';
import { bad, bearer, Fault, id, localPath, missing, object, origin, string, version } from './protocol.ts';

const MAX_BODY = 256 * 1024;
const MAX_TARGET = 2048;

async function body(req: IncomingMessage): Promise<Record<string, unknown>> {
  const type = req.headers['content-type']?.split(';', 1)[0]?.trim().toLowerCase();
  if (type !== 'application/json') throw new Fault(415, 'UNSUPPORTED_MEDIA_TYPE', 'Expected application/json');
  if (Number(req.headers['content-length']) > MAX_BODY) throw tooLarge();
  const buffers: Buffer[] = [];
  let bytes = 0;
  // Keep the response usable for 413 instead of letting the iterator destroy the socket.
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    bytes += chunk.length;
    if (bytes > MAX_BODY) throw tooLarge();
    buffers.push(chunk);
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(buffers)));
  } catch {
    throw bad('Invalid JSON body');
  }
  return object(parsed);
}

const tooLarge = () => new Fault(413, 'BODY_TOO_LARGE', 'Body exceeds size limit');

function send(res: ServerResponse, status: number, data: unknown) {
  if (res.destroyed) return;
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'x-content-type-options': 'nosniff' });
  res.end(JSON.stringify(data));
}

function integer(input: unknown, name: string, min: number, max = Number.MAX_SAFE_INTEGER): number {
  if (typeof input !== 'number' || !Number.isSafeInteger(input) || input < min || input > max) throw bad(`Invalid ${name}`);
  return input;
}

function queryInt(input: string | null, name: string, fallback: number, min: number, max?: number) {
  if (input === null) return fallback;
  if (!/^\d{1,16}$/.test(input)) throw bad(`Invalid ${name}`);
  return integer(Number(input), name, min, max);
}

async function route(harness: Harness, token: string, req: IncomingMessage, res: ServerResponse) {
  const raw = req.url ?? '';
  if (!raw || Buffer.byteLength(raw) > MAX_TARGET) throw new Fault(414, 'TARGET_TOO_LONG', 'Invalid request target');
  const pathname = raw.split('?', 1)[0];
  // Match the raw path before URL parsing; WHATWG URL would silently collapse dot segments.
  if (!/^\/[A-Za-z0-9._\/-]*$/.test(pathname) || pathname.includes('//') || pathname.split('/').some((p) => p === '.' || p === '..')) {
    throw bad('Invalid request path');
  }
  const url = new URL(raw, 'http://harness');
  const method = req.method;
  if (method === 'GET' && pathname === '/healthz') {
    const health = harness.health();
    return send(res, health.status === 'unavailable' ? 503 : 200, health);
  }
  const auth = req.headersDistinct.authorization;
  if (auth?.length !== 1 || !auth[0].startsWith('Bearer ') || !sameToken(token, auth[0].slice(7))) {
    res.setHeader('www-authenticate', 'Bearer');
    throw new Fault(401, 'UNAUTHENTICATED', 'Bearer token required');
  }
  if (method === 'POST' && pathname === '/v1/workspaces/prepare') {
    const input = await body(req);
    const box = object(input.box, 'box');
    const boxRoot = box.contentRoot === undefined ? undefined : localPath(box.contentRoot, 'Box contentRoot');
    if (boxRoot !== undefined && (boxRoot === '/' || posix.resolve(boxRoot) !== boxRoot || /[\x00-\x1f\\]/.test(boxRoot))) throw bad('Invalid Box contentRoot');
    return send(res, 200, await harness.prepare({
      workspaceId: id(input.workspaceId, 'workspaceId'),
      box: {
        endpoint: origin(box.endpoint, 'Box endpoint'), token: bearer(box.token, 'Box token'),
        boxId: box.boxId === undefined ? undefined : id(box.boxId, 'boxId'),
        epoch: box.epoch === undefined ? undefined : integer(box.epoch, 'epoch', 1), contentRoot: boxRoot,
      },
      contentRoot: localPath(input.contentRoot, 'contentRoot'), sessionRoot: localPath(input.sessionRoot, 'sessionRoot'),
    }));
  }
  if (method === 'POST' && pathname === '/v1/versions/sync') {
    const input = await body(req);
    return send(res, 200, await harness.sync(id(input.workspaceId, 'workspaceId'), version(input.version)));
  }
  if (method === 'POST' && pathname === '/v1/sessions') {
    const input = await body(req);
    return send(res, 200, await harness.create(id(input.workspaceId, 'workspaceId'), id(input.sessionId, 'sessionId'), version(input.agentVersion)));
  }
  if (method === 'POST' && pathname === '/v1/runs') {
    const input = await body(req);
    const run = harness.start({
      workspaceId: id(input.workspaceId, 'workspaceId'), sessionId: id(input.sessionId, 'sessionId'),
      runId: id(input.runId, 'runId'), requestKey: string(input.requestKey, 'requestKey', 256), text: string(input.text, 'text', 128 * 1024),
    });
    return send(res, run.status === 'accepted' ? 202 : 200, run);
  }
  const runPath = /^\/v1\/runs\/([^/]+)(\/cancel)?$/.exec(pathname);
  if (runPath) {
    const runId = id(runPath[1], 'runId');
    if (method === 'GET' && !runPath[2]) return send(res, 200, harness.get(runId));
    if (method === 'POST' && runPath[2]) {
      const run = harness.cancel(runId);
      return send(res, run.cancelRequested ? 202 : 200, run);
    }
  }
  if (method === 'GET' && pathname === '/v1/events') {
    for (const key of ['workspaceId', 'after', 'limit']) if (url.searchParams.getAll(key).length > 1) throw bad('Duplicate event query parameter');
    return send(res, 200, harness.events(id(url.searchParams.get('workspaceId'), 'workspaceId'),
      queryInt(url.searchParams.get('after'), 'after', 0, 0), queryInt(url.searchParams.get('limit'), 'limit', 100, 1, 500)));
  }
  if (method === 'GET' && pathname === '/v1/workspaces/box-quiescence') {
    if (url.searchParams.getAll('workspaceId').length !== 1) throw bad('Expected one workspaceId');
    return send(res, 200, await harness.boxQuiescence(id(url.searchParams.get('workspaceId'), 'workspaceId')));
  }
  if (method === 'POST' && pathname === '/v1/workspaces/drain') {
    const input = await body(req);
    return send(res, 200, await harness.drain(id(input.workspaceId, 'workspaceId')));
  }
  throw missing('Route not found');
}

export function createHarnessServer(harness: Harness, token: string) {
  bearer(token, 'Harness bearer token');
  return createServer({ maxHeaderSize: 8192, headersTimeout: 10_000, requestTimeout: 15_000 }, (req, res) => {
    // For routes without a body (or early rejection), close rather than consume an unbounded upload.
    if (req.headers['transfer-encoding'] || Number(req.headers['content-length']) > 0) res.setHeader('connection', 'close');
    const timer = setTimeout(() => { if (!req.complete) req.destroy(); }, 15_000);
    req.once('end', () => clearTimeout(timer));
    res.once('close', () => clearTimeout(timer));
    void route(harness, token, req, res).catch((error: unknown) => {
      const fault = error instanceof Fault ? error : new Fault(500, 'INTERNAL', 'Harness request failed');
      send(res, fault.status, { error: { code: fault.code, message: fault.message } });
    });
  });
}
