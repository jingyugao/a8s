import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { once } from 'node:events';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Server } from 'node:http';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { sha256, type Version } from '../src/protocol.ts';

export const BOX_TOKEN = 'fake-box-token';
export const HARNESS_TOKEN = 'fake-harness-token';
export const WS = 'workspace-one';

export async function listen(t: TestContext, server: Server, cleanup = (fn: () => Promise<void>) => t.after(fn)) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert(address && typeof address !== 'string');
  const close = () => new Promise<void>((resolve) => {
    server.close(() => resolve());
    server.closeAllConnections();
  });
  cleanup(close);
  return { endpoint: `http://127.0.0.1:${address.port}`, close };
}

export async function roots(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), 'a8s-pi-test-'));
  const contentRoot = join(dir, 'agent');
  const sessionRoot = join(dir, 'state');
  await mkdir(contentRoot);
  t.after(() => rm(dir, { recursive: true, force: true }));
  return { dir, contentRoot, sessionRoot };
}

export async function materialize(contentRoot: string, name: string): Promise<Version> {
  const digest = `sha256:${sha256(name)}`;
  const sourcePath = join(contentRoot, 'versions', digest);
  await mkdir(join(sourcePath, 'skills', 'review'), { recursive: true });
  await mkdir(join(sourcePath, 'prompts'));
  await writeFile(join(sourcePath, 'AGENTS.md'), `Agent instructions ${name}`);
  await writeFile(join(sourcePath, 'skills', 'review', 'SKILL.md'), `---\nname: review\ndescription: Review code.\n---\nReview instructions ${name}`);
  await writeFile(join(sourcePath, 'prompts', 'hello.md'), `---\ndescription: Say hello.\n---\nPrompt body ${name}: $1`);
  return { id: name, digest, sourcePath };
}

export async function jsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk);
  return chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : {};
}

export function json(res: ServerResponse, value: unknown, status = 200) {
  res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(value));
}

export function deferred() {
  let release!: () => void;
  const promise = new Promise<void>((resolve) => { release = resolve; });
  return { promise, release };
}

export async function fakeBox(t: TestContext) {
  const calls: { path: string; body: Record<string, unknown>; headers: IncomingMessage['headers'] }[] = [];
  const files = new Map([['starter.txt', 'starter']]);
  const active = new Map<string, ServerResponse>();
  const executions = new Map<string, Record<string, unknown>>();
  const waiting = deferred();
  let rejectSync = false;
  let invalidSyncReceipt = false;
  const server = createServer((req, res) => {
    void (async () => {
      const path = req.url!;
      const body = await jsonBody(req);
      calls.push({ path, body, headers: req.headers });
      if (req.headers.authorization !== `Bearer ${BOX_TOKEN}`) return json(res, {}, 401);
      if (path === '/healthz') return json(res, { status: 'ok' });
      if (path === '/v1/versions/sync') {
        if (rejectSync) return json(res, {}, 503);
        if (invalidSyncReceipt) return json(res, {});
        const { id, digest } = body.version as Version;
        return json(res, { id, digest, status: 'available', path: `/agent/versions/${digest}` });
      }
      if (path === '/v1/execute') {
        const id = String(body.executionId);
        res.writeHead(200, { 'content-type': 'application/x-ndjson' });
        const msg = (type: string, rest: object = {}) => JSON.stringify({ type, executionId: id, ...rest }) + '\n';
        res.write(msg('accepted'));
        if (body.command === 'wait') {
          executions.set(id, { status: 'running' });
          active.set(id, res);
          waiting.release();
          return;
        }
        const data = 'fixture output: ñ\n';
        const contentBase64 = Buffer.from(data).toString('base64');
        const retained = { sequence: 2, stream: 'stdout', contentBase64 };
        if (body.command === 'unknown') return res.end(msg('completed', { status: 'outcome_unknown' }));
        executions.set(id, { executionId: id, status: 'completed', exitCode: 0, output: [retained] });
        if (body.command === 'disconnect') { setImmediate(() => res.destroy()); return; }
        const record = Buffer.from(msg('output', { ...retained, data }));
        const split = record.indexOf(Buffer.from('ñ')) + 1;
        res.write(record.subarray(0, split));
        res.write(record.subarray(split));
        return res.end(msg('completed', { status: 'completed', exitCode: 0 }));
      }
      const execution = /^\/v1\/executions\/([^/]+)(\/cancel)?$/.exec(path);
      if (execution) {
        const id = execution[1];
        if (!executions.has(id)) return json(res, {}, 404);
        if (execution[2]) {
          active.get(id)?.end();
          active.delete(id);
          executions.set(id, { status: 'cancelled', exitCode: null });
        }
        return json(res, executions.get(id));
      }
      const file = String(body.path);
      const current = files.get(file);
      switch (path) {
        case '/v1/files/mkdir': return json(res, {});
        case '/v1/files/write':
          if (body.expectedDigest && (current === undefined || `sha256:${sha256(current)}` !== body.expectedDigest)) return json(res, {}, 409);
          files.set(file, Buffer.from(String(body.contentBase64), 'base64').toString());
          if (file === 'uncertain.txt') return res.destroy();
          return json(res, {});
        case '/v1/files/access': return json(res, {}, current === undefined && !file.startsWith('/agent/versions/') ? 404 : 200);
        case '/v1/files/read': return json(res, { contentBase64: Buffer.from(current ?? 'skill payload').toString('base64') });
        case '/v1/files/stat': return json(res, { type: current !== undefined ? 'file' : 'directory' });
        case '/v1/files/list': return json(res, { entries: [{ name: 'src', type: 'directory' }, { name: 'starter.txt', type: 'file' }], truncated: false }, Number(body.limit) > 1000 ? 400 : 200);
        case '/v1/files/glob': return json(res, { paths: ['starter.txt'], truncated: false }, Number(body.limit) > 1000 ? 400 : 200);
        case '/v1/files/grep': return json(res, { matches: [{ path: 'starter.txt', line: 1, text: 'starter', after: ['next line'] }], truncated: false });
        default: return json(res, {}, 404);
      }
    })().catch(() => { if (!res.destroyed && !res.headersSent) json(res, {}, 500); });
  });
  return { ...await listen(t, server), calls, files, waiting: waiting.promise,
    setRejectSync: (reject: boolean) => { rejectSync = reject; },
    setInvalidSyncReceipt: () => { invalidSyncReceipt = true; },
  };
}
