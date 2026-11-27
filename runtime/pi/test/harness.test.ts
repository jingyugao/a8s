import assert from 'node:assert/strict';
import { appendFile, readFile, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test, { type TestContext } from 'node:test';
import { type AgentSessionEvent } from '@earendil-works/pi-coding-agent';
import { Harness } from '../src/harness.ts';
import { createHarnessServer } from '../src/http.ts';
import { Journal } from '../src/journal.ts';
import { offlineModelRuntime, openManager, piSessionFactory, type SessionFactory } from '../src/pi-session.ts';
import { sha256, type Event, type Run, type Version } from '../src/protocol.ts';
import { BOX_TOKEN, deferred, fakeBox, HARNESS_TOKEN, listen, materialize, roots, WS } from './fixture.ts';

const usage = { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } };

async function fixture(t: TestContext, factory: SessionFactory) {
  const dirs = await roots(t);
  const box = await fakeBox(t);
  const harness = new Harness({ ...dirs, sessionFactory: factory });
  const srv = await listen(t, createHarnessServer(harness, HARNESS_TOKEN));
  const request = (path: string, data?: unknown, method = data === undefined ? 'GET' : 'POST', token = HARNESS_TOKEN) => fetch(srv.endpoint + path, {
    method, headers: { authorization: `Bearer ${token}`, ...(data === undefined ? {} : { 'content-type': 'application/json' }) },
    body: data === undefined ? undefined : JSON.stringify(data),
  });
  const prepareInput = { workspaceId: WS, box: { token: BOX_TOKEN, endpoint: box.endpoint }, contentRoot: dirs.contentRoot, sessionRoot: dirs.sessionRoot };
  const sync = (version: Version) => request('/v1/versions/sync', { workspaceId: WS, version });
  const create = (sessionId: string, agentVersion: Version) => request('/v1/sessions', { workspaceId: WS, sessionId, agentVersion });
  const start = (runId: string, text: string, sessionId = 's1', requestKey = runId) => request('/v1/runs', { workspaceId: WS, runId, sessionId, requestKey, text });
  return { ...dirs, ...srv, harness, box, request, prepareInput, sync, create, start };
}

async function response<T = Record<string, unknown>>(request: Promise<Response>, status: number): Promise<T> {
  const res = await request;
  const json = await res.json();
  assert.equal(res.status, status, JSON.stringify(json));
  return json as T;
}

async function until(fn: () => boolean, timeout = 3000) {
  const end = Date.now() + timeout;
  while (!fn() && Date.now() < end) await delay(10);
  assert(fn(), 'did not reach expected state');
}

test('HTTP identity, bounded paths/body, and immutable materialized versions', async (t) => {
  const runtime = await offlineModelRuntime();
  const f = await fixture(t, piSessionFactory(async () => ({ modelRuntime: runtime })));
  const good = await materialize(f.contentRoot, 'v1');
  const next = await materialize(f.contentRoot, 'v2');
  await response(f.request('/healthz', undefined, 'GET', 'no-auth'), 200);
  await response(f.request('/v1/runs/something', undefined, 'GET', 'wrong'), 401);
  await response(f.request('/v1/runs/test%2fescape'), 400);
  await response(f.request(`/v1/runs/${'x'.repeat(2100)}`), 414);
  await response(f.request('/v1/runs', { text: 'x'.repeat(270_000) }), 413);
  await response(f.request('/v1/workspaces/prepare', { ...f.prepareInput, sessionRoot: '/tmp/other' }), 400);
  await response(f.request('/v1/workspaces/prepare', f.prepareInput), 200);
  await response(f.request('/v1/workspaces/prepare', { ...f.prepareInput, workspaceId: 'other' }), 409);
  await response(f.request('/v1/workspaces/prepare', { ...f.prepareInput, box: { ...f.prepareInput.box, token: 'changed' } }), 409);
  await response(f.request('/v1/events?workspaceId=other'), 404);
  await response(f.sync({ ...good, sourcePath: `/tmp/versions/${good.digest}` }), 400);
  const linked = { ...next, digest: sha256('link'), sourcePath: join(f.contentRoot, 'versions', sha256('link')) };
  await symlink(next.sourcePath, linked.sourcePath);
  await response(f.sync(linked), 400);
  const asset = join(next.sourcePath, 'skills', 'review', 'unsafe-link');
  await symlink(good.sourcePath, asset);
  await response(f.sync(next), 400);
  const stdio = await materialize(f.contentRoot, 'stdio');
  await writeFile(join(stdio.sourcePath, 'mcp.json'), JSON.stringify({ mcpServers: { 'no-local': { command: 'unused', execution: 'box' } } }));
  await response(f.sync(stdio), 400);
  const httpMcp = await materialize(f.contentRoot, 'http');
  await writeFile(join(httpMcp.sourcePath, 'mcp.json'), JSON.stringify({ mcpServers: { unapproved: { url: f.box.endpoint } } }));
  await response(f.sync(httpMcp), 400);
  await response(f.sync(good), 200);
  await response(f.sync({ ...next, id: good.id }), 409);
  await response(f.create('../escape', good), 400);
  await response(f.create('s1', good), 200);
  // A successful HTTP status alone must not publish a version.
  const unacknowledged = await materialize(f.contentRoot, 'unacknowledged');
  f.box.setInvalidSyncReceipt();
  await response(f.sync(unacknowledged), 502);
  assert(!f.harness.events(WS, 0, 100).events.some((e) => e.agentVersionId === unacknowledged.id));
  const accepted = await response<Run>(f.start('no-model', 'prompt'), 202);
  assert.equal(accepted.status, 'accepted');
  assert.equal(accepted.agentVersionId, good.id);
  await until(() => f.harness.get('no-model').status === 'failed');
  assert.equal(f.harness.get('no-model').outcome?.code, 'PROMPT_OR_SESSION_FAILED');
  await response(f.request('/v1/workspaces/drain', { workspaceId: WS }), 200);
  const log = await readFile(join(f.sessionRoot, 'harness.jsonl'), 'utf8');
  assert(!log.includes(BOX_TOKEN) && !log.includes(HARNESS_TOKEN));
});

test('asynchronous start, request keys, per-session exclusion, idle activation and drain', async (t) => {
  const endOfAgent = deferred();
  const settle = deferred();
  const preflight = deferred();
  const waitingPreflight = deferred();
  const nestedSettling = deferred();
  const finishNested = deferred();
  const reloaded: string[] = [];
  const pinned: string[] = [];
  let aborts = 0;
  const factory: SessionFactory = async ({ manager, version, scopeFor }) => {
    let idle = true;
    let notify: ((e: AgentSessionEvent) => void) | undefined;
    let cancelled = false;
    let current = version.id;
    return {
      get isIdle() { return idle; },
      subscribe(listener) { notify = listener; return () => { notify = undefined; }; },
      async reload(version) { assert(idle); current = version.id; reloaded.push(`${manager.getSessionId()}:${current}`); },
      async prompt(text, started) {
        cancelled = false;
        if (text === 'preflight') { waitingPreflight.release(); await preflight.promise; }
        else {
          const scoped = scopeFor('fake-tool').version.id;
          assert.equal(scoped, current);
          pinned.push(`${text}:${scoped}`);
        }
        idle = false;
        started();
        notify?.({ type: 'agent_end', messages: [], willRetry: false });
        if (text === 'hold') { endOfAgent.release(); await settle.promise; }
        if (text === 'nested') {
          const nested = { toolCallId: 'call/1', parentToolCallId: 'call', toolName: 'write' };
          notify?.({ ...nested, type: 'tool_execution_start', args: {} });
          const scope = scopeFor(nested.toolCallId);
          void finishNested.promise.then(() => {
            scope.unknown();
            notify?.({ ...nested, type: 'tool_execution_end', result: {}, isError: true });
          });
        }
        manager.appendMessage({ role: 'user', content: text, timestamp: Date.now() });
        const message = { role: 'assistant', content: [{ type: 'text', text: 'ok' }], provider: 'fixture', model: 'fixture', api: 'fixture',
          usage, stopReason: cancelled ? 'aborted' : 'stop', timestamp: Date.now() } as const;
        notify?.({ type: 'message_end', message: { ...message, content: [...message.content] } });
        idle = true;
        notify?.({ type: 'agent_settled', aborted: cancelled });
        if (text === 'nested') nestedSettling.release();
      },
      async abort() { ++aborts; cancelled = true; },
      async waitForIdle() { assert(idle); },
      refreshContext() {},
      async close() { assert(idle); },
    };
  };
  const f = await fixture(t, factory);
  const old = await materialize(f.contentRoot, 'old');
  const next = await materialize(f.contentRoot, 'next');
  await response(f.request('/v1/workspaces/prepare', f.prepareInput), 200);
  await response(f.sync(old), 200);
  await response(f.create('s1', old), 200);
  await response(f.create('s2', old), 200);
  const first = await response<Run>(f.start('r1', 'hold', 's1', 'key'), 202);
  assert.equal(first.agentVersionId, 'old');
  await endOfAgent.promise;
  assert.equal(f.harness.get('r1').status, 'running');
  const replay = await response<Run>(f.start('fresh-id', 'hold', 's1', 'key'), 200);
  assert.equal(replay.runId, 'r1');
  await response(f.start('fresh-id', 'changed', 's1', 'key'), 409);
  await response(f.start('r2', 'sequential'), 409);
  f.box.setRejectSync(true);
  await response(f.sync(next), 502);
  assert.equal((await response<Run>(f.start('r-independent', 'independent', 's2'), 202)).agentVersionId, 'old');
  await until(() => f.harness.get('r-independent').status === 'completed');
  f.box.setRejectSync(false);
  await response(f.sync(next), 200);
  await until(() => reloaded.includes('s2:next'));
  assert(!reloaded.includes('s1:next'));
  assert.equal(f.harness.get('r1').status, 'running');
  settle.release();
  await until(() => f.harness.get('r1').status === 'completed' && reloaded.includes('s1:next'));
  assert.equal((await response<Run>(f.start('r2', 'sequential'), 202)).agentVersionId, 'next');
  await until(() => f.harness.get('r2').status === 'completed');
  assert.deepEqual(pinned, ['hold:old', 'independent:old', 'sequential:next']);
  await response(f.create('s1', old), 200);
  await response(f.create('s1', next), 409);
  await response(f.start('r-nested', 'nested', 's2'), 202);
  await nestedSettling.promise;
  assert.equal(f.harness.get('r-nested').status, 'running', 'Pi settled, but a nested tool is still finishing');
  await response(f.start('r-blocked', 'sequential', 's2'), 409);
  finishNested.release();
  await until(() => f.harness.get('r-nested').status === 'outcome_unknown');
  await response(f.start('r3', 'preflight'), 202);
  await waitingPreflight.promise;
  const drain = f.request('/v1/workspaces/drain', { workspaceId: WS });
  await until(() => f.harness.health().status === 'draining');
  await response(f.start('closed', 'not admitted', 's2'), 503);
  await response(f.request('/v1/runs/r3/cancel', undefined, 'POST'), 202);
  assert.equal(aborts, 0, 'idle abort during preflight cannot cancel the future Pi prompt');
  preflight.release();
  await response(drain, 503); // The unconfirmed nested tool prevents a quiescence acknowledgement.
  assert.equal(aborts, 1);
  assert.equal(f.harness.get('r3').status, 'cancelled');

  const all = await response<{ events: Event[]; nextAfter: number }>(f.request(`/v1/events?workspaceId=${WS}`), 200);
  const page = await response<{ events: Event[]; nextAfter: number; hasMore: boolean }>(f.request(`/v1/events?workspaceId=${WS}&after=1&limit=2`), 200);
  assert.deepEqual(page.events, all.events.slice(1, 3));
  assert.equal(page.nextAfter, 3);
  assert.equal(page.hasMore, true);
  assert.equal(all.events.filter((e) => e.runId === 'r1' && e.type === 'run.completed').length, 1);
  assert.deepEqual(all.events.filter((e) => e.type === 'agent.version_activated').map((e) => e.agentVersionId), ['old', 'next']);

  const restarted = new Harness({ ...f, sessionFactory: async () => assert.fail('No replay on prepare') });
  await restarted.prepare(f.prepareInput);
  assert.deepEqual(restarted.events(WS, 0, 100).events, all.events);
  assert.equal(restarted.start({ workspaceId: WS, sessionId: 's1', runId: 'retried', requestKey: 'key', text: 'hold' }).runId, 'r1');
  assert.equal(openManager(join(f.sessionRoot, 'sessions'), 's1').buildSessionContext().messages.length, 2);
  await restarted.shutdown();
});

test('restart abandons uncertain tool context, truncates a torn journal tail and does not resend', async (t) => {
  const f = await fixture(t, async () => assert.fail('No Pi invocation during recovery'));
  const version = await materialize(f.contentRoot, 'v1');
  await response(f.request('/v1/workspaces/prepare', f.prepareInput), 200);
  await f.harness.shutdown();
  const path = join(f.sessionRoot, 'harness.jsonl');
  const journal = new Journal(path, WS);
  journal.append({ kind: 'session', sessionId: 's1', version });
  const manager = openManager(join(f.sessionRoot, 'sessions'), 's1');
  const leaf = manager.appendMessage({ role: 'user', content: 'safe boundary', timestamp: Date.now() });
  const run = { workspaceId: WS, sessionId: 's1', runId: 'crashed', requestKey: 'crashed', agentVersionId: version.id, createdAt: new Date().toISOString(), status: 'running' } as const;
  const scope = { workspaceId: WS, sessionId: 's1', runId: run.runId };
  journal.append({ kind: 'run', state: { run, leaf, fingerprint: sha256('crash input') }, event: journal.event(scope, 'run.started') });
  manager.appendMessage({ role: 'assistant', content: [{ type: 'toolCall', id: 'call1', name: 'bash', arguments: { command: 'fake' } }],
    api: 'fixture', provider: 'fixture', model: 'fixture', usage, stopReason: 'toolUse', timestamp: Date.now() });
  journal.append({ kind: 'event', event: journal.event(scope, 'tool.started', { toolCallId: 'call1' }) });
  const priorCursor = journal.events.length;
  await appendFile(path, '{"kind":"event","to');

  const restarted = new Harness({ ...f, sessionFactory: async () => assert.fail('No replay') });
  await restarted.prepare(f.prepareInput);
  assert.equal(restarted.get('crashed').status, 'outcome_unknown');
  assert.deepEqual(restarted.events(WS, priorCursor, 10).events.map((e) => [e.id, e.type]), [[priorCursor + 1, 'run.outcome_unknown']]);
  assert.equal(restarted.start({ ...run, text: 'crash input' }).runId, 'crashed');
  assert.equal(f.box.calls.filter((c) => c.path === '/v1/execute').length, 0);
  const restored = openManager(join(f.sessionRoot, 'sessions'), 's1');
  assert.deepEqual(restored.buildSessionContext().messages.map((m) => m.role), ['user']);
  assert(restored.getEntries().some((e) => e.type === 'message' && e.message.role === 'assistant'), 'abandoned branch retained');
  await restarted.shutdown();
});
