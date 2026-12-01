import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, mkdir, readFile, readdir, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Harness } from '../src/harness.ts';
import { createHarnessServer } from '../src/http.ts';
import { active, type Event, type Run, type Version } from '../src/protocol.ts';
import { logicalVersionRoot } from '../src/resources.ts';
import { listen, WS } from './fixture.ts';
import { localVersion, startLocalBox, within } from './local-box.ts';
import { scriptedModel, tool } from './pi-model.ts';

const sessionId = 'local-session';

// Poll observations only. HTTP errors and unexpected terminal states fail immediately.
async function observe<T>(read: () => Promise<T | undefined>, description: string): Promise<T> {
  const deadline = performance.now() + 5000;
  do {
    const value = await read();
    if (value !== undefined) return value;
    await delay(25);
  } while (performance.now() < deadline);
  throw new Error(`Timed out waiting for ${description}`);
}

function request(endpoint: string, token: string) {
  return async <T>(route: string, status: number, body?: object): Promise<T> => {
    const response = await fetch(endpoint + route, {
      method: body === undefined ? 'GET' : 'POST', redirect: 'error', signal: AbortSignal.timeout(5000),
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (response.status !== status) {
      await response.body?.cancel();
      assert.equal(response.status, status, `${route}: expected HTTP ${status}, got ${response.status}`);
    }
    return await response.json() as T;
  };
}

interface Execution {
  executionId: string;
  status: string;
  exitCode?: number;
  truncated: boolean;
  output: { stream: string; contentBase64: string }[];
}
const output = (execution: Execution) => execution.output.map((chunk) => Buffer.from(chunk.contentBase64, 'base64').toString()).join('');

test('real Go Box + Pi SDK: remote Workspace tools, execution receipts, cancellation and hot update', { timeout: 180_000 }, async (t) => {
  assert.equal(process.platform, 'linux', 'pnpm test:local requires Linux');
  const dir = await mkdtemp(join(await realpath(tmpdir()), 'a8s-pi-local-'));
  const cleanups: (() => Promise<void>)[] = [() => rm(dir, { recursive: true, force: true })];
  const cleanup = (fn: () => Promise<void>): void => { cleanups.push(fn); };
  t.after(async () => {
    const errors = [];
    for (const fn of cleanups.reverse()) {
      try { await fn(); } catch (error) { errors.push(error); }
    }
    if (errors.length) throw new AggregateError(errors, 'Local E2E cleanup failed');
  });
  const box = await startLocalBox(dir, WS, cleanup);
  const boxRPC = request(box.endpoint, box.token);
  const contentRoot = join(dir, 'harness-content');
  const sessionRoot = join(dir, 'harness-state');
  const harnessWorkspace = join(dir, 'harness-workspace');
  await mkdir(harnessWorkspace);
  // Same path, different bytes: local tool fallback would read the decoy or touch this tree.
  const decoy = 'harness-only decoy\n';
  await writeFile(join(harnessWorkspace, 'starter.txt'), decoy);
  await writeFile(join(box.workRoot, 'starter.txt'), 'box-only seed\n');
  const old = await localVersion('v1', [contentRoot, box.contentRoot], cleanup);
  const next = await localVersion('v2', [contentRoot], cleanup);
  const skillPath = (version: Version) => `${logicalVersionRoot(version)}/skills/review/SKILL.md`;

  const answer = 'local fixture answer';
  const steps = [
    tool('box-read', 'read', { path: 'starter.txt' }),
    tool('box-write', 'write', { path: 'src/sample.txt', content: 'before\nhello\nafter\n' }),
    tool('box-edit', 'edit', { path: '/workspace/src/sample.txt', edits: [{ oldText: 'hello', newText: 'edited needle' }] }),
    tool('box-find', 'find', { pattern: './**/*.txt' }),
    tool('box-ls', 'ls', { path: '/workspace' }),
    tool('box-grep', 'grep', { pattern: 'EDITED NEEDLE', path: 'src', glob: '*.txt', literal: true, ignoreCase: true, context: 1 }),
    tool('box-bash', 'bash', { command: `test ! -v A8S_BOX_TOKEN && grep -q 'edited needle' src/sample.txt || exit 3
printf 'run-once\\n' >> shell.txt
printf 'stream ready: ñ\\n'
while [[ ! -f release ]]; do sleep 0.05; done
printf 'stream finished\\n'`, timeout: 20 }),
    tool('box-skill-v1', 'read', { path: skillPath(old) }),
    answer,
  ];
  const updateSteps = [tool('box-skill-v2', 'read', { path: skillPath(next) }), answer];
  const script = [...steps, ...updateSteps, tool('box-cancel', 'bash', { command: `printf 'cancel ready\\n'; sleep 20`, timeout: 20 })];
  const { contexts, sessionFactory } = await scriptedModel(t, (call) => {
    assert(call <= script.length, `Unexpected model call ${call}`);
    return script[call - 1];
  });

  const harness = new Harness({ contentRoot, sessionRoot, sessionFactory });
  let currentRun: string | undefined;
  cleanup(async () => {
    try {
      if (currentRun && active(harness.get(currentRun).status)) harness.cancel(currentRun);
    } finally {
      await within(harness.shutdown(), 8000, 'Harness did not drain during cleanup');
    }
  });
  const token = randomBytes(24).toString('hex');
  const server = await listen(t, createHarnessServer(harness, token), cleanup);
  const rpc = request(server.endpoint, token);
  const sync = (version: Version, status = 200) => rpc('/v1/versions/sync', status, { workspaceId: WS, version });
  const get = (id: string) => rpc<Run>(`/v1/runs/${id}`, 200);
  const quiescent = async () => (await rpc<{ quiescent: boolean }>(`/v1/workspaces/box-quiescence?workspaceId=${WS}`, 200)).quiescent;
  const start = async (runId: string, text: string, version: Version) => {
    const run = await rpc<Run>('/v1/runs', 202, { workspaceId: WS, sessionId, runId, requestKey: runId, text });
    currentRun = runId;
    assert.equal(run.status, 'accepted');
    assert.equal(run.agentVersionId, version.id);
  };
  const events = async () => (await rpc<{ events: Event[] }>(`/v1/events?workspaceId=${WS}&limit=500`, 200)).events;
  const waitRun = (id: string) => observe(async () => {
    const run = await get(id);
    if (!active(run.status)) return run;
  }, `terminal Run ${id}`);
  const lookup = (id: string) => boxRPC<Execution>(`/v1/executions/${id}`, 200);
  const runningBash = (runId: string, marker: string) => observe(async () => {
    const list = (await events()).filter((event) => event.runId === runId);
    const submitted = list.find((event) => event.type === 'tool.execution_submitted');
    const streaming = list.some((event) => event.type === 'tool.output' && String(event.payload.text).includes(marker));
    if (submitted && streaming) {
      const id = submitted.payload.executionId;
      assert(typeof id === 'string' && /^a8s-pi-v1-\d{13}-[a-f0-9-]{36}$/.test(id), 'Bash submission must include its time-scoped execution ID');
      const execution = await lookup(id);
      assert.equal(execution.executionId, id);
      assert.equal(execution.status, 'running');
      assert(output(execution).includes(marker));
      return id;
    }
    const run = await get(runId);
    assert(active(run.status), `Run ${runId} became ${run.status} before streaming ${marker}`);
  }, `streamed output from Run ${runId}`);

  const previousCwd = process.cwd();
  process.chdir(harnessWorkspace);
  cleanup(async () => { process.chdir(previousCwd); });
  try {
    assert.deepEqual(await rpc('/v1/workspaces/prepare', 200, {
      workspaceId: WS, box: { endpoint: box.endpoint, token: box.token, contentRoot: box.contentRoot }, contentRoot, sessionRoot,
    }), { workspaceId: WS, status: 'ready' });
    const unavailable = await boxRPC<{ error: { code: string } }>('/v1/files/read', 404, { path: skillPath(old) });
    assert.equal(unavailable.error.code, 'version_not_found'); // not visible until real Box sync
    assert.deepEqual(await sync(old), { workspaceId: WS, agentVersionId: old.id, status: 'available' });
    await rpc('/v1/sessions', 200, { workspaceId: WS, sessionId, agentVersion: old });
    await start('run-tools', 'Run the local tool script', old);
    const bashId = await runningBash('run-tools', 'stream ready: ñ');
    assert.equal(await quiescent(), false);

    // Only the Harness side has v2 so far; the real Box must not acknowledge it.
    assert.deepEqual(await sync(next, 502), { error: { code: 'BOX_UNAVAILABLE', message: 'Box request failed (HTTP 422)' } });
    assert(!(await events()).some((e) => e.type === 'agent.version_activated' && e.agentVersionId === next.id));
    const boxNext = await localVersion(next.id, [box.contentRoot], cleanup);
    assert.equal(boxNext.digest, next.digest);
    assert.deepEqual(await sync(next), { workspaceId: WS, agentVersionId: next.id, status: 'available' });
    assert.equal((await get('run-tools')).agentVersionId, old.id);
    assert.equal((await get('run-tools')).status, 'running');
    await writeFile(join(box.workRoot, 'release'), '');
    const toolRun = await waitRun('run-tools');
    assert.equal(toolRun.status, 'completed');
    assert.equal(toolRun.agentVersionId, old.id);
    assert.match(JSON.stringify(contexts[steps.length - 1]), /Fixture instructions v1/);
    const completed = await lookup(bashId);
    assert.equal(completed.status, 'completed');
    assert.equal(completed.exitCode, 0);
    assert.equal(completed.truncated, false);
    assert.equal(output(completed), 'stream ready: ñ\nstream finished\n');

    await start('run-updated', '/skill:review updated input', next);
    assert.equal((await waitRun('run-updated')).status, 'completed');
    assert.equal(contexts.length, steps.length + updateSteps.length, 'expected tool calls and two final answers');
    const updatedContext = JSON.stringify(contexts[steps.length]);
    assert.match(updatedContext, /Fixture instructions v2/);
    assert.match(updatedContext, /Fixture skill v2/);
    assert(updatedContext.includes(skillPath(next)));
    assert(updatedContext.includes('Run the local tool script'), 'same Pi session should retain prior input');
    assert(!updatedContext.includes(next.sourcePath), 'model should receive logical Skill paths');
    const results = new Map(contexts.at(-1)!.messages.flatMap((message) => message.role === 'toolResult'
      ? [[message.toolCallId, message] as const] : []));
    for (const [id, expected] of [
      ['box-read', 'box-only seed'], ['box-write', 'src/sample.txt'], ['box-edit', 'src/sample.txt'],
      ['box-find', 'src/sample.txt'], ['box-ls', 'src/'],
      ['box-grep', 'sample.txt-1-before\nsample.txt:2:edited needle\nsample.txt-3-after'],
      ['box-bash', 'stream finished'], ['box-skill-v1', 'Fixture skill v1'], ['box-skill-v2', 'Fixture skill v2'],
    ]) {
      const result = results.get(id);
      assert(result && !result.isError, `Pi tool ${id} did not succeed`);
      assert(result.content.some((part) => part.type === 'text' && part.text.includes(expected)), `Pi tool ${id} missing expected result`);
    }

    await start('run-cancel', 'Cancel the running Box command', next);
    const cancelId = await runningBash('run-cancel', 'cancel ready');
    assert.notEqual(cancelId, bashId);
    assert.equal((await rpc<{ cancelRequested: boolean }>('/v1/runs/run-cancel/cancel', 202, {})).cancelRequested, true);
    assert.equal((await waitRun('run-cancel')).status, 'cancelled');
    assert.equal((await lookup(cancelId)).status, 'cancelled');
    assert.equal((await lookup(bashId)).status, 'completed');
    const logged = await events();
    assert.deepEqual(logged.filter((e) => e.type === 'tool.execution_submitted').map((e) => e.payload.executionId), [bashId, cancelId]);
    assert(!logged.some((e) => e.type === 'tool.outcome_unknown'));
    assert.deepEqual(logged.filter((e) => e.type === 'agent.version_activated').map((e) => e.agentVersionId), [old.id, next.id]);
    assert.equal(await readFile(join(box.workRoot, 'src/sample.txt'), 'utf8'), 'before\nedited needle\nafter\n');
    assert.equal(await readFile(join(box.workRoot, 'shell.txt'), 'utf8'), 'run-once\n');
    assert.deepEqual(await readdir(harnessWorkspace), ['starter.txt']);
    assert.equal(await readFile(join(harnessWorkspace, 'starter.txt'), 'utf8'), decoy);
    await observe(async () => await quiescent() ? true : undefined, 'Harness quiescence after cancellation');
    assert.deepEqual(await rpc('/v1/workspaces/drain', 200, { workspaceId: WS }), { workspaceId: WS, status: 'drained' });
    assert.equal(await quiescent(), false);
  } catch (error) {
    t.diagnostic(`local Box: ${box.diagnostic()}`);
    if (currentRun) {
      const run = harness.get(currentRun);
      const tools = harness.events(WS, 0, 500).events.filter((e) => e.runId === currentRun && e.type.startsWith('tool.'));
      t.diagnostic(`Run ${currentRun} (${run.status}): ${JSON.stringify(tools.filter((e) => e.type !== 'tool.output').map((e) => [e.type, e.payload])).slice(0, 2048)}`);
    }
    throw error;
  }
});
