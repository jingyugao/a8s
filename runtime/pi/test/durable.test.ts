import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { EventEmitter, once } from 'node:events';
import { copyFile, mkdir, readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { PassThrough, Writable } from 'node:stream';
import test, { type TestContext } from 'node:test';
import { fileURLToPath } from 'node:url';
import type { ToolDispatch } from '../src/box.ts';
import { runDurablePipe, type DurableOutputFrame } from '../src/durable.ts';
import { openManager, type SessionFactory } from '../src/pi-session.ts';
import { BOX_TOKEN, fakeBox, jsonBody, listen, materialize, roots, WS } from './fixture.ts';
import { scriptedModel, tool } from './pi-model.ts';

function worker(t: TestContext, sessionFactory: SessionFactory) {
  const input = new PassThrough();
  const frames: DurableOutputFrame[] = [];
  const events = new EventEmitter();
  const output = new Writable({
    write(chunk, _encoding, done) {
      const frame = JSON.parse(chunk.toString()) as DurableOutputFrame;
      frames.push(frame);
      if (frame.type === 'dispatch') events.emit('dispatch', frame.dispatch);
      done();
    },
  });
  const task = runDurablePipe(input, output, sessionFactory);
  t.after(() => { input.end(); return task; });
  return {
    frames, input,
    send: (frame: object) => input.write(JSON.stringify(frame) + '\n'),
    dispatch: async () => (await once(events, 'dispatch'))[0] as ToolDispatch,
    finish: async () => {
      await task;
      const frame = frames.at(-1);
      assert(frame?.type === 'result' && frames.filter((item) => item.type === 'result').length === 1);
      return frame;
    },
  };
}

async function environment(t: TestContext) {
  const dirs = await roots(t);
  const box = await fakeBox(t);
  const version = await materialize(dirs.contentRoot, 'v1');
  return {
    dirs, box, version,
    run: (runId: string, text: string) => ({
      workspaceId: WS, sessionId: 'session', runId, requestKey: runId, text, version,
      box: { endpoint: box.endpoint, token: BOX_TOKEN, boxId: 'box-one', epoch: 1 },
      contentRoot: dirs.contentRoot, stateDir: dirs.sessionRoot,
    }),
  };
}

test('two Pi workers retain the committed branch and Box state, and wait for every write permit', { timeout: 15_000 }, async (t) => {
  const { dirs, box, run } = await environment(t);
  const { sessionFactory, contexts } = await scriptedModel(t, (call) => {
    switch (call) {
      case 1: return tool('first-write', 'write', { path: 'notes/reply.txt', content: 'Box state from worker one' });
      case 2: return tool('first-command', 'bash', { command: 'fixture' });
      case 3: return 'first answer';
      case 4: return tool('second-read', 'read', { path: 'notes/reply.txt' });
      default: return 'second answer';
    }
  });
  const first = worker(t, sessionFactory);
  let next = first.dispatch();
  first.send({ type: 'run', input: run('first', 'first user request') });
  const permits = new Map<string, ToolDispatch>();
  for (const [kind, path] of [
    ['file.mkdir', '/v1/files/mkdir'], ['file.write', '/v1/files/write'], ['execute', '/v1/execute'],
  ]) {
    const dispatch = await next;
    assert.equal(dispatch.kind, kind);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert(!box.calls.some((call) => call.path === path), path);
    permits.set(kind, dispatch);
    if (kind !== 'execute') next = first.dispatch();
    first.send({ type: 'dispatch_ack', id: dispatch.id, ok: true });
  }
  const completed = await first.finish();
  assert.equal(completed.status, 'completed');
  assert.equal(completed.quiescent, true);
  assert.equal(box.calls.find((call) => call.path === '/v1/execute')?.body.executionId, permits.get('execute')?.id);
  assert.notEqual(permits.get('file.write')?.id, permits.get('file.mkdir')?.id);
  const publicEvents = first.frames.flatMap((frame) => frame.type === 'event' ? [frame.event] : []);
  const assistant = publicEvents.find((event) => event.type === 'message.completed' && event.payload.text === 'first answer');
  const delta = publicEvents.find((event) => event.type === 'message.delta' && event.payload.text === 'first answer');
  assert(assistant?.payload.messageId && assistant.payload.messageId === delta?.payload.messageId);
  assert(!publicEvents.some(({ payload, type }) => payload.role === 'user' || type.startsWith('run.') || type === 'tool.execution_submitted'));

  const sessionDir = join(dirs.sessionRoot, 'sessions');
  const manager = openManager(sessionDir, 'session');
  assert.equal(manager.getLeafId(), completed.leafId);
  const firstUser = manager.getEntries().find((entry) => entry.type === 'message' && entry.message.role === 'user');
  const kept = manager.getEntries().find((entry) => entry.type === 'message' && entry.message.role === 'assistant');
  assert(firstUser && kept);
  const committedLeaf = manager.appendCompaction('summary committed by worker one', kept.id, 120);
  manager.branch(firstUser.id);
  manager.appendMessage({ role: 'user', content: 'hidden from the active branch', timestamp: Date.now() });

  const secondDirs = await roots(t);
  const secondVersion = await materialize(secondDirs.contentRoot, 'v1');
  const secondSessionDir = join(secondDirs.sessionRoot, 'sessions');
  await mkdir(secondSessionDir, { recursive: true });
  await copyFile(join(sessionDir, 'session.jsonl'), join(secondSessionDir, 'session.jsonl'));
  const second = worker(t, sessionFactory);
  const recoveryNote = 'The previous command result is unknown. Inspect the workspace before trying again.';
  second.send({
    type: 'run',
    input: {
      ...run('second', 'continue'), version: secondVersion, contentRoot: secondDirs.contentRoot,
      stateDir: secondDirs.sessionRoot, restoreLeaf: committedLeaf, recoveryNote,
    },
  });
  assert.equal((await second.finish()).status, 'completed');
  const restored = JSON.stringify(contexts[3]);
  assert(restored.includes('summary committed by worker one'));
  assert(restored.includes('first answer'));
  assert(restored.includes('first-write') && restored.includes('first-command'));
  assert(!restored.includes('hidden from the active branch'));
  assert(restored.includes(recoveryNote));
  assert(JSON.stringify(contexts[4]).includes('Box state from worker one'));
  assert(!JSON.stringify(second.frames).includes(recoveryNote));
  assert(!(await readFile(join(secondSessionDir, 'session.jsonl'), 'utf8')).includes(recoveryNote));
});

test('a denied permit or a disconnected parent closes the dispatch gate', { timeout: 10_000 }, async (t) => {
  for (const abort of ['denied', 'eof'] as const) {
    await t.test(abort, async (t) => {
      const { box, run } = await environment(t);
      const { sessionFactory } = await scriptedModel(t, (call) => call === 1 ?
        tool('blocked-command', 'bash', { command: 'wait' }) : 'done');
      const attempt = worker(t, sessionFactory);
      const pending = attempt.dispatch();
      attempt.send({ type: 'run', input: run('run', 'try tool') });
      const { id } = await pending;
      if (abort === 'denied') attempt.send({ type: 'dispatch_ack', id, ok: false });
      else attempt.input.end();
      assert.deepEqual(await attempt.finish(), {
        type: 'result', status: 'cancelled', code: 'CANCEL_REQUESTED', quiescent: true,
      });
      assert(!box.calls.some((call) => call.path === '/v1/execute'));
    });
  }
});

test('a dispatched write without a receipt keeps the workspace unconfirmed', { timeout: 10_000 }, async (t) => {
  const { box, run } = await environment(t);
  const { sessionFactory } = await scriptedModel(t, (call) => call === 1 ?
    tool('uncertain-write', 'write', { path: 'uncertain.txt', content: 'already written' }) : 'done');
  const attempt = worker(t, sessionFactory);
  let pending = attempt.dispatch();
  attempt.send({ type: 'run', input: run('run', 'try tool') });
  const mkdir = await pending;
  pending = attempt.dispatch();
  attempt.send({ type: 'dispatch_ack', id: mkdir.id, ok: true });
  const write = await pending;
  attempt.send({ type: 'dispatch_ack', id: write.id, ok: true });
  const result = await attempt.finish();
  assert.equal(result.status, 'outcome_unknown');
  assert.equal(result.quiescent, false);
  assert.equal(box.files.get('uncertain.txt'), 'already written');
  assert(attempt.frames.some((frame) => frame.type === 'event' && frame.event.type === 'tool.outcome_unknown'));
});

test('durable Pi rejects MCP declarations before creating a session', { timeout: 10_000 }, async (t) => {
  const { run, version } = await environment(t);
  await writeFile(join(version.sourcePath, 'mcp.json'), JSON.stringify({ mcpServers: {} }));
  const attempt = worker(t, async () => assert.fail('MCP package should not initialize Pi'));
  attempt.send({ type: 'run', input: run('run', 'try tool') });
  assert.deepEqual(await attempt.finish(), {
    type: 'result', status: 'failed', code: 'MCP_UNSUPPORTED', quiescent: true,
  });
});

test('the subprocess flushes its result and exits with its input still open', { timeout: 15_000 }, async (t) => {
  const { dirs, run } = await environment(t);
  const apiKey = 'fixture-local-model-token';
  const model = await listen(t, createServer(async (request, response) => {
    const input = await jsonBody(request);
    const chunk = { id: 'fixture-response', object: 'chat.completion.chunk', model: input.model, created: 1 };
    const data = (value: object) => `data: ${JSON.stringify(value)}\n\n`;
    response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.end(
      data({ ...chunk, choices: [{ index: 0, delta: { content: `fixture answer ${apiKey}` }, finish_reason: null }] }) +
      data({ ...chunk, choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] }) +
      'data: [DONE]\n\n',
    );
  }));
  const modelPath = join(dirs.dir, 'models.json');
  await writeFile(modelPath, JSON.stringify({ providers: { fixture: {
    baseUrl: model.endpoint + '/v1', api: 'openai-completions', apiKey: '$A8S_MODEL_API_KEY',
    models: [{ id: 'fixture-text', name: 'Fixture', reasoning: false, input: ['text'],
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 10_000, maxTokens: 1000 }],
  } } }));
  const entry = fileURLToPath(new URL('../src/durable-main.ts', import.meta.url));
  const child = spawn(process.execPath, ['--experimental-strip-types', entry], {
    env: {
      HOME: dirs.dir, TMPDIR: dirs.dir, PATH: process.env.PATH, A8S_MODELS_PATH: modelPath,
      A8S_MODEL_PROVIDER: 'fixture', A8S_MODEL_ID: 'fixture-text', A8S_MODEL_API_KEY: apiKey,
    },
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  t.after(() => { child.kill(); });
  const closed = once(child, 'close');
  child.stdin.write(JSON.stringify({ type: 'run', input: run('run', 'say hello') }) + '\n');
  const output: string[] = [];
  for await (const line of createInterface({ input: child.stdout })) output.push(line);
  const [code, signal] = await closed;
  assert.equal(code, 0);
  assert.equal(signal, null);
  assert(!output.join('\n').includes(apiKey));
  const frames = output.map((line) => JSON.parse(line) as DurableOutputFrame);
  const result = frames.at(-1);
  assert(result?.type === 'result' && result.status === 'completed' && result.quiescent && result.leafId);
  assert.equal(openManager(join(dirs.sessionRoot, 'sessions'), 'session').getLeafId(), result.leafId);
  assert(frames.some((frame) => frame.type === 'event' && frame.event.type === 'message.completed' &&
    frame.event.payload.text === 'fixture answer [redacted]'));
});
