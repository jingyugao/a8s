import assert from 'node:assert/strict';
import test from 'node:test';
import type { ExtensionToolContext } from '@earendil-works/pi-coding-agent';
import { HttpBoxClient, type ToolScope } from '../src/box.ts';
import { sha256 } from '../src/protocol.ts';
import { createRemoteTools, WORKSPACE_CWD } from '../src/remote-tools.ts';
import { BOX_TOKEN, fakeBox, materialize, roots, WS } from './fixture.ts';

test('all seven Pi tools use Box; edit CAS, path checks and scoped requests', async (t) => {
  const box = await fakeBox(t);
  const { contentRoot } = await roots(t);
  const version = await materialize(contentRoot, 'v1');
  const client = new HttpBoxClient({ workspaceId: WS, endpoint: box.endpoint, token: BOX_TOKEN, boxId: 'box-1', epoch: 7 });
  let unknown = 0;
  const tools = createRemoteTools(client, (id) => ({ runId: 'r1', sessionId: 's1', version, toolCallId: id, unknown: () => { unknown++; } }));
  const ctx = { cwd: WORKSPACE_CWD } as ExtensionToolContext;
  const call = async (name: string, args: object, id = `tool-${name}`) => tools.find((t) => t.name === name)!.execute(id, args, undefined, undefined, ctx);
  const text = async (name: string, args: object) => (await call(name, args)).content.map((c) => c.type === 'text' ? c.text : '').join('');

  assert.match(await text('read', { path: 'starter.txt' }), /starter/);
  assert.match(await text('read', { path: `${version.sourcePath}/skills/review/SKILL.md` }), /skill payload/);
  await call('write', { path: 'dir/test.txt', content: 'hello\n' });
  const edited = await call('edit', { path: '/workspace/dir/test.txt', edits: [{ oldText: 'hello', newText: 'there' }] });
  assert.match(JSON.stringify(edited.details), /there/);
  assert.equal(box.files.get('dir/test.txt'), 'there\n');
  assert.equal(box.calls.filter((c) => c.path.endsWith('/write')).at(-1)?.body.expectedDigest, `sha256:${sha256('hello\n')}`);
  assert.match(await text('find', { pattern: '*.txt', limit: 1000 }), /starter.txt/);
  assert.match(await text('ls', { limit: 1000 }), /src\//);
  assert.match(await text('grep', { pattern: 'starter', literal: true, context: 1 }), /starter.txt:1:starter\nstarter.txt-2-next line/);
  assert.match(await text('bash', { command: 'fixture' }), /fixture output: ñ/);

  const before = box.calls.length;
  for (const [name, args] of [
    ['read', { path: '/etc/passwd' }], ['read', { path: '../secret' }], ['read', { path: '/workspace-escape/x' }],
    ['find', { pattern: '*', path: '~/.ssh' }], ['grep', { pattern: 'key', path: '/workspace/x/../secret' }],
    ['write', { path: `${version.sourcePath}/AGENTS.md`, content: 'no' }],
  ] as const) await assert.rejects(call(name, args), /Box path|authorized Box roots/);
  assert.equal(box.calls.length, before);

  await assert.rejects(call('write', { path: 'uncertain.txt', content: 'only once' }), /outcome is unknown/);
  assert.equal(unknown, 1);
  assert.equal(box.calls.filter((c) => c.body.path === 'uncertain.txt').length, 1);
  assert(box.calls.some((c) => c.body.path === `/agent/versions/${version.digest}/skills/review/SKILL.md`));
  for (const c of box.calls) {
    assert.equal(c.headers.authorization, `Bearer ${BOX_TOKEN}`);
    assert.equal(c.headers['x-a8s-workspace-id'], WS);
    assert.equal(c.headers['x-a8s-box-id'], 'box-1');
    assert.equal(c.headers['x-a8s-binding-epoch'], '7');
    assert.equal(c.headers['x-a8s-run-id'], 'r1');
    assert.equal(c.headers['x-a8s-agent-version-id'], 'v1');
    assert.match(String(c.headers['x-a8s-request-key']), /^[0-9a-f]{64}$/);
  }
  const execute = box.calls.find((c) => c.path === '/v1/execute');
  assert.deepEqual(execute?.body.env, {});
  assert.equal(execute?.body.cwd, '.');
  assert.equal(box.calls.find((c) => c.path === '/v1/files/glob')?.body.cwd, '.');
  assert.equal(box.calls.find((c) => c.path === '/v1/files/list')?.body.path, '.');
});

test('execution disconnect queries original ID, and abort cancels only its execution', async (t) => {
  const box = await fakeBox(t);
  const { contentRoot } = await roots(t);
  const client = new HttpBoxClient({ workspaceId: WS, endpoint: box.endpoint, token: BOX_TOKEN });
  const scope: ToolScope = {
    sessionId: 's1', runId: 'r1', toolCallId: 't1', version: await materialize(contentRoot, 'v1'),
    unknown: () => assert.fail('outcome should be confirmed'),
  };
  const output: Buffer[] = [];
  assert.deepEqual(await client.execute({ command: 'disconnect', cwd: WORKSPACE_CWD, onData(data) { output.push(data); } }, scope), { exitCode: 0 });
  assert.equal(Buffer.concat(output).toString(), 'fixture output: ñ\n');
  assert.equal(box.calls.filter((c) => c.path === '/v1/execute').length, 1);
  const originalId = box.calls[0].body.executionId;
  assert(box.calls.some((c) => c.path === `/v1/executions/${originalId}`));
  const abort = new AbortController();
  const waiting = client.execute({ command: 'wait', cwd: WORKSPACE_CWD, signal: abort.signal, onData() {} }, scope);
  await box.waiting;
  abort.abort();
  await assert.rejects(waiting, /aborted/);
  const submitted = box.calls.filter((c) => c.path === '/v1/execute');
  assert.equal(submitted.length, 2);
  assert.notEqual(submitted[1].body.executionId, originalId);
  assert.deepEqual(box.calls.filter((c) => c.path.endsWith('/cancel')).map((c) => c.path), [
    `/v1/executions/${submitted[1].body.executionId}/cancel`,
  ]);
  let unknownId: string | undefined;
  await assert.rejects(client.execute({ command: 'unknown', cwd: WORKSPACE_CWD, onData() {} }, {
    ...scope, unknown: (id) => { unknownId = id; },
  }), /outcome is unknown/);
  assert.equal(unknownId, box.calls.filter((c) => c.path === '/v1/execute').at(-1)?.body.executionId);
});
