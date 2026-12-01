import assert from 'node:assert/strict';
import test from 'node:test';
import { Harness } from '../src/harness.ts';
import type { StructuredEntry } from '../src/context-adapter.ts';
import type { ToolDispatch } from '../src/box.ts';
import { BOX_TOKEN, WS, fakeBox, materialize, roots } from './fixture.ts';
import { scriptedModel, tool } from './pi-model.ts';

const usage = { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } };
const userEntry = (text: string): StructuredEntry => ({
  role: 'user', entryType: 'message', content: { role: 'user', content: text, timestamp: 1_700_000_000_000 },
});
const assistantEntry = (text: string): StructuredEntry => ({
  role: 'assistant', entryType: 'message',
  content: { role: 'assistant', content: [{ type: 'text', text }], api: 'openai-completions', provider: 'openai', model: 'gpt-4.1-mini', usage, stopReason: 'stop', timestamp: 1_700_000_000_000 },
});

async function setup(t: Parameters<typeof scriptedModel>[0], reply: (call: number) => ReturnType<Parameters<typeof scriptedModel>[1]>) {
  const box = await fakeBox(t);
  const { contentRoot, sessionRoot } = await roots(t);
  const version = await materialize(contentRoot, 'v1');
  const { contexts, sessionFactory } = await scriptedModel(t, reply);
  const dispatches: ToolDispatch[] = [];
  const events: { type: string }[] = [];
  return { box, contentRoot, sessionRoot, version, contexts, sessionFactory, dispatches, events };
}

test('v3 structured mode rebuilds Pi input from entries and captures newEntries', { timeout: 60_000 }, async (t) => {
  const s = await setup(t, () => 'the final answer');
  const harness = new Harness({
    contentRoot: s.contentRoot, sessionRoot: s.sessionRoot, sessionFactory: s.sessionFactory,
    durable: {
      structured: { contextEntries: [userEntry('previous question'), assistantEntry('previous answer')] },
      beforeDispatch: async (d) => { s.dispatches.push(d); },
      onEvent: (e) => { s.events.push(e); },
    },
  });
  t.after(() => harness.shutdown());
  await harness.prepare({ workspaceId: WS, contentRoot: s.contentRoot, sessionRoot: s.sessionRoot,
    box: { endpoint: s.box.endpoint, token: BOX_TOKEN, boxId: 'box-1', epoch: 1 } });
  const result = await harness.runDurable(
    { workspaceId: WS, sessionId: 'sess-v3', runId: 'run-v3', requestKey: 'k1', text: 'hello' },
    s.version, AbortSignal.timeout(30_000));

  assert.equal(result.status, 'completed');
  assert.equal(result.quiescent, true);
  // The model saw the rebuilt prior context (proves buildPiEntries -> inMemory -> projection).
  const seen = JSON.stringify(s.contexts[0]);
  assert.match(seen, /previous question/);
  assert.match(seen, /previous answer/);
  // New assistant entry captured via entry_appended.
  const texts = (result.newEntries ?? []).filter((e) => e.role === 'assistant')
    .map((e) => JSON.stringify(e.content));
  assert(texts.some((x) => x.includes('the final answer')), `newEntries missing answer: ${texts}`);
  assert(result.newEntries!.every((e) => e.entryType === 'message'), `types: ${result.newEntries!.map((e) => e.entryType + ':' + e.role)}`);
});

test('v3 structured mode runs a Box tool turn and records dispatch + toolResult', { timeout: 60_000 }, async (t) => {
  const s = await setup(t, (call) => call === 1 ? tool('call_1', 'bash', { command: 'echo hi' }) : 'tool done');
  const harness = new Harness({
    contentRoot: s.contentRoot, sessionRoot: s.sessionRoot, sessionFactory: s.sessionFactory,
    durable: {
      structured: { contextEntries: [] },
      beforeDispatch: async (d) => { s.dispatches.push(d); },
      onEvent: (e) => { s.events.push(e); },
    },
  });
  t.after(() => harness.shutdown());
  await harness.prepare({ workspaceId: WS, contentRoot: s.contentRoot, sessionRoot: s.sessionRoot,
    box: { endpoint: s.box.endpoint, token: BOX_TOKEN, boxId: 'box-1', epoch: 1 } });
  const result = await harness.runDurable(
    { workspaceId: WS, sessionId: 'sess-v3-tool', runId: 'run-v3-tool', requestKey: 'k1', text: 'run a tool' },
    s.version, AbortSignal.timeout(30_000));

  assert.equal(result.status, 'completed');
  assert.equal(s.dispatches.length, 1);
  assert.equal(s.dispatches[0].toolCallId, 'call_1');
  assert.equal(s.dispatches[0].kind, 'execute');
  const roles = (result.newEntries ?? []).map((e) => e.role);
  assert(roles.includes('tool'), `expected a toolResult entry, got ${roles}`);
  assert(roles.includes('assistant'));
  assert(s.events.some((e) => e.type === 'tool.completed'));
});