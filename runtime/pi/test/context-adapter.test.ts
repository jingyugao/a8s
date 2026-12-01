import assert from 'node:assert/strict';
import test from 'node:test';
import { SessionManager, buildSessionContext, convertToLlm } from '@earendil-works/pi-coding-agent';
import { buildPiEntries, parsePiEntry, type StructuredEntry } from '../src/context-adapter.ts';

const usage = {
  input: 10, output: 5, cacheRead: 0, cacheWrite: 0, totalTokens: 15,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
};

function userMsg(text: string) {
  return { role: 'user', content: text, timestamp: 1_700_000_000_000 };
}
function assistantMsg(text: string) {
  return {
    role: 'assistant', content: [{ type: 'text', text }],
    api: 'openai-completions', provider: 'openai', model: 'gpt-test',
    usage, stopReason: 'stop', timestamp: 1_700_000_000_000,
  };
}
function toolResultMsg(toolCallId: string, text: string) {
  return {
    role: 'toolResult', toolCallId, toolName: 'bash',
    content: [{ type: 'text', text }], isError: false, timestamp: 1_700_000_000_000,
  };
}

test('build -> parse is an exact round-trip for messages and state entries', () => {
  const structured: StructuredEntry[] = [
    { role: 'user', entryType: 'message', content: userMsg('hello') },
    { role: 'assistant', entryType: 'message', content: assistantMsg('hi there') },
    { role: 'tool', entryType: 'message', content: toolResultMsg('call_1', 'total 48') },
    { role: 'system', entryType: 'model_change', content: { provider: 'openai', modelId: 'gpt-test' } },
    { role: 'system', entryType: 'thinking_level_change', content: { thinkingLevel: 'high' } },
  ];
  const entries = buildPiEntries(structured);
  assert.equal(entries.length, structured.length);
  // Linear parent chain, root parentId null.
  assert.equal(entries[0].parentId, null);
  for (let i = 1; i < entries.length; i++) assert.equal(entries[i].parentId, entries[i - 1].id);

  const back = entries.map(parsePiEntry);
  for (let i = 0; i < structured.length; i++) {
    assert.equal(back[i].entryType, structured[i].entryType);
    assert.equal(back[i].role, structured[i].role);
    assert.deepEqual(back[i].content, structured[i].content);
  }
});

test('inMemory rebuilds Pi context from structured entries (no opaque file)', () => {
  const structured: StructuredEntry[] = [
    { role: 'system', entryType: 'model_change', content: { provider: 'openai', modelId: 'gpt-test' } },
    { role: 'user', entryType: 'message', content: userMsg('hello') },
    { role: 'assistant', entryType: 'message', content: assistantMsg('hi there') },
  ];
  const mgr = SessionManager.inMemory('/workspace', { id: 'sess-adapter-test' }, buildPiEntries(structured));
  const ctx = mgr.buildSessionContext();
  assert.deepEqual(ctx.model, { provider: 'openai', modelId: 'gpt-test' });
  const llm = convertToLlm(ctx.messages);
  assert.equal(llm.length, 2);
  assert.equal(llm[0].role, 'user');
  assert.equal(llm[1].role, 'assistant');
  assert.equal(mgr.getSessionId(), 'sess-adapter-test');
});

test('toolResult message normalizes to role tool and projects as a tool result', () => {
  const structured: StructuredEntry[] = [
    { role: 'user', entryType: 'message', content: userMsg('list files') },
    { role: 'assistant', entryType: 'message', content: {
      ...assistantMsg(''), stopReason: 'toolUse',
      content: [{ type: 'toolCall', id: 'call_1', name: 'bash', arguments: { command: 'ls' } }],
    } },
    { role: 'tool', entryType: 'message', content: toolResultMsg('call_1', 'total 48') },
  ];
  const mgr = SessionManager.inMemory('/workspace', { id: 'sess-tool-test' }, buildPiEntries(structured));
  const parsed = mgr.getEntries().map(parsePiEntry);
  assert.equal(parsed[2].role, 'tool');
  assert.equal((parsed[2].content as { role: string }).role, 'toolResult');
  const llm = convertToLlm(mgr.buildSessionContext().messages);
  assert.equal(llm.at(-1)?.role, 'toolResult');
});

test('appendMessage entry parses back to a structured row', () => {
  const mgr = SessionManager.inMemory('/workspace', { id: 'sess-append-test' }, []);
  const id = mgr.appendMessage(userMsg('a new message') as never);
  const entry = mgr.getEntry(id);
  assert.ok(entry);
  const parsed = parsePiEntry(entry);
  assert.equal(parsed.entryType, 'message');
  assert.equal(parsed.role, 'user');
  assert.equal((parsed.content as { content: string }).content, 'a new message');
  assert.equal(mgr.getLeafId(), id);
});