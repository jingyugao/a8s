import assert from 'node:assert/strict';
import { lstat, mkdir, readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import test from 'node:test';
import { getCurrentTools } from '@earendil-works/pi-ai';
import { Harness } from '../src/harness.ts';
import { openManager } from '../src/pi-session.ts';
import { logicalVersionRoot } from '../src/resources.ts';
import { active } from '../src/protocol.ts';
import { BOX_TOKEN, fakeBox, json, jsonBody, listen, materialize, roots, WS } from './fixture.ts';
import { scriptedModel, tool } from './pi-model.ts';

test('real Pi SDK: HTTP MCP, tool dispatch, versioned resources, and JSONL resume with a fake stream', async (t) => {
  const dirs = await roots(t);
  const box = await fakeBox(t);
  const old = await materialize(dirs.contentRoot, 'old');
  const next = await materialize(dirs.contentRoot, 'next');
  const mcpCalls: string[] = [];
  const mcp = await listen(t, createServer((req, res) => {
    void (async () => {
      if (req.headers.authorization !== undefined) return json(res, {}, 403);
      if (req.method !== 'POST') return json(res, {}, 405);
      const request = await jsonBody(req);
      const method = String(request.method);
      mcpCalls.push(method);
      if (request.id === undefined) return res.writeHead(202).end();
      let result: unknown;
      if (method === 'initialize') result = { protocolVersion: '2025-03-26', capabilities: { tools: {} }, serverInfo: { name: 'fixture', version: '0' } };
      else if (method === 'tools/list') result = { tools: [{ name: 'echo', description: 'Fixture echo', inputSchema: { type: 'object', properties: {} } }] };
      else if (method === 'tools/call') result = { content: [{ type: 'text', text: 'fake MCP output' }] };
      else return json(res, { jsonrpc: '2.0', id: request.id, error: { code: -32601, message: 'Unknown method' } });
      json(res, { jsonrpc: '2.0', id: request.id, result });
    })().catch(() => { if (!res.headersSent) json(res, {}, 500); });
  }));
  await mkdir(join(old.sourcePath, 'generated'));
  await writeFile(join(old.sourcePath, 'generated', 'mcp.json'), JSON.stringify({ mcpServers: { docs: { url: `${mcp.endpoint}/mcp`, exposure: 'direct' } } }));
  // Even a checked-in package extension must not be imported by the Harness.
  await mkdir(join(old.sourcePath, '.pi', 'extensions'), { recursive: true });
  await writeFile(join(old.sourcePath, '.pi', 'extensions', 'ignored.js'), 'throw new Error("Do not load package extensions");');

  const { contexts: captured, sessionFactory } = await scriptedModel(t, (call) => {
    if (call === 1) return tool('fixture-grep', 'grep', { pattern: 'starter' });
    if (call === 2) return tool('fixture-mcp', 'mcp__docs__echo', {});
    return 'fixture answer';
  });
  const options = { ...dirs, mcpOrigins: new Set([mcp.endpoint]), sessionFactory };
  const binding = { ...dirs, workspaceId: WS, box: { endpoint: box.endpoint, token: BOX_TOKEN } };
  const harness = new Harness(options);
  const prompt = (h: Harness, runId: string, text: string) => h.start({ workspaceId: WS, sessionId: 's1', runId, requestKey: runId, text });
  const wait = async (h: Harness, id: string) => {
    for (let i = 0; i < 200 && active(h.get(id).status); i++) await new Promise((done) => setTimeout(done, 10));
    assert.equal(h.get(id).status, 'completed', JSON.stringify(h.get(id)));
  };
  await harness.prepare(binding);
  await harness.sync(WS, old);
  await harness.create(WS, 's1', old);
  assert.equal(prompt(harness, 'r1', '/hello friend').status, 'accepted');
  await wait(harness, 'r1');
  assert.equal(captured.length, 3);
  for (const name of ['read', 'write', 'edit', 'bash', 'find', 'ls', 'grep', 'codemode', 'tool_search', 'mcp__docs__echo']) {
    assert(getCurrentTools(captured[0].messages).some((tool) => tool.name === name), `missing active tool ${name}`);
  }
  assert(!getCurrentTools(captured[0].messages).some((tool) => tool.name === 'powershell'));
  assert(box.calls.some((c) => c.path === '/v1/files/grep' && c.headers['x-a8s-run-id'] === 'r1'));
  assert(mcpCalls.includes('tools/call'));
  assert(JSON.stringify(captured[0].messages).includes('Prompt body old: friend'));
  assert(JSON.stringify(captured[0]).includes('Agent instructions old'));
  assert(JSON.stringify(captured[0]).includes(`${logicalVersionRoot(old)}/skills/review/SKILL.md`));
  assert(!JSON.stringify(captured[0]).includes(old.sourcePath));
  assert(harness.events(WS, 0, 500).events.some((e) => e.type === 'message.delta' && e.payload.text === 'fixture answer'));
  assert(harness.events(WS, 0, 500).events.some((e) => e.type === 'message.completed' && e.payload.role === 'user' && e.payload.text === 'Prompt body old: friend'));

  await harness.sync(WS, next);
  assert.equal(prompt(harness, 'r2', '/skill:review now').agentVersionId, 'next');
  await wait(harness, 'r2');
  const second = JSON.stringify(captured.at(-1));
  assert(second.includes('Agent instructions next'));
  assert(second.includes(`location=\\"${logicalVersionRoot(next)}/skills/review/SKILL.md`));
  assert(second.includes('Review instructions next'));
  assert(!getCurrentTools(captured.at(-1)!.messages).some((tool) => tool.name === 'mcp__docs__echo'));
  await harness.drain(WS);
  const sessionFile = join(dirs.sessionRoot, 'sessions', 's1.jsonl');
  assert.equal((await lstat(sessionFile)).mode & 0o777, 0o600);
  assert((await readFile(sessionFile, 'utf8')).includes('fixture answer'));
  const manager = openManager(join(dirs.sessionRoot, 'sessions'), 's1');
  assert.equal(manager.getSessionId(), 's1');
  assert.equal(manager.buildSessionContext().messages.filter((m) => m.role === 'user').length, 2);

  const resumed = new Harness(options);
  const syncCount = box.calls.filter((c) => c.path === '/v1/versions/sync' && (c.body.version as { id: string }).id === next.id).length;
  await resumed.prepare(binding);
  prompt(resumed, 'r3', 'after restart');
  await wait(resumed, 'r3');
  assert.equal(box.calls.filter((c) => c.path === '/v1/versions/sync' && (c.body.version as { id: string }).id === next.id).length, syncCount + 1);
  assert(captured.at(-1)?.messages.filter((m) => m.role === 'user').length === 3);
  assert.equal(resumed.get('r1').status, 'completed');
  await resumed.shutdown();
});
