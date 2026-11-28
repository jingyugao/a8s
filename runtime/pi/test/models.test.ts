import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { offlineModelRuntime } from '../src/pi-session.ts';
import { roots } from './fixture.ts';

test('platform models.json supplies an explicit compatible provider', async (t) => {
  const dirs = await roots(t);
  await mkdir(dirs.dir, { recursive: true });
  const path = join(dirs.dir, 'models.json');
  await writeFile(path, JSON.stringify({ providers: { smoke: {
    baseUrl: 'http://model.invalid/v1', api: 'openai-responses', apiKey: '$A8S_MODEL_API_KEY',
    models: [{ id: 'smoke-model', name: 'Smoke model', reasoning: true, input: ['text'],
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 500000, maxTokens: 16384 }],
  } } }));
  const runtime = await offlineModelRuntime(path);
  const model = runtime.getModel('smoke', 'smoke-model');
  assert.equal(model?.baseUrl, 'http://model.invalid/v1');
  assert.equal(model?.api, 'openai-responses');
});
