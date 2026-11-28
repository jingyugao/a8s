import { resolve } from 'node:path';
import { Harness } from './harness.ts';
import { createHarnessServer } from './http.ts';
import { offlineModelRuntime, piSessionFactory, type ModelOptions } from './pi-session.ts';
import { bearer, localPath, origin } from './protocol.ts';

async function main() {
  const env = process.env;
  const token = bearer(env.A8S_HARNESS_TOKEN, 'A8S_HARNESS_TOKEN');
  const contentRoot = resolve(localPath(env.A8S_CONTENT_ROOT, 'A8S_CONTENT_ROOT'));
  const sessionRoot = resolve(localPath(env.A8S_SESSION_ROOT, 'A8S_SESSION_ROOT'));
  const mcpOrigins = new Set((env.A8S_MCP_ORIGINS ?? '').split(',').map((v) => v.trim()).filter(Boolean).map((v) => origin(v, 'MCP origin')));
  const port = Number(env.A8S_HARNESS_PORT ?? 8080);
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Invalid port');
  const modelsPath = env.A8S_MODELS_PATH ? resolve(localPath(env.A8S_MODELS_PATH, 'A8S_MODELS_PATH')) : null;
  const modelRuntime = await offlineModelRuntime(modelsPath);
  // Model selection is explicit and process-local, not inherited from a developer's Pi profile.
  const provider = env.A8S_MODEL_PROVIDER;
  const modelId = env.A8S_MODEL_ID;
  const apiKey = env.A8S_MODEL_API_KEY;
  let modelOptions: ModelOptions = { modelRuntime };
  if (provider || modelId || apiKey) {
    if (!provider || !modelId || !apiKey) throw new Error('Incomplete model configuration');
    const model = modelRuntime.getModel(provider, modelId);
    if (!model) throw new Error('Unknown configured model');
    await modelRuntime.setRuntimeApiKey(provider, apiKey);
    modelOptions = { modelRuntime, model };
  }
  const harness = new Harness({
    contentRoot, sessionRoot, mcpOrigins, redact: apiKey ? [token, apiKey] : [token],
    sessionFactory: piSessionFactory(async () => modelOptions),
  });
  const server = createHarnessServer(harness, token);
  const shutdown = async () => {
    server.close();
    try { await harness.shutdown(); }
    catch { process.stderr.write('Harness drain failed\n'); process.exitCode = 1; }
  };
  process.once('SIGTERM', () => { void shutdown(); });
  process.once('SIGINT', () => { void shutdown(); });
  server.on('error', () => { process.stderr.write('Harness listener failed\n'); process.exitCode = 1; });
  server.listen(port, env.A8S_HARNESS_HOST ?? '127.0.0.1');
}

void main().catch(() => { process.stderr.write('Harness startup failed; check configuration\n'); process.exitCode = 1; });
