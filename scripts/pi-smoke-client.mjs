import { execFileSync } from 'node:child_process';
import { createNodeA8sClient } from '../sdk/ts/dist/node.js';
import { platform as pb } from '../sdk/ts/dist/index.js';

const endpoint = process.env.A8S_ENDPOINT;
const token = process.env.A8S_TOKEN;
if (!endpoint || !token) throw new Error('A8S_ENDPOINT and A8S_TOKEN are required');
const client = createNodeA8sClient(endpoint, { headers: { authorization: `Bearer ${token}` }, requestTimeoutMs: 30_000 });
const scope = { tenantId: 'default', projectId: 'pi-smoke' };
const suffix = process.env.SMOKE_RUN_SUFFIX ?? `${Date.now()}`;
const readPackage = (version) => JSON.parse(execFileSync('dist/a8s-agent', ['inspect', '--layout', `dist/pi-smoke-packages/${version}`], { encoding: 'utf8' }));
const publish = async (version) => {
  const pkg = readPackage(version);
  const response = await client.platform.agent.publishAgent({ scope, name: 'pi-smoke', packageRef: 'local/pi-smoke',
    packageDigest: pkg.digest, manifestDigest: pkg.manifestDigest, requestKey: `publish-${version}-v1` });
  console.log(`published ${version}: ${response.version.id}`);
  return response.version;
};
const waitRun = async (id) => {
  const deadline = Date.now() + 180_000;
  for (;;) {
    const { run } = await client.platform.run.getRun({ scope, runId: id });
    if (!run) throw new Error('Run disappeared');
    if ([pb.RunStatus.COMPLETED, pb.RunStatus.FAILED, pb.RunStatus.CANCELLED, pb.RunStatus.INTERRUPTED, pb.RunStatus.OUTCOME_UNKNOWN].includes(run.status)) {
      if (run.status !== pb.RunStatus.COMPLETED) throw new Error(`Run ${id} ended ${pb.RunStatus[run.status]}: ${run.outcome?.error?.message ?? 'unknown'}`);
      return run;
    }
    if (Date.now() > deadline) throw new Error(`Run ${id} timed out; original ID retained`);
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
};
const transcript = async (runId) => {
  const messages = [];
  const tools = [];
  for await (const response of client.platform.run.subscribeEvents({ scope, target: { case: 'runId', value: runId } })) {
    const event = response.event;
    if (!event) continue;
    if (event.payload.case === 'message') messages.push(event.payload.value.text);
    if (event.payload.case === 'tool') tools.push(event.payload.value.name);
    if (event.payload.case === 'run' && event.payload.value.status === pb.RunStatus.COMPLETED) break;
  }
  return { messages, tools };
};

const v1 = await publish('v1');
const created = await client.platform.workspace.createWorkspace({ scope, name: 'pi-smoke', agentId: v1.agentId,
  versionPolicy: pb.VersionPolicy.FOLLOW_LATEST, requestKey: 'create-pi-smoke-v1' });
console.log(`workspace ${created.workspace.id}: ${pb.WorkspaceStatus[created.workspace.status]}`);
const { session } = await client.platform.session.createSession({ scope, target: { case: 'workspaceId', value: 'pi-smoke' }, requestKey: 'create-session-v1' });
console.log(`session ${session.id}`);
const first = await client.platform.run.sendMessage({ scope, sessionId: session.id, requestKey: `workspace-write-${suffix}`,
  text: 'Use the write tool to create pi-smoke-result.txt with exact content PI_SMOKE_OK, then use read to verify it. Finally reply exactly PI_SMOKE_OK.' });
console.log(`first run ${first.run.id} (${first.run.agentVersionId})`);
await waitRun(first.run.id);
const firstEvents = await transcript(first.run.id);
console.log('first run tools:', [...new Set(firstEvents.tools)].join(','));
console.log('first run reply:', firstEvents.messages.at(-1) ?? '');
if (!firstEvents.tools.includes('write') || !firstEvents.tools.includes('read')) throw new Error('remote write/read tools were not observed');
if (!firstEvents.messages.at(-1)?.includes('PI_SMOKE_OK')) throw new Error('first model result marker missing');

const v2 = await publish('v2');
const second = await client.platform.run.sendMessage({ scope, sessionId: session.id, requestKey: `content-v2-${suffix}`,
  text: 'Which Agent content version is active? Answer with the exact marker from your current instructions.' });
console.log(`second run ${second.run.id} (${second.run.agentVersionId})`);
if (second.run.agentVersionId !== v2.id) throw new Error('second Run did not pin v2');
await waitRun(second.run.id);
const secondEvents = await transcript(second.run.id);
console.log('second run reply:', secondEvents.messages.at(-1) ?? '');
if (!secondEvents.messages.at(-1)?.includes('PI_SMOKE_V2')) throw new Error('v2 instruction marker missing');
console.log('PUBLIC_SMOKE_OK');
