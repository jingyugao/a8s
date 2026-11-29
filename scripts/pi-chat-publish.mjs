import { execFileSync } from 'node:child_process';
import { createNodeA8sClient } from '../sdk/ts/dist/node.js';
import { platform as pb } from '../sdk/ts/dist/index.js';

const endpoint = process.env.A8S_ENDPOINT;
const token = process.env.A8S_TOKEN;
if (!endpoint || !token) throw new Error('A8S_ENDPOINT and A8S_TOKEN are required');
const client = createNodeA8sClient(endpoint, { headers: { authorization: `Bearer ${token}` } });
const scope = { tenantId: 'default', projectId: 'pi-smoke' };
const pkg = JSON.parse(execFileSync('dist/a8s-agent', ['inspect', '--layout', 'dist/pi-smoke-packages/chat'], { encoding: 'utf8' }));
const published = await client.platform.agent.publishAgent({ scope, name: 'pi-smoke', packageRef: 'local/pi-smoke',
  packageDigest: pkg.digest, manifestDigest: pkg.manifestDigest, requestKey: 'publish-chat-agent-v1' });
const workspace = await client.platform.workspace.createWorkspace({ scope, name: 'pi-smoke', agentId: published.version.agentId,
  versionPolicy: pb.VersionPolicy.FOLLOW_LATEST, requestKey: 'create-pi-smoke-v1' });
console.log(JSON.stringify({ agentVersionId: published.version.id, workspaceId: workspace.workspace.id,
  status: pb.WorkspaceStatus[workspace.workspace.status] }, null, 2));
