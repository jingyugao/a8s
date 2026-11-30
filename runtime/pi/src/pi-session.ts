import { lstatSync, readFileSync, writeFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { InMemoryCredentialStore } from '@earendil-works/pi-ai';
import {
  createAgentSession, ModelRuntime, SessionManager, SettingsManager, stripFrontmatter,
  type AgentSession, type AgentSessionEvent, type CreateAgentSessionOptions,
} from '@earendil-works/pi-coding-agent';
import { readCommitted, syncFile } from './journal.ts';
import { id, isNotFound, localPath, type Version } from './protocol.ts';
import { logicalVersionRoot, VersionedResourceLoader } from './resources.ts';
import { createRemoteTools, WORKSPACE_CWD } from './remote-tools.ts';
import type { HttpBoxClient, ToolScope } from './box.ts';

export interface SessionEngine {
  readonly isIdle: boolean;
  prompt(text: string, onStarted: () => void): Promise<void>;
  abort(): Promise<void>;
  waitForIdle(): Promise<void>;
  subscribe(listener: (event: AgentSessionEvent) => void): () => void;
  reload(version: Version): Promise<void>;
  refreshContext(): void;
  close(): Promise<void>;
}

export interface SessionOptions {
  manager: SessionManager;
  agentDir: string;
  version: Version;
  egress: ReadonlySet<string>;
  recoveryNote?: string;
  box: HttpBoxClient;
  scopeFor(toolCallId: string): ToolScope;
  onMcpUncertain(toolCallId: string): void;
}

export type SessionFactory = (options: SessionOptions) => Promise<SessionEngine>;
export type ModelOptions = Pick<CreateAgentSessionOptions, 'model' | 'modelRuntime'>;

export async function offlineModelRuntime(modelsPath: string | null = null): Promise<ModelRuntime> {
  return ModelRuntime.create({ credentials: new InMemoryCredentialStore(), modelsPath, refreshOnCreate: false });
}

export async function configuredModel(env: NodeJS.ProcessEnv): Promise<ModelOptions> {
  const modelsPath = env.A8S_MODELS_PATH ? resolve(localPath(env.A8S_MODELS_PATH, 'A8S_MODELS_PATH')) : null;
  const modelRuntime = await offlineModelRuntime(modelsPath);
  // Resolve model selection without reading a developer's local Pi profile.
  const provider = env.A8S_MODEL_PROVIDER;
  const modelId = env.A8S_MODEL_ID;
  const apiKey = env.A8S_MODEL_API_KEY;
  if (!provider && !modelId && !apiKey) return { modelRuntime };
  if (!provider || !modelId || !apiKey) throw new Error('Incomplete model configuration');
  const model = modelRuntime.getModel(provider, modelId);
  if (!model) throw new Error('Unknown configured model');
  await modelRuntime.setRuntimeApiKey(provider, apiKey);
  return { modelRuntime, model };
}

export function piSessionFactory(resolveModel: () => Promise<ModelOptions>): SessionFactory {
  return async ({ manager, agentDir, version, egress, box, scopeFor, onMcpUncertain, recoveryNote }) => {
    const settings = SettingsManager.inMemory({
      defaultTools: ['read', 'write', 'edit', 'bash', 'find', 'ls', 'grep', 'codemode', 'tool_search'],
      cacheWarming: 'off', retry: { enabled: false, provider: { maxRetries: 0 } }, compaction: { enabled: false },
    });
    settings.setProjectTrusted(false);
    const loader = new VersionedResourceLoader({ version, agentDir, settings, egress, onMcpUncertain, recoveryNote });
    await loader.reload();
    const { session } = await createAgentSession({
      ...await resolveModel(), cwd: WORKSPACE_CWD, agentDir, settingsManager: settings,
      sessionManager: manager, resourceLoader: loader, customTools: createRemoteTools(box, scopeFor),
      excludeTools: ['powershell'],
    });
    try {
      await session.bindExtensions({});
      return new PiSession(session, loader, version);
    } catch (error) {
      await closeSession(session);
      throw error;
    }
  };
}

async function closeSession(session: AgentSession): Promise<void> {
  try { await session.extensionRunner.emit({ type: 'session_shutdown', reason: 'quit' }); }
  finally { session.dispose(); }
}

class PiSession implements SessionEngine {
  private readonly session: AgentSession;
  private readonly loader: VersionedResourceLoader;

  private version: Version;

  constructor(session: AgentSession, loader: VersionedResourceLoader, version: Version) {
    this.session = session;
    this.loader = loader;
    this.version = version;
  }

  get isIdle() { return this.session.isIdle; }
  async prompt(text: string, onStarted: () => void) {
    // Support packaged templates/skill commands, but never dispatch interactive extension commands.
    const command = text.startsWith('/') ? text.slice(1).split(' ', 1)[0] : '';
    const skill = command.startsWith('skill:') && this.loader.getSkills().skills.find((s) => s.name === command.slice(6));
    if (skill) {
      const { sourcePath } = this.version;
      const logical = (path: string) => logicalVersionRoot(this.version) + path.slice(sourcePath.length);
      const body = stripFrontmatter(await readFile(skill.filePath, 'utf8')).trim();
      const args = text.slice(command.length + 1).trim();
      text = `<skill name="${skill.name}" location="${logical(skill.filePath)}">\nReferences are relative to ${logical(skill.baseDir)}.\n\n${body}\n</skill>${args ? `\n\n${args}` : ''}`;
    }
    return this.session.prompt(text, {
      expandPromptTemplates: !skill && (!command || !this.session.extensionRunner.getCommand(command)),
      preflightResult: (result) => { if (result === 'started') onStarted(); },
    });
  }
  abort() { return this.session.abort(); }
  waitForIdle() { return this.session.waitForIdle(); }
  subscribe(listener: (event: AgentSessionEvent) => void) { return this.session.subscribe(listener); }
  async reload(version: Version) {
    if (!this.isIdle) throw new Error('Cannot reload a busy session');
    this.loader.select(version);
    await this.session.reload(); // Already bound: Pi emits shutdown/start on old/new extension runtimes.
    this.version = version;
  }
  refreshContext() { this.session.refreshContext(); }
  close() { return closeSession(this.session); }
}

/** Stable platform ID and path, even before the first prompt. Pi owns subsequent JSONL entries. */
export function openManager(sessionDir: string, sessionId: string, restore?: { leafId: string | null | undefined }): SessionManager {
  const path = join(sessionDir, `${id(sessionId, 'sessionId')}.jsonl`);
  let present = false;
  try {
    const stat = lstatSync(path);
    if (!stat.isFile() || stat.nlink !== 1) throw new Error('Invalid Pi session file');
    present = true;
  } catch (error) {
    if (!isNotFound(error)) throw error;
  }
  if (restore && present !== (restore.leafId !== undefined)) throw new Error('Unexpected Pi snapshot state');
  if (present && restore) {
    if (readFileSync(path).at(-1) !== 10) throw new Error('Incomplete Pi snapshot');
  } else if (present) {
    if (!readCommitted(path).length) throw new Error('Missing Pi session header');
  } else {
    // Write the SDK's own header so open() recognizes a materialized empty session with this ID.
    const manager = SessionManager.inMemory(WORKSPACE_CWD, { id: sessionId });
    writeFileSync(path, `${JSON.stringify(manager.getHeader())}\n`, {
      flag: 'wx', mode: 0o600, flush: true,
    });
    syncFile(sessionDir);
  }
  const manager = SessionManager.open(path, sessionDir, WORKSPACE_CWD);
  if (manager.getSessionId() !== sessionId || manager.getHeader()?.cwd !== WORKSPACE_CWD) throw new Error('Pi session identity mismatch');
  // Pi opens the last file entry. The committed branch can point at an earlier entry.
  if (restore?.leafId === null) manager.resetLeaf();
  else if (restore?.leafId !== undefined) manager.branch(restore.leafId);
  return manager;
}

export function recoverLeaf(manager: SessionManager, leaf: string | null, runId: string): void {
  const marker = manager.getLeafEntry();
  if (marker?.type === 'custom' && marker.customType === 'a8s.recovered' && marker.data === runId) return;
  if (manager.getLeafId() === leaf) return;
  if (leaf) manager.branch(leaf);
  else manager.resetLeaf();
  manager.appendCustomEntry('a8s.recovered', runId);
  syncFile(manager.getSessionFile()!);
}
