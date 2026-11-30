import { lstat, readFile, readdir, realpath } from 'node:fs/promises';
import { join } from 'node:path';
import {
  createCodemodeExtension, createMcpExtension, createToolSearchExtension, DefaultResourceLoader,
  type LoadedMcpConfig, type McpExposure, type ResourceLoader, type SettingsManager,
} from '@earendil-works/pi-coding-agent';
import { StreamableHttpTransport } from '@earendil-works/pi-mcp';
import { bad, Fault, httpURL, isNotFound, object, version as versionInput, type Version } from './protocol.ts';

const exposures = new Set(['codemode', 'deferred', 'direct', 'hidden']);
const MAX_CONTENT_BYTES = 64 * 1024 * 1024;

/** Platform supplies and verifies the immutable package; we verify the path and file types, not its OCI digest. */
export async function validateVersion(contentRoot: string, version: Version): Promise<void> {
  const target = join(contentRoot, 'versions', versionInput(version).digest);
  if (version.sourcePath !== target) throw bad('sourcePath must be contentRoot/versions/<digest>');
  let bytes = 0;
  let entries = 0;
  async function walk(path: string, depth: number): Promise<void> {
    if (++entries > 10_000 || depth > 32) throw bad('AgentVersion exceeds content limits');
    const info = await lstat(path);
    if (info.isDirectory()) {
      for (const name of await readdir(path)) await walk(join(path, name), depth + 1);
    } else if (!info.isFile() || info.nlink !== 1) {
      throw bad('AgentVersion must not contain links or special files');
    } else if ((bytes += info.size) > MAX_CONTENT_BYTES) {
      throw bad('AgentVersion exceeds content limits');
    }
  }
  try {
    if (await realpath(target) !== target || !(await lstat(target)).isDirectory()) throw bad('Invalid AgentVersion directory');
    await walk(target, 0);
    const agents = await lstat(join(target, 'AGENTS.md'));
    if (!agents.isFile() || agents.size > 256 * 1024) throw bad('Invalid AGENTS.md');
  } catch (error) {
    if (isNotFound(error)) throw bad('AgentVersion content not found');
    throw error;
  }
}

export async function loadMcpConfig(version: Version, egress: ReadonlySet<string>, allowConfigured = true): Promise<LoadedMcpConfig> {
  const config: LoadedMcpConfig = { servers: [], errors: [] };
  let path = join(version.sourcePath, 'generated', 'mcp.json');
  let data: string;
  const read = async (path: string) => {
    if ((await lstat(path)).size > 64 * 1024) throw bad('MCP config exceeds size limit');
    return readFile(path, 'utf8');
  };
  try {
    data = await read(path);
  } catch (error) {
    if (!isNotFound(error)) throw error;
    path = join(version.sourcePath, 'mcp.json');
    try { data = await read(path); } catch (fallback) { if (isNotFound(fallback)) return config; throw fallback; }
  }
  if (!allowConfigured) throw new Fault(400, 'MCP_UNSUPPORTED', 'Durable Pi execution does not support MCP packages');
  let parsed: unknown;
  try { parsed = JSON.parse(data); } catch { throw bad('Invalid MCP JSON'); }
  const root = object(parsed, 'MCP config');
  const servers = object(root.mcpServers, 'mcpServers');
  if (Object.keys(servers).length > 32) throw bad('Too many MCP servers');
  if (typeof root.autoEnableCodemode === 'boolean') config.autoEnableCodemode = root.autoEnableCodemode;
  const seen = new Set<string>();
  for (const [name, value] of Object.entries(servers)) {
    const normalized = name.replaceAll('-', '_');
    if (!/^[A-Za-z0-9_-]{1,64}$/.test(name) || seen.has(normalized)) throw bad('Invalid or duplicate MCP server name');
    seen.add(normalized);
    const entry = object(value, 'MCP server');
    if (entry.enabled === false) continue;
    if (entry.command !== undefined || entry.execution === 'box' || entry.type === 'stdio') {
      throw bad('Box stdio MCP transport is not available; disable the server');
    }
    if (Object.keys(entry).some((key) => !['url', 'type', 'enabled', 'exposure', 'description', 'toolExposure', 'timeout'].includes(key))) {
      throw bad('MCP server contains unsupported fields');
    }
    if (entry.type !== undefined && !['http', 'streamable-http'].includes(String(entry.type))) throw bad('Invalid MCP transport');
    const url = httpURL(entry.url, 'MCP URL');
    if (!egress.has(url.origin) || url.search || url.href.includes('$')) throw bad('MCP URL is not allowed by egress policy');
    if (entry.exposure !== undefined && (typeof entry.exposure !== 'string' || !exposures.has(entry.exposure))) throw bad('Invalid MCP exposure');
    const toolExposure = entry.toolExposure === undefined ? undefined : Object.fromEntries(
      Object.entries(object(entry.toolExposure, 'MCP toolExposure')).map(([tool, exposure]) => {
        if (typeof exposure !== 'string' || !exposures.has(exposure)) throw bad('Invalid MCP tool exposure');
        return [tool, exposure as McpExposure];
      }),
    );
    const timeout = entry.timeout;
    if (timeout !== undefined && (typeof timeout !== 'number' || !Number.isInteger(timeout) || timeout < 1 || timeout > 120)) throw bad('Invalid MCP timeout');
    config.servers.push({ name, source: path, scope: 'extension', config: {
      type: 'http', url: url.href, exposure: entry.exposure as McpExposure | undefined, toolExposure, timeout,
      // Tell Pi not to look up OAuth state. Our transport below intentionally sends no auth header.
      headers: { Authorization: '' },
      description: typeof entry.description === 'string' ? entry.description.slice(0, 1024) : undefined,
    } });
  }
  return config;
}

/** Reserved Box stdio process identity; no local subprocess or shell fallback. */
export interface StdioMcpProcessKey {
  workspaceId: string;
  sessionId: string;
  agentVersionId: string;
  server: string;
}

export interface BoxStdioMcpLifecycle<Transport> {
  start(key: StdioMcpProcessKey): Promise<Transport>;
  stop(key: StdioMcpProcessKey): Promise<void>;
}

export const logicalVersionRoot = (version: Version) => `/agent/versions/${version.digest}`;

type LoaderOptions = {
  version: Version;
  agentDir: string;
  settings: SettingsManager;
  egress: ReadonlySet<string>;
  recoveryNote?: string;
  onMcpUncertain?: (toolCallId: string) => void;
};

export class VersionedResourceLoader implements ResourceLoader {
  private loader!: DefaultResourceLoader;
  private selected: Version;
  private readonly options: LoaderOptions;

  constructor(options: LoaderOptions) {
    this.options = options;
    this.selected = options.version;
  }

  select(version: Version): void { this.selected = version; }

  async reload(): Promise<void> {
    const selected = this.selected;
    const { sourcePath } = selected;
    const { agentDir, settings, egress, recoveryNote, onMcpUncertain } = this.options;
    const mcp = await loadMcpConfig(selected, egress);
    const logical = (path: string) => logicalVersionRoot(selected) + path.slice(sourcePath.length);
    const agents = join(sourcePath, 'AGENTS.md');
    const content = await readFile(agents, 'utf8');
    const directory = async (name: string) => {
      const path = join(sourcePath, name);
      try { if ((await lstat(path)).isDirectory()) return [path]; }
      catch (error) { if (!isNotFound(error)) throw error; }
      return [];
    };
    // Do not use the logical Workspace or the package as cwd for discovery. Disable all ambient resources.
    const loader = new DefaultResourceLoader({
      cwd: agentDir, agentDir, settingsManager: settings,
      noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
      systemPrompt: '', systemPromptOverride: () => undefined, appendSystemPrompt: [],
      agentsFilesOverride: () => ({ agentsFiles: [{ path: agents, content }] }),
      additionalSkillPaths: await directory('skills'),
      additionalPromptTemplatePaths: await directory('prompts'),
      extensionFactories: [
        (pi) => {
          pi.on('before_agent_start', (event) => {
            const prompt = event.systemPromptOptions;
            // Pi keeps native paths for discovery; send the Box paths so skill assets work in bash too.
            prompt.skills = prompt.skills.map((skill) => ({ ...skill, filePath: logical(skill.filePath), baseDir: logical(skill.baseDir) }));
            prompt.contextFiles = prompt.contextFiles.map((file) => ({ ...file, path: logical(file.path) }));
            if (recoveryNote) {
              // Pi applies this override to the outgoing request without persisting it in the Session.
              return { systemPrompt: `${event.systemPrompt}\n\nWorkspace recovery information:\n${recoveryNote}` };
            }
          });
          pi.on('tool_result', (event) => {
            // Pi reports both server and transport errors via isError. Until the transport exposes
            // dispatch receipts, treat an errored MCP tool conservatively as unconfirmed.
            if (event.isError && event.toolName.startsWith('mcp__')) onMcpUncertain?.(event.toolCallId);
          });
        },
        createCodemodeExtension({ mode: 'on', models: false }), createToolSearchExtension(),
        createMcpExtension({
          loadConfig: () => mcp,
          openUrl: () => { throw new Error('MCP authorization is not available'); },
          updateConfig: () => { throw new Error('MCP config is immutable'); },
          logPath: join(agentDir, 'mcp.log'),
          createTransport(entry) {
            if (!('url' in entry.config)) throw new Error('Box stdio MCP transport is not available');
            return new StreamableHttpTransport({
              url: entry.config.url, maxMessageBytes: 1024 * 1024,
              fetch: (input, init) => fetch(input, { ...init, redirect: 'error' }),
            });
          },
        }),
      ],
    });
    await loader.reload();
    if (loader.getExtensions().errors.length) throw new Error('Platform extensions failed to load');
    this.loader = loader;
  }

  getExtensions = () => this.loader.getExtensions();
  getSkills = () => this.loader.getSkills();
  getPrompts = () => this.loader.getPrompts();
  getThemes = () => this.loader.getThemes();
  getAgentsFiles = () => this.loader.getAgentsFiles();
  getSystemPrompt = () => undefined;
  getSystemPromptSource = () => undefined;
  getAppendSystemPrompt = () => [];
  getAppendSystemPromptSources = () => [];
  extendResources = () => {}; // Platform extensions may not extend immutable package resources.
}
