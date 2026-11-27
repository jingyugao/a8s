import { posix } from 'node:path';
import {
  createBashToolDefinition, createEditToolDefinition, createFindToolDefinition, createGrepToolDefinition,
  createLsToolDefinition, createReadToolDefinition, createWriteToolDefinition, truncateHead,
  type ToolDefinition,
} from '@earendil-works/pi-coding-agent';
import { BoxError, type HttpBoxClient, type ToolScope } from './box.ts';
import { sha256 } from './protocol.ts';

export const WORKSPACE_CWD = '/workspace';
const MAX_RESULTS = 1_000;
const MAX_WRITE_BYTES = 8 * 1024 * 1024;
const within = (root: string, path: string) => path === root || path.startsWith(`${root}/`);

/** A logical POSIX path; Box independently enforces realpath/symlink confinement. */
export function remotePath(input: string, scope: ToolScope, writable = false): string {
  const path = input.replace(/^@/, '').replace(/[\u00A0\u2002-\u200B\u202F\u205F\u3000]/g, ' ');
  if (!path || Buffer.byteLength(path) > 4096 || /[\x00-\x1f\x7f\\]/.test(path) || path.startsWith('~') ||
      path.split('/').some((part) => part === '..' || Buffer.byteLength(part) > 255)) {
    throw new Error('Invalid Box path');
  }
  const logicalVersion = `/agent/versions/${scope.version.digest}`;
  // Local Pi sees native content paths; Box sees the common read-only logical mount.
  const absolute = posix.resolve(WORKSPACE_CWD, path);
  const mapped = within(scope.version.sourcePath, absolute)
    ? logicalVersion + absolute.slice(scope.version.sourcePath.length) : absolute;
  if (!within(WORKSPACE_CWD, mapped) && (writable || !within(logicalVersion, mapped))) {
    throw new Error('Path is outside the authorized Box roots');
  }
  return mapped;
}

// Keep Pi's paths logical; Box's wire contract uses paths relative to its
// configured WorkRoot. Version paths are already read-only Box aliases.
function boxPath(path: string): string {
  if (path === WORKSPACE_CWD) return '.';
  return path.startsWith(`${WORKSPACE_CWD}/`) ? path.slice(WORKSPACE_CWD.length + 1) : path;
}

function limit(value: number | undefined, fallback = MAX_RESULTS): number {
  return Math.min(MAX_RESULTS, Math.max(1, Math.floor(value ?? fallback)));
}

function fileBuffer(data: Record<string, unknown>): Buffer {
  if (typeof data.contentBase64 !== 'string') throw new Error('Invalid Box file content');
  return Buffer.from(data.contentBase64, 'base64');
}

function isDirectory(data: Record<string, unknown>): boolean {
  if (typeof data.isDirectory === 'boolean') return data.isDirectory;
  return data.type === 'directory' || data.kind === 'directory';
}

function listing(input: unknown): Array<{ name: string; dir?: boolean }> {
  if (!Array.isArray(input)) throw new Error('Invalid Box directory listing');
  return input.slice(0, MAX_RESULTS + 1).map((item: unknown) => {
    const entry = typeof item === 'string' ? { name: item.replace(/\/$/, ''), dir: item.endsWith('/') ? true : undefined }
      : item && typeof item === 'object' && 'name' in item ? { name: item.name, dir: isDirectory(item as Record<string, unknown>) } : {};
    if (typeof entry.name !== 'string' || !entry.name || /[\/\\\x00-\x1f]/.test(entry.name) || ['.', '..'].includes(entry.name)) {
      throw new Error('Invalid Box directory entry');
    }
    return { name: entry.name, dir: entry.dir };
  });
}

// Pi validates each heterogeneous tool schema before dispatching its typed execute hook.
function withExecute<T extends ToolDefinition<any, any>>(
  tool: T, execute: NoInfer<T['execute']>, presentation?: Partial<Pick<ToolDefinition, 'promptSnippet' | 'description'>>,
): T {
  return { ...tool, ...presentation, execute };
}

export function createRemoteTools(box: HttpBoxClient, scopeFor: (toolCallId: string) => ToolScope): ToolDefinition<any, any>[] {
  const cwd = WORKSPACE_CWD;
  // Fresh operations per invocation carry the immutable run/tool scope across parallel codemode calls.
  const path = (input: string, scope: ToolScope, writable = false) => remotePath(input, scope, writable);
  const read = (p: string, scope: ToolScope, signal?: AbortSignal) => box.file('read', { path: boxPath(p) }, scope, signal);
  const write = (p: string, content: string, scope: ToolScope, signal?: AbortSignal, expectedDigest?: string) => {
    if (Buffer.byteLength(content) > MAX_WRITE_BYTES) throw new Error('Box write exceeds size limit');
    return box.file('write', { path: boxPath(p), contentBase64: Buffer.from(content).toString('base64'), expectedDigest }, scope, signal, true).then(() => {});
  };
  const stat = (p: string, scope: ToolScope, signal?: AbortSignal) => box.file('stat', { path: boxPath(p) }, scope, signal);
  const exists = async (p: string, scope: ToolScope, signal?: AbortSignal) => {
    try { await stat(p, scope, signal); return true; }
    catch (error) { if (error instanceof BoxError && error.status === 404) return false; throw error; }
  };

  return [
    withExecute(createReadToolDefinition(cwd), (id, args, signal, update, ctx) => {
        const scope = scopeFor(id);
        const target = path(args.path, scope);
        let data: Promise<Record<string, unknown>> | undefined;
        const fetchData = () => data ??= read(target, scope, signal);
        return createReadToolDefinition(cwd, { operations: {
          access: () => box.file('access', { path: boxPath(target) }, scope, signal).then(() => {}),
          detectImageMimeType: async () => {
            const { mimeType } = await fetchData();
            return typeof mimeType === 'string' && /^image\/(jpeg|png|gif|webp|bmp)$/.test(mimeType) ? mimeType : undefined;
          },
          readFile: async () => fileBuffer(await fetchData()),
        } }).execute(id, { ...args, path: target }, signal, update, ctx);
    }),
    withExecute(createWriteToolDefinition(cwd), (id, args, signal, update, ctx) => {
        const scope = scopeFor(id);
        const target = path(args.path, scope, true);
        if (Buffer.byteLength(args.content) > MAX_WRITE_BYTES) throw new Error('Box write exceeds size limit');
        return createWriteToolDefinition(cwd, { operations: {
          mkdir: (dir) => box.file('mkdir', { path: boxPath(path(dir, scope, true)) }, scope, signal, true).then(() => {}),
          writeFile: (_p, content) => write(target, content, scope, signal),
        } }).execute(id, { ...args, path: target }, signal, update, ctx);
    }),
    withExecute(createEditToolDefinition(cwd), (id, args, signal, update, ctx) => {
        const scope = scopeFor(id);
        const target = path(args.path, scope, true);
        let digest: string | undefined;
        return createEditToolDefinition(cwd, { operations: {
          access: () => box.file('access', { path: boxPath(target), writable: true }, scope, signal).then(() => {}),
          readFile: async () => {
            const data = fileBuffer(await read(target, scope, signal));
            digest = `sha256:${sha256(data)}`;
            return data;
          },
          writeFile: (_p, content) => write(target, content, scope, signal, digest),
        } }).execute(id, { ...args, path: target }, signal, update, ctx);
    }),
    withExecute(createBashToolDefinition(cwd, { exposeSessionEnvironment: false }), (id, args, signal, update, ctx) => {
        const scope = scopeFor(id);
        return createBashToolDefinition(cwd, { exposeSessionEnvironment: false, operations: {
          exec: (command, _cwd, options) => box.execute({ ...options, command, cwd: boxPath(cwd), timeoutSeconds: options.timeout }, scope),
        } }).execute(id, args, signal, update, ctx);
    }),
    withExecute(createFindToolDefinition(cwd), async (id, args, signal, update, ctx) => {
      const scope = scopeFor(id);
      const target = path(args.path ?? '.', scope);
      let truncated = false;
      const result = await createFindToolDefinition(cwd, { operations: {
        exists: () => exists(target, scope, signal),
        glob: async (pattern, _cwd, { ignore, limit }) => {
          const data = await box.file('glob', { pattern: pattern.replace(/^(?:\.\/)+/, ''), cwd: boxPath(target), ignore,
            limit: Math.min(MAX_RESULTS, limit) }, scope, signal);
          truncated = data.truncated === true;
          const paths = data.paths;
          if (!Array.isArray(paths) || !paths.every((p) => typeof p === 'string')) throw new Error('Invalid Box glob response');
          return paths.slice(0, limit);
        },
      } }).execute(id, { ...args, path: target, limit: limit(args.limit) }, signal, update, ctx);
      return truncated ? { ...result, content: [...result.content, { type: 'text', text: '[Box search results truncated]' }] } : result;
    }, { promptSnippet: 'Find files by glob pattern in Box',
      description: 'Find files by glob pattern in Box. Results are relative to the search path; Box applies its own ignore rules and limits.' }),
    withExecute(createLsToolDefinition(cwd), async (id, args, signal, update, ctx) => {
        const scope = scopeFor(id);
        const target = path(args.path ?? '.', scope);
        const max = limit(args.limit, 500);
        const known = new Map<string, boolean>();
        let base: Promise<Record<string, unknown>> | undefined;
        let truncated = false;
        const dirStat = () => base ??= stat(target, scope, signal);
        const result = await createLsToolDefinition(cwd, { operations: {
          exists: async () => {
            try { await dirStat(); return true; }
            catch (error) { if (error instanceof BoxError && error.status === 404) return false; throw error; }
          },
          stat: async (p) => {
            const entry = known.get(p);
            const dir = entry ?? isDirectory(await (p === target ? dirStat() : stat(path(p, scope), scope, signal)));
            return { isDirectory: () => dir };
          },
          readdir: async () => {
            const data = await box.file('list', { path: boxPath(target), limit: Math.min(MAX_RESULTS, max + 1) }, scope, signal);
            truncated = data.truncated === true;
            return listing(data.entries).map(({ name, dir }) => {
              if (dir !== undefined) known.set(posix.join(target, name), dir);
              return name;
            });
          },
        } }).execute(id, { path: target, limit: max }, signal, update, ctx);
        return truncated ? { ...result, content: [...result.content, { type: 'text', text: '[Box directory listing truncated]' }] } : result;
    }),
    withExecute(createGrepToolDefinition(cwd), async (id, args, signal) => {
        const scope = scopeFor(id);
        const target = path(args.path ?? '.', scope);
        const result = await box.file('grep', { ...args, path: boxPath(target), limit: limit(args.limit, 100),
          context: args.context === undefined ? undefined : Math.min(10, Math.max(0, Math.floor(args.context))) }, scope, signal);
        let raw = result.output ?? result.text;
        if (raw === undefined && Array.isArray(result.matches)) {
          raw = result.matches.map((match: unknown) => {
            if (typeof match === 'string') return match;
            if (match && typeof match === 'object' && 'path' in match && 'text' in match && typeof match.path === 'string' && typeof match.text === 'string') {
              const row = match as Record<string, unknown>;
              const line = typeof row.line === 'number' ? row.line : undefined;
              const before = Array.isArray(row.before) ? row.before : [];
              const after = Array.isArray(row.after) ? row.after : [];
              const context = (lines: unknown[], start: number) => lines.filter((text): text is string => typeof text === 'string')
                .map((text, i) => `${match.path}-${start + i}-${text}`);
              if (line === undefined) return `${match.path}: ${match.text}`;
              return [...context(before, line - before.length), `${match.path}:${line}:${match.text}`, ...context(after, line + 1)].join('\n');
            }
            throw new Error('Invalid Box grep match');
          }).join('\n');
        }
        if (typeof raw !== 'string') throw new Error('Invalid Box grep response');
        const truncated = truncateHead(raw);
        const text = (truncated.content || 'No matches found') + (result.truncated === true || truncated.truncated ? '\n[Search results truncated]' : '');
        return { content: [{ type: 'text', text }], details: truncated.truncated ? { truncation: truncated } : undefined };
    }, { promptSnippet: 'Search file contents in Box',
      description: 'Search file contents in Box using regex or literal text. Supports glob filtering and up to 10 context lines.' }),
  ];
}
