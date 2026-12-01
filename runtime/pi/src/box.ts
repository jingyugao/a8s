import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { Fault, object, sha256, type Version } from './protocol.ts';

const RPC_TIMEOUT_MS = 10_000;
const QUERY_WINDOW_MS = 5_000;
const MAX_REPLY = 12 * 1024 * 1024; // Box's default 8 MiB file limit plus base64/JSON.
const MAX_OUTPUT = 256 * 1024;

export interface BoxOptions {
  endpoint: string;
  token: string;
  workspaceId: string;
  boxId?: string;
  epoch?: number;
  /** Box may materialize the digest under a different local mount. */
  contentRoot?: string;
}

export interface ToolScope {
  runId: string;
  sessionId: string;
  version: Version;
  toolCallId: string;
  executionSubmitted?: (executionId: string) => void;
  beforeDispatch?: (dispatch: ToolDispatch) => Promise<void>;
  unknown: (executionId?: string) => void;
}

export interface ToolDispatch {
  id: string;
  toolCallId: string;
  kind: 'execute' | `file.${string}`;
  timeoutSeconds: number;
}

export class BoxError extends Error {
  readonly status: number;
  readonly rejected: boolean;
  constructor(status: number, rejected: boolean) {
    super(`Box request failed (${status})`);
    this.status = status;
    this.rejected = rejected;
  }
}

function wireObject(value: unknown): Record<string, unknown> {
  try {
    return object(value);
  } catch {
    throw new Error('Invalid Box response');
  }
}

async function* chunks(response: Response, maxBytes: number): AsyncGenerator<Buffer> {
  if (!response.body) return;
  const reader = response.body.getReader();
  try {
    let total = 0;
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return;
      total += value.byteLength;
      if (total > maxBytes) throw new Error('Box response exceeds size limit');
      yield Buffer.from(value);
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

async function* records(response: Response): AsyncGenerator<Record<string, unknown>> {
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let pending = '';
  for await (const chunk of chunks(response, MAX_REPLY)) {
    pending += decoder.decode(chunk, { stream: true });
    let start = 0;
    for (let end = pending.indexOf('\n'); end !== -1; end = pending.indexOf('\n', start)) {
      if (end - start > 2 * 1024 * 1024) throw new Error('Box output line exceeds size limit');
      const line = pending.slice(start, end).trim();
      start = end + 1;
      if (line) yield wireObject(JSON.parse(line));
    }
    pending = pending.slice(start);
    if (pending.length > 2 * 1024 * 1024) throw new Error('Box output line exceeds size limit');
  }
  // An incomplete final frame does not acknowledge an execution result.
  if ((pending + decoder.decode()).trim()) throw new Error('Incomplete Box output frame');
}

function terminal(record: Record<string, unknown>): { exitCode: number | null; reason: string } | undefined {
  const status = record.status ?? record.type;
  if (typeof status !== 'string' || !['completed', 'failed', 'cancelled', 'timed_out', 'outcome_unknown'].includes(status)) return;
  if (status === 'completed' && typeof record.exitCode !== 'number') throw new Error('Invalid Box exit status');
  const exitCode = record.exitCode ?? null;
  if (exitCode !== null && (typeof exitCode !== 'number' || !Number.isInteger(exitCode))) throw new Error('Invalid Box exit code');
  return { exitCode, reason: status };
}

export interface ExecuteInput {
  command: string;
  cwd: string;
  timeoutSeconds?: number;
  signal?: AbortSignal;
  onData: (data: Buffer) => void;
}

export class HttpBoxClient {
  readonly options: BoxOptions;
  constructor(options: BoxOptions) {
    this.options = options;
  }

  private async request(path: string, body?: object, scope?: ToolScope, signal?: AbortSignal, key?: string): Promise<Response> {
    const { endpoint, token, workspaceId, boxId, epoch } = this.options;
    const headers = new Headers({ authorization: `Bearer ${token}`, 'x-a8s-workspace-id': workspaceId });
    if (boxId) headers.set('x-a8s-box-id', boxId);
    if (epoch !== undefined) headers.set('x-a8s-binding-epoch', String(epoch));
    if (scope) {
      headers.set('x-a8s-session-id', scope.sessionId);
      headers.set('x-a8s-run-id', scope.runId);
      headers.set('x-a8s-tool-call-id', encodeURIComponent(scope.toolCallId));
      headers.set('x-a8s-agent-version-id', scope.version.id);
      headers.set('x-a8s-agent-version-digest', scope.version.digest);
    }
    if (key) headers.set('x-a8s-request-key', key);
    if (body !== undefined) headers.set('content-type', 'application/json');
    const response = await fetch(`${endpoint}${path}`, {
      method: body === undefined ? 'GET' : 'POST', headers, signal,
      body: body === undefined ? undefined : JSON.stringify(body), redirect: 'error',
    });
    if (!response.ok) {
      // Box reports record_capacity before it accepts an execution. Other 503s can be ambiguous.
      const mayBeCapacityRejection = path === '/v1/execute' && response.status === 503;
      let rejected = false;
      if (mayBeCapacityRejection || (response.status >= 400 && response.status < 500 && response.status !== 408)) {
        try {
          const data: Buffer[] = [];
          for await (const chunk of chunks(response, 8192)) data.push(chunk);
          const error = wireObject(wireObject(JSON.parse(Buffer.concat(data).toString('utf8'))).error);
          rejected = mayBeCapacityRejection ? error.code === 'record_capacity' : typeof error.code === 'string' && !!error.code;
        } catch { /* Treat the result as unconfirmed. */ }
      } else {
        await response.body?.cancel().catch(() => {});
      }
      throw new BoxError(response.status, rejected);
    }
    return response;
  }

  private async json(path: string, body?: object, scope?: ToolScope, signal?: AbortSignal, key?: string) {
    const timeout = AbortSignal.timeout(RPC_TIMEOUT_MS);
    const response = await this.request(path, body, scope, signal ? AbortSignal.any([timeout, signal]) : timeout, key);
    const data: Buffer[] = [];
    for await (const chunk of chunks(response, MAX_REPLY)) data.push(chunk);
    return data.length ? wireObject(JSON.parse(Buffer.concat(data).toString('utf8'))) : {};
  }

  async health(): Promise<void> {
    const response = await this.request('/healthz', undefined, undefined, AbortSignal.timeout(RPC_TIMEOUT_MS));
    await response.body?.cancel();
  }

  async sync(version: Version): Promise<void> {
    const root = this.options.contentRoot;
    const receipt = await this.json('/v1/versions/sync', {
      workspaceId: this.options.workspaceId,
      version: root ? { ...version, sourcePath: `${root}/versions/${version.digest}` } : version,
    });
    if (receipt.id !== version.id || receipt.digest !== version.digest || receipt.status !== 'available' ||
        receipt.path !== `/agent/versions/${version.digest}`) {
      throw new Error('Invalid Box version sync receipt');
    }
  }

  async file(operation: string, body: object, scope: ToolScope, signal?: AbortSignal, mutation = false) {
    signal?.throwIfAborted();
    const key = sha256(JSON.stringify([this.options.workspaceId, scope.runId, scope.toolCallId, operation, body]));
    if (mutation && scope.beforeDispatch) {
      await scope.beforeDispatch({
        id: randomUUID(), toolCallId: scope.toolCallId, kind: `file.${operation}`, timeoutSeconds: RPC_TIMEOUT_MS / 1000,
      });
      signal?.throwIfAborted();
    }
    try {
      // Once a mutation is dispatched, allow it to acknowledge even if Pi is cancelled.
      return await this.json(`/v1/files/${operation}`, body, scope, mutation ? undefined : signal, key);
    } catch (error) {
      if (mutation && (!(error instanceof BoxError) || !error.rejected)) {
        scope.unknown();
        throw new Error('Box write outcome is unknown');
      }
      if (error instanceof BoxError) throw error;
      signal?.throwIfAborted();
      throw new Error('Box file request failed');
    }
  }

  getExecution(executionId: string, scope: ToolScope, signal?: AbortSignal) {
    return this.json(`/v1/executions/${encodeURIComponent(executionId)}`, undefined, scope, signal);
  }

  cancelExecution(executionId: string, scope: ToolScope, signal?: AbortSignal) {
    return this.json(`/v1/executions/${encodeURIComponent(executionId)}/cancel`, {}, scope, signal);
  }

  async execute(input: ExecuteInput, scope: ToolScope): Promise<{ exitCode: number | null }> {
    if (!input.command.trim() || Buffer.byteLength(input.command) > 64 * 1024 || input.command.includes('\0')) {
      throw new Error('Invalid Box command');
    }
    const timeout = input.timeoutSeconds ?? 60;
    if (!Number.isFinite(timeout) || timeout < 1 || timeout > 600) throw new Error('Invalid Box timeout (1–600 seconds)');
    const timeoutSeconds = Math.ceil(timeout);
    if (input.signal?.aborted) throw new Error('aborted');
    const executionId = `a8s-pi-v1-${Date.now()}-${randomUUID()}`;
    const key = sha256(JSON.stringify([this.options.workspaceId, scope.runId, scope.toolCallId, executionId]));
    if (scope.beforeDispatch) {
      await scope.beforeDispatch({ id: executionId, toolCallId: scope.toolCallId, kind: 'execute', timeoutSeconds });
      input.signal?.throwIfAborted();
    }
    const deadline = AbortSignal.timeout((timeoutSeconds + 5) * 1000);
    const signal = input.signal ? AbortSignal.any([input.signal, deadline]) : deadline;
    let result: ReturnType<typeof terminal>;
    let outputBytes = 0;
    let lastSequence = 1;
    const output = (record: Record<string, unknown>) => {
      if (typeof record.sequence === 'number') {
        if (!Number.isSafeInteger(record.sequence) || record.sequence <= lastSequence) return;
        lastSequence = record.sequence;
      }
      if (outputBytes >= MAX_OUTPUT) return;
      const encoded = record.contentBase64;
      const data = typeof encoded === 'string' ? Buffer.from(encoded, 'base64')
        : Buffer.from(typeof record.data === 'string' ? record.data : '');
      const retained = data.subarray(0, MAX_OUTPUT - outputBytes);
      outputBytes += retained.length;
      if (retained.length) input.onData(retained);
      if (outputBytes === MAX_OUTPUT) input.onData(Buffer.from('\n[Harness output limit reached]\n'));
    };
    const acceptTerminal = (record: Record<string, unknown>, recovered = false) => {
      if (record.executionId !== undefined && record.executionId !== executionId) throw new Error('Unexpected Box execution ID');
      const done = terminal(record);
      if (!done) return;
      if (recovered && Array.isArray(record.output)) for (const chunk of record.output) output(wireObject(chunk));
      if (record.truncated === true) input.onData(Buffer.from('\n[Box output truncated]\n'));
      return done;
    };
    let submitted = false;
    scope.executionSubmitted?.(executionId);
    try {
      const response = await this.request('/v1/execute', { executionId, command: input.command, cwd: input.cwd, env: {}, timeoutSeconds }, scope, signal, key);
      submitted = true;
      for await (const record of records(response)) {
        if (record.executionId !== undefined && record.executionId !== executionId) throw new Error('Unexpected Box execution ID');
        if (record.type === 'output') output(record);
        else if (record.type === 'completed') {
          result = acceptTerminal(record);
          if (result) break;
        }
      }
    } catch (error) {
      if (!submitted && error instanceof BoxError && error.rejected) throw error;
      // A broken stream or an ambiguous HTTP failure is never a reason to resend Execute.
    }
    if (!result) {
      const recovery = AbortSignal.timeout(QUERY_WINDOW_MS);
      let cancelSent = false;
      do {
        try {
          if (signal.aborted && !cancelSent) {
            cancelSent = true;
            try { result = acceptTerminal(await this.cancelExecution(executionId, scope, AbortSignal.timeout(2000)), true); }
            catch { /* Query the original ID below even if cancel could not be acknowledged. */ }
          }
          const lookup = signal.aborted ? recovery : AbortSignal.any([recovery, signal]);
          if (!result) result = acceptTerminal(await this.getExecution(executionId, scope, lookup), true);
          if (result) break;
        } catch (error) {
          if (error instanceof BoxError && error.status !== 404 && error.status < 500) break;
        }
        if (!recovery.aborted) await delay(150);
      } while (!recovery.aborted || (signal.aborted && !cancelSent));
      if (result && !outputBytes) input.onData(Buffer.from(`[Recovered Box execution status: ${executionId}; no retained output]\n`));
    }
    if (!result || result.reason === 'outcome_unknown') {
      scope.unknown(executionId);
      throw new Error(`Box execution outcome is unknown (${executionId})`);
    }
    if (input.signal?.aborted) throw new Error('aborted');
    if (result.reason === 'timed_out' || deadline.aborted) throw new Error(`timeout:${timeoutSeconds}`);
    if (result.reason === 'cancelled') throw new Error('aborted');
    return { exitCode: result.exitCode };
  }
}

export function boxFault(error: unknown): Fault {
  const code = error instanceof BoxError ? ` (HTTP ${error.status})` : '';
  return new Fault(502, 'BOX_UNAVAILABLE', `Box request failed${code}`);
}
