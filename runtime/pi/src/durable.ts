import { resolve } from 'node:path';
import type { Readable, Writable } from 'node:stream';
import type { BoxOptions, ToolDispatch } from './box.ts';
import type { StructuredEntry } from './context-adapter.ts';
import { Harness, type DurableResult } from './harness.ts';
import type { SessionFactory } from './pi-session.ts';
import { bad, bearer, Fault, id, localPath, object, origin, string, version, type Event, type Version } from './protocol.ts';

const MAX_INPUT_LINE_BYTES = 2 * 1024 * 1024;
const MAX_OUTPUT_QUEUE_BYTES = 2 * 1024 * 1024;
const EVENT_TYPES = new Set([
  'message.delta', 'message.completed', 'usage.recorded', 'tool.started',
  'tool.output', 'tool.completed', 'tool.outcome_unknown', 'session.compacted',
]);

interface RunInput {
  workspaceId: string;
  sessionId: string;
  runId: string;
  requestKey: string;
  text: string;
  version: Version;
  box: Omit<BoxOptions, 'workspaceId'>;
  contentRoot: string;
  stateDir: string;
  restoreLeaf?: string | null;
  recoveryNote?: string;
  contextEntries?: StructuredEntry[];
}

function parseContextEntries(value: unknown): StructuredEntry[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) throw bad('contextEntries must be an array');
  return value.map((item) => {
    const e = object(item, 'context entry');
    if (typeof e.role !== 'string' || typeof e.entryType !== 'string' || typeof e.content !== 'object' || e.content === null) {
      throw bad('Invalid context entry');
    }
    return { role: e.role, entryType: e.entryType, content: e.content as Record<string, unknown> };
  });
}

function runInput(input: unknown): RunInput {
  const value = object(input, 'run input');
  const box = object(value.box, 'Box binding');
  if (typeof box.epoch !== 'number' || !Number.isSafeInteger(box.epoch) || box.epoch < 1) {
    throw bad('Invalid Box binding epoch');
  }
  const boxContentRoot = box.contentRoot === undefined ? undefined : localPath(box.contentRoot, 'Box contentRoot');
  if (boxContentRoot !== undefined && (boxContentRoot === '/' || resolve(boxContentRoot) !== boxContentRoot)) {
    throw bad('Invalid Box contentRoot');
  }
  return {
    workspaceId: id(value.workspaceId, 'workspaceId'),
    sessionId: id(value.sessionId, 'sessionId'),
    runId: id(value.runId, 'runId'),
    requestKey: string(value.requestKey, 'requestKey', 256),
    text: string(value.text, 'text', 128 * 1024),
    version: version(value.version),
    box: {
      endpoint: origin(box.endpoint, 'Box endpoint'),
      token: bearer(box.token, 'Box token'),
      boxId: id(box.boxId, 'Box id'),
      epoch: box.epoch,
      contentRoot: boxContentRoot,
    },
    contentRoot: resolve(localPath(value.contentRoot, 'contentRoot')),
    stateDir: resolve(localPath(value.stateDir, 'stateDir')),
    restoreLeaf: value.restoreLeaf == null ? value.restoreLeaf : id(value.restoreLeaf, 'Pi leaf'),
    recoveryNote: value.recoveryNote === undefined ? undefined : string(value.recoveryNote, 'recoveryNote', 32 * 1024),
    contextEntries: parseContextEntries(value.contextEntries),
  };
}

export type DurableOutputFrame =
  | { type: 'event'; event: Pick<Event, 'type' | 'payload'> }
  | { type: 'dispatch'; dispatch: ToolDispatch }
  | ({ type: 'result' } & DurableResult);

type PendingDispatch = { resolve: () => void; reject: (error: Error) => void };

class RunChannel {
  private readonly input: Readable;
  private readonly output: Writable;
  private readonly abort = new AbortController();
  private readonly pending = new Map<string, PendingDispatch>();
  private resolveStart!: (value: RunInput) => void;
  private rejectStart!: (error: Error) => void;
  private started = false;
  private line = '';
  readonly start = new Promise<RunInput>((resolve, reject) => {
    this.resolveStart = resolve;
    this.rejectStart = reject;
  });

  constructor(input: Readable, output: Writable) {
    this.input = input;
    this.output = output;
    input.setEncoding('utf8');
    input.on('data', this.receive);
    input.on('end', this.cancel);
    input.on('close', this.cancel);
    input.on('error', this.cancel);
    output.on('close', this.cancel);
    output.on('error', this.cancel);
  }

  get signal() { return this.abort.signal; }

  cancel = () => {
    if (this.signal.aborted) return;
    const error = new Error('Durable Run cancelled');
    this.abort.abort(error);
    this.rejectStart(error);
    for (const pending of this.pending.values()) pending.reject(error);
  };

  private receive = (chunk: string) => {
    try {
      let start = 0;
      while (!this.signal.aborted) {
        const end = chunk.indexOf('\n', start);
        this.line += chunk.slice(start, end < 0 ? undefined : end);
        if (Buffer.byteLength(this.line) > MAX_INPUT_LINE_BYTES) throw bad('Durable frame too large');
        if (end < 0) break;
        const frame = object(JSON.parse(this.line), 'durable frame');
        this.line = '';
        start = end + 1;
        this.receiveFrame(frame);
      }
    } catch {
      if (!this.started) this.rejectStart(bad('Invalid durable run frame'));
      this.cancel();
    }
  };

  private receiveFrame(frame: Record<string, unknown>) {
    if (!this.started && frame.type === 'run') {
      const input = runInput(frame.input);
      this.started = true;
      this.resolveStart(input);
      return;
    }
    if (frame.type === 'cancel') {
      this.cancel();
      return;
    }
    if (frame.type !== 'dispatch_ack' || typeof frame.id !== 'string' || typeof frame.ok !== 'boolean') {
      throw bad('Invalid durable frame');
    }
    const pending = this.pending.get(frame.id);
    if (!pending) throw bad('Unknown dispatch acknowledgement');
    this.pending.delete(frame.id);
    if (frame.ok) pending.resolve();
    else {
      pending.reject(new Error('Tool dispatch was denied'));
      this.cancel();
    }
  }

  private write(frame: DurableOutputFrame, callback?: (error?: Error | null) => void) {
    const data = JSON.stringify(frame) + '\n';
    if (this.output.destroyed || this.output.writableEnded ||
        this.output.writableLength + Buffer.byteLength(data) > MAX_OUTPUT_QUEUE_BYTES) {
      this.cancel();
      throw new Error('Durable output unavailable');
    }
    this.output.write(data, callback);
  }

  async beforeDispatch(dispatch: ToolDispatch) {
    this.signal.throwIfAborted();
    try {
      await new Promise<void>((resolve, reject) => {
        this.pending.set(dispatch.id, { resolve, reject });
        this.write({ type: 'dispatch', dispatch });
      });
      this.signal.throwIfAborted();
    } finally {
      this.pending.delete(dispatch.id);
    }
  }

  event({ type, payload }: Event) {
    if (!EVENT_TYPES.has(type) || payload.role === 'user') return;
    this.write({ type: 'event', event: { type, payload } });
  }

  result(result: DurableResult) {
    return new Promise<void>((resolve, reject) => {
      this.write({ type: 'result', ...result }, (error) => error ? reject(error) : resolve());
    });
  }

  close() {
    this.cancel();
    this.input.off('data', this.receive);
    this.input.off('end', this.cancel);
    this.input.off('close', this.cancel);
    this.input.off('error', this.cancel);
    this.input.pause();
    this.output.off('close', this.cancel);
    this.output.off('error', this.cancel);
  }
}

const unavailable: DurableResult = { status: 'outcome_unknown', code: 'HARNESS_UNAVAILABLE', quiescent: false };

export async function runDurablePipe(input: Readable, output: Writable, sessionFactory: SessionFactory, redact?: readonly string[]) {
  const channel = new RunChannel(input, output);
  let harness: Harness | undefined;
  let result: DurableResult;
  try {
    const run = await channel.start;
    const { workspaceId, contentRoot, stateDir: sessionRoot, box, restoreLeaf, recoveryNote, contextEntries } = run;
    harness = new Harness({
      contentRoot, sessionRoot, sessionFactory, redact,
      durable: {
        restoreLeaf, recoveryNote, beforeDispatch: (dispatch) => channel.beforeDispatch(dispatch),
        onEvent: (event) => channel.event(event),
        structured: contextEntries ? { contextEntries } : undefined,
      },
    });
    await harness.prepare({ workspaceId, contentRoot, sessionRoot, box });
    result = await harness.runDurable(run, run.version, channel.signal);
  } catch (error) {
    if (error instanceof Fault) result = { status: 'failed', code: error.code, quiescent: true };
    else if (channel.signal.aborted) result = { status: 'cancelled', code: 'CANCEL_REQUESTED', quiescent: true };
    else result = { status: 'failed', code: 'HARNESS_SETUP_FAILED', quiescent: true };
  }
  try {
    try { await harness?.shutdown(); }
    catch { if (result.quiescent) result = unavailable; }
    await channel.result(result);
  } finally {
    channel.close();
  }
}
