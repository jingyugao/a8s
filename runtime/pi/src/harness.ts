import { randomUUID, timingSafeEqual } from 'node:crypto';
import { lstat, mkdir, realpath } from 'node:fs/promises';
import { join, resolve, sep } from 'node:path';
import { SessionManager, type AgentSessionEvent } from '@earendil-works/pi-coding-agent';
import { boxFault, HttpBoxClient, type BoxOptions, type ToolDispatch, type ToolScope } from './box.ts';
import { buildPiEntries, parsePiEntry, type StructuredEntry } from './context-adapter.ts';
import { Journal, syncFile, type RunState } from './journal.ts';
import { openManager, recoverLeaf, type SessionEngine, type SessionFactory } from './pi-session.ts';
import { WORKSPACE_CWD } from './remote-tools.ts';
import {
  active, bad, conflict, id, isNotFound, missing, sha256, unavailable,
  type Event, type Run, type RunStatus, type Version,
} from './protocol.ts';
import { loadMcpConfig, validateVersion } from './resources.ts';

interface Options {
  contentRoot: string;
  sessionRoot: string;
  sessionFactory: SessionFactory;
  mcpOrigins?: ReadonlySet<string>;
  redact?: readonly string[];
  durable?: {
    restoreLeaf?: string | null;
    recoveryNote?: string;
    beforeDispatch(dispatch: ToolDispatch): Promise<void>;
    onEvent(event: Event): void;
    // Structured v3 mode: rebuild Pi input from these entries via inMemory and
    // capture newly appended entries instead of reading a session file.
    structured?: { contextEntries: StructuredEntry[] };
  };
}

export interface DurableResult {
  status: Exclude<RunStatus, 'accepted' | 'running'>;
  code?: string;
  quiescent: boolean;
  leafId?: string | null;
  newEntries?: StructuredEntry[];
}

interface Prepare {
  workspaceId: string;
  box: Omit<BoxOptions, 'workspaceId'>;
  contentRoot: string;
  sessionRoot: string;
}

type Start = Pick<Run, 'workspaceId' | 'sessionId' | 'runId' | 'requestKey'> & { text: string };

type Slot = {
  id: string;
  initial: Version;
  version?: Version;
  engine?: SessionEngine;
  manager?: SessionManager;
  maintenance?: Promise<void>;
  run?: Execution;
};

type Execution = {
  state: RunState;
  version: Version;
  task?: Promise<void>;
  abort?: Promise<void>;
  prompting: boolean;
  cancelled: boolean;
  unknown: boolean;
  settled: boolean;
  abortedAtSettle: boolean;
  pendingTools: Set<string>;
  toolsSettled?: () => void;
  messageId?: string;
  closed: boolean;
  newEntries: StructuredEntry[];
  baselineEntries: number;
};

type Workspace = {
  id: string;
  box: HttpBoxClient;
  journal: Journal;
  sessionDir: string;
  agentDir: string;
  slots: Map<string, Slot>;
  verifiedOnBox: Set<string>;
};

function sameVersion(a: Version, b: Version) { return a.id === b.id && a.digest === b.digest && a.sourcePath === b.sourcePath; }
const inRoot = (root: string, path: string) => path === root || path.startsWith(root + sep);
const TRUNCATED = '\n[Event text truncated]';
const MAX_DURABLE_MESSAGE_BYTES = 128 * 1024;

async function checkDirectory(path: string) {
  if ((await realpath(path)) !== path || !(await lstat(path)).isDirectory()) throw bad('Expected a canonical directory');
}

async function journalSafe(path: string) {
  try {
    const stat = await lstat(path);
    if (!stat.isFile() || stat.nlink !== 1) throw new Error('Invalid journal file');
  } catch (error) {
    if (!isNotFound(error)) throw error;
  }
}

export class Harness {
  private readonly options: Options;
  private readonly egress: ReadonlySet<string>;
  private admin: Promise<unknown> = Promise.resolve();
  private workspace?: Workspace;
  private draining = false;
  private drained = false;
  private drainTask?: Promise<void>;
  private fatal = false;
  private unconfirmedToolWork = false;

  constructor(options: Options) {
    const contentRoot = resolve(options.contentRoot);
    const sessionRoot = resolve(options.sessionRoot);
    if (contentRoot === '/' || sessionRoot === '/' || inRoot(contentRoot, sessionRoot) || inRoot(sessionRoot, contentRoot) ||
        inRoot('/workspace', contentRoot) || inRoot('/workspace', sessionRoot)) {
      throw new Error('Harness needs distinct content and state roots outside the Workspace');
    }
    this.options = { ...options, contentRoot, sessionRoot };
    this.egress = options.mcpOrigins ?? new Set();
  }

  health() {
    const failed = this.fatal || this.workspace?.journal.failed === true;
    return { status: failed ? 'unavailable' : this.drained ? 'drained' : this.draining ? 'draining' : this.workspace ? 'ready' : 'unprepared' };
  }

  private serial<T>(task: () => Promise<T>): Promise<T> {
    const next = this.admin.then(task);
    this.admin = next.catch(() => {});
    return next;
  }

  private prepared(workspaceId?: string): Workspace {
    if (!this.workspace) throw unavailable('Workspace is not prepared');
    if (workspaceId !== undefined && this.workspace.id !== workspaceId) throw missing('Workspace not found');
    return this.workspace;
  }

  private admit() {
    if (this.draining || this.health().status === 'unavailable') throw unavailable('Harness admission is closed');
  }

  async prepare(input: Prepare) {
    return this.serial(async () => {
      this.admit();
      const { contentRoot, sessionRoot } = this.options;
      if (input.contentRoot !== contentRoot || input.sessionRoot !== sessionRoot) throw bad('Roots must match Harness configuration');
      if (this.workspace) {
        const old = this.workspace.box.options;
        const next = input.box;
        if (this.workspace.id !== input.workspaceId || old.endpoint !== next.endpoint || old.boxId !== next.boxId || old.epoch !== next.epoch || old.contentRoot !== next.contentRoot ||
            sha256(old.token) !== sha256(next.token)) throw conflict('Harness already has a Workspace and Box binding');
        return { workspaceId: this.workspace.id, status: 'ready' };
      }
      await checkDirectory(contentRoot);
      try {
        await checkDirectory(sessionRoot);
      } catch (error) {
        if (!isNotFound(error)) throw error;
        // Reject a missing state root behind a symlink before mkdir can write outside it.
        let ancestor = resolve(sessionRoot, '..');
        for (;;) {
          try { await checkDirectory(ancestor); break; }
          catch (error) { if (!isNotFound(error) || ancestor === '/') throw error; }
          ancestor = resolve(ancestor, '..');
        }
        await mkdir(sessionRoot, { recursive: true, mode: 0o700 });
        await checkDirectory(sessionRoot);
      }
      const sessionDir = join(sessionRoot, 'sessions');
      const agentDir = join(sessionRoot, 'pi-private');
      for (const dir of [sessionDir, agentDir]) {
        await mkdir(dir, { recursive: true, mode: 0o700 });
        await checkDirectory(dir);
      }
      const box = new HttpBoxClient({ ...input.box, workspaceId: input.workspaceId });
      try { await box.health(); } catch (error) { throw boxFault(error); }
      const path = join(sessionRoot, 'harness.jsonl');
      await journalSafe(path);
      const journal = new Journal(path, input.workspaceId);
      if (journal.workspaceId !== input.workspaceId) throw conflict('Session root belongs to another Workspace');
      if (this.options.durable && (journal.sessions.size || journal.runs.size)) throw conflict('Durable execution requires fresh local state');
      syncFile(sessionRoot);
      const ws: Workspace = { id: input.workspaceId, box, journal, sessionDir, agentDir, slots: new Map(), verifiedOnBox: new Set() };
      for (const [id, initial] of journal.sessions) ws.slots.set(id, { id, initial });
      // Capture tool uncertainty before writing recovery transitions. Never re-run an accepted input.
      const unconfirmed = new Map<string, Set<unknown>>();
      const unknown = new Set<string>();
      for (const event of journal.events) {
        if (!event.runId || !active(journal.runs.get(event.runId)!.run.status)) continue;
        if (event.type === 'tool.started') {
          const ids = unconfirmed.get(event.runId) ?? new Set();
          ids.add(event.payload.toolCallId);
          unconfirmed.set(event.runId, ids);
        }
        if (event.type === 'tool.completed') unconfirmed.get(event.runId)?.delete(event.payload.toolCallId);
        if (event.type === 'tool.outcome_unknown') unknown.add(event.runId);
      }
      for (const state of journal.runs.values()) {
        if (!active(state.run.status)) continue;
        if (state.leaf !== undefined) {
          const slot = this.slot(ws, state.run.sessionId);
          recoverLeaf(this.manager(ws, slot), state.leaf, state.run.runId);
        }
        this.transition(ws, state, unknown.has(state.run.runId) || unconfirmed.get(state.run.runId)?.size ? 'outcome_unknown' : 'interrupted', 'HARNESS_RESTART');
      }
      this.workspace = ws;
      return { workspaceId: ws.id, status: 'ready' };
    });
  }

  async sync(workspaceId: string, version: Version) {
    return this.serial(async () => {
      this.admit();
      const ws = this.prepared(workspaceId);
      this.assertImmutable(ws, version);
      await this.validate(version);
      await this.verifyBox(ws, version, true);
      this.activate(ws, version);
      for (const slot of ws.slots.values()) this.scheduleReload(ws, slot);
      return { workspaceId, agentVersionId: version.id, status: 'available' };
    });
  }

  async create(workspaceId: string, sessionId: string, version: Version) {
    id(sessionId, 'sessionId');
    return this.serial(async () => {
      this.admit();
      const ws = this.prepared(workspaceId);
      this.assertImmutable(ws, version);
      const existing = ws.slots.get(sessionId);
      if (existing) {
        if (!sameVersion(existing.initial, version)) throw conflict('Session already created with a different AgentVersion');
        return { workspaceId, sessionId, agentVersionId: version.id };
      }
      const desired = ws.journal.desired;
      if (desired && desired.id !== version.id) throw conflict('CreateSession requires the available AgentVersion');
      const slot: Slot = { id: sessionId, initial: version };
      await this.load(ws, slot, version);
      try {
        this.activate(ws, version);
        ws.journal.append({ kind: 'session', sessionId, version });
      } catch (error) { await slot.engine?.close(); throw error; }
      ws.slots.set(sessionId, slot);
      return { workspaceId, sessionId, agentVersionId: version.id };
    });
  }

  private activate(ws: Workspace, version: Version) {
    if (ws.journal.desired?.id === version.id) return;
    const event = ws.journal.event({ workspaceId: ws.id, agentVersionId: version.id }, 'agent.version_activated');
    ws.journal.append({ kind: 'version', version, event });
  }

  private async verifyBox(ws: Workspace, version: Version, force = false) {
    if (!force && ws.verifiedOnBox.has(version.digest)) return;
    try { await ws.box.sync(version); } catch (error) { throw boxFault(error); }
    ws.verifiedOnBox.add(version.digest);
  }

  private async validate(version: Version) {
    await validateVersion(this.options.contentRoot, version);
    await loadMcpConfig(version, this.egress, this.options.durable === undefined);
  }

  private assertImmutable(ws: Workspace, candidate: Version) {
    const known = ws.journal.versions.get(candidate.id);
    if (known && !sameVersion(known, candidate)) throw conflict('AgentVersion identity is immutable');
  }

  private slot(ws: Workspace, id: string): Slot {
    const slot = ws.slots.get(id);
    if (!slot) throw missing('Session not found');
    return slot;
  }

  private manager(ws: Workspace, slot: Slot) {
    const durable = this.options.durable;
    if (durable?.structured) {
      return slot.manager ??= SessionManager.inMemory(WORKSPACE_CWD, { id: slot.id }, buildPiEntries(durable.structured.contextEntries));
    }
    return slot.manager ??= openManager(ws.sessionDir, slot.id, durable && { leafId: durable.restoreLeaf });
  }

  private async load(ws: Workspace, slot: Slot, version: Version) {
    if (slot.engine && slot.version?.id === version.id) return;
    await this.validate(version);
    // A Box may have restarted too. Verify the materialization before using a resumed version.
    await this.verifyBox(ws, version);
    if (slot.engine) {
      if (!slot.engine.isIdle) throw new Error('Cannot reload a busy Pi session');
      try { await slot.engine.reload(version); }
      catch (error) {
        try { await slot.engine.close(); } finally { slot.engine = undefined; slot.version = undefined; }
        throw error;
      }
    } else {
      slot.engine = await this.options.sessionFactory({
        manager: this.manager(ws, slot), version, agentDir: ws.agentDir, box: ws.box, egress: this.egress,
        recoveryNote: this.options.durable?.recoveryNote,
        scopeFor: (toolCallId) => this.toolScope(ws, slot, toolCallId),
        onMcpUncertain: (toolCallId) => { if (slot.run) this.markUnknown(ws, slot, slot.run, toolCallId); },
      });
    }
    slot.version = version;
  }

  private scheduleReload(ws: Workspace, slot: Slot) {
    const version = ws.journal.desired;
    if (this.draining || this.health().status === 'unavailable' || !version || !slot.engine || slot.run || slot.maintenance || slot.version?.id === version.id) return;
    slot.maintenance = this.load(ws, slot, version)
      .catch(() => { /* The next admitted Run tries to load its pinned version and reports failure. */ })
      .finally(() => {
        slot.maintenance = undefined;
        if (ws.journal.desired?.id !== version.id) this.scheduleReload(ws, slot);
      });
  }

  start(input: Start) {
    const ws = this.prepared(input.workspaceId);
    const fingerprint = sha256(input.text);
    const key = JSON.stringify([input.sessionId, input.requestKey]);
    const original = ws.journal.keys.get(key);
    if (original) {
      const state = ws.journal.runs.get(original)!;
      if ((ws.journal.runs.has(input.runId) && input.runId !== original) || state.fingerprint !== fingerprint) {
        throw conflict('Request key already used with different input');
      }
      return state.run;
    }
    if (ws.journal.runs.has(input.runId)) throw conflict('Run ID already exists');
    this.admit();
    const slot = this.slot(ws, input.sessionId);
    if (slot.run) throw conflict('Session has an active Run');
    const version = ws.journal.desired ?? slot.initial;
    const run: Run = {
      workspaceId: ws.id, sessionId: slot.id, runId: input.runId, requestKey: input.requestKey,
      agentVersionId: version.id, status: 'accepted', createdAt: new Date().toISOString(),
    };
    const state = { run, fingerprint };
    this.saveRun(ws, state, 'run.accepted');
    const execution: Execution = {
      state, version, prompting: false, cancelled: false, unknown: false, settled: false, abortedAtSettle: false, pendingTools: new Set(), closed: false, newEntries: [], baselineEntries: 0,
    };
    slot.run = execution;
    execution.task = new Promise<void>((done) => setImmediate(done))
      .then(() => this.execute(ws, slot, execution, input.text))
      .catch(() => { this.fatal = true; }); // Journal/volume failure closes admission; never pretend a terminal status was persisted.
    return run;
  }

  async runDurable(input: Start, version: Version, signal: AbortSignal): Promise<DurableResult> {
    if (!this.options.durable) throw new Error('Durable execution is disabled');
    const cancelled: DurableResult = { status: 'cancelled', code: 'CANCEL_REQUESTED', quiescent: true };
    if (signal.aborted) return cancelled;
    await this.create(input.workspaceId, input.sessionId, version);
    if (signal.aborted) return cancelled;
    this.start(input);
    const ws = this.prepared(input.workspaceId);
    const slot = this.slot(ws, input.sessionId);
    const execution = slot.run!;
    const cancel = () => { this.cancel(input.runId); };
    signal.addEventListener('abort', cancel, { once: true });
    try { await execution.task; }
    finally { signal.removeEventListener('abort', cancel); }

    const run = this.get(input.runId);
    if (run.status === 'accepted' || run.status === 'running' || this.health().status === 'unavailable') {
      return { status: 'outcome_unknown', code: 'HARNESS_UNAVAILABLE', quiescent: false };
    }
    const structured = this.options.durable?.structured;
    let newEntries: StructuredEntry[] | undefined;
    if (structured) {
      // Regular message_end persistence appends without an entry_appended event.
      // Slice from the pre-prompt baseline so session setup entries are excluded.
      newEntries = this.manager(ws, slot).getEntries().slice(execution.baselineEntries).map(parsePiEntry);
    }
    return {
      status: run.status, code: run.outcome?.code, quiescent: run.status !== 'outcome_unknown',
      leafId: run.status === 'completed' && !structured ? this.manager(ws, slot).getLeafId() : undefined,
      newEntries,
    };
  }

  get(runId: string): Run {
    const run = this.prepared().journal.runs.get(runId)?.run;
    if (!run) throw missing('Run not found');
    return run;
  }

  cancel(runId: string): Run & { cancelRequested?: boolean } {
    const run = this.get(runId);
    if (!active(run.status)) return run;
    const ws = this.prepared();
    const slot = this.slot(ws, run.sessionId);
    const execution = slot.run;
    if (!execution || execution.state.run.runId !== runId) throw unavailable('Run is unavailable');
    execution.cancelled = true;
    this.requestAbort(slot, execution);
    return { ...run, cancelRequested: true };
  }

  events(workspaceId: string, after: number, limit: number) {
    const { events } = this.prepared(workspaceId).journal;
    if (after > events.length) throw bad('Cursor is beyond the event log');
    const page: Event[] = [];
    let bytes = 0;
    for (let i = after; i < events.length && page.length < limit; i++) {
      bytes += Buffer.byteLength(JSON.stringify(events[i])) + 1;
      if (page.length && bytes > 2 * 1024 * 1024) break;
      page.push(events[i]);
    }
    return { events: page, nextAfter: page.at(-1)?.id ?? after, hasMore: after + page.length < events.length };
  }

  boxQuiescence(workspaceId: string) {
    return this.serial(async () => {
      const ws = this.prepared(workspaceId);
      return { workspaceId, quiescent: this.health().status === 'ready' && !this.unconfirmedToolWork &&
        ![...ws.journal.runs.values()].some(({ run }) => active(run.status) || run.status === 'outcome_unknown') &&
        ![...ws.slots.values()].some(slot => slot.run || slot.maintenance) };
    });
  }

  drain(workspaceId: string) {
    const ws = this.prepared(workspaceId);
    return this.shutdown().then(() => ({ workspaceId: ws.id, status: 'drained' }));
  }

  shutdown() {
    this.draining = true;
    return this.drainTask ??= this.admin.then(async () => {
      const ws = this.workspace;
      if (ws) {
        await Promise.all([...ws.slots.values()].map((slot) => slot.run?.task ?? slot.maintenance));
        const results = await Promise.allSettled([...ws.slots.values()].map((slot) => slot.engine?.close()));
        if (results.some((r) => r.status === 'rejected')) this.fatal = true;
      }
      if (this.health().status === 'unavailable' || this.unconfirmedToolWork) throw unavailable('Harness cannot confirm quiescence');
      this.drained = true;
    });
  }

  private requestAbort(slot: Slot, execution: Execution) {
    if (!execution.prompting || execution.abort || slot.engine!.isIdle) return;
    execution.abort = slot.engine!.abort().catch(() => { this.fatal = true; });
  }

  private toolScope(ws: Workspace, slot: Slot, toolCallId: string): ToolScope {
    const activeRun = () => {
      const execution = slot.run;
      if (!execution?.prompting || execution.settled || execution.cancelled || execution.unknown || this.fatal) {
        throw new Error('No active Run for Box tool');
      }
      return execution;
    };
    const execution = activeRun();
    const { runId, sessionId } = execution.state.run;
    const durable = this.options.durable;
    return {
      runId, sessionId, version: execution.version, toolCallId,
      executionSubmitted: (executionId) => this.emit(ws, execution, 'tool.execution_submitted', { toolCallId, executionId }),
      beforeDispatch: durable && (async (dispatch) => {
        activeRun();
        await durable.beforeDispatch(dispatch);
        activeRun();
      }),
      unknown: (executionId) => this.markUnknown(ws, slot, execution, toolCallId, executionId),
    };
  }

  private markUnknown(ws: Workspace, slot: Slot, execution: Execution, toolCallId: string, executionId?: string) {
    if (execution.closed) return;
    execution.unknown = true;
    this.unconfirmedToolWork = true;
    try { this.emit(ws, execution, 'tool.outcome_unknown', { toolCallId, executionId }); }
    catch { this.fatal = true; }
    this.requestAbort(slot, execution);
  }

  private async execute(ws: Workspace, slot: Slot, execution: Execution, text: string) {
    let status: Exclude<RunStatus, 'accepted' | 'running'> = 'failed';
    let code: string | undefined;
    let stopReason: string | undefined;
    let unsubscribe: (() => void) | undefined;
    const runId = execution.state.run.runId;
    try {
      await slot.maintenance;
      if (execution.cancelled) return;
      if (this.health().status === 'unavailable') throw new Error('Harness journal unavailable');
      await this.load(ws, slot, execution.version);
      if (execution.cancelled) return;
      if (this.health().status === 'unavailable') throw new Error('Harness journal unavailable');
      const manager = this.manager(ws, slot);
      const sessionFile = manager.getSessionFile();
      if (sessionFile) syncFile(sessionFile);
      execution.state = this.transition(ws, { ...execution.state, leaf: manager.getLeafId() }, 'running');
      const engine = slot.engine!;
      unsubscribe = engine.subscribe((event) => {
        if (event.type === 'agent_settled') {
          execution.settled = true;
          execution.abortedAtSettle = event.aborted;
        }
        if (event.type === 'message_end' && event.message.role === 'assistant') stopReason = event.message.stopReason;
        if (event.type === 'tool_execution_start') execution.pendingTools.add(event.toolCallId);
        try { this.recordPiEvent(ws, execution, event); }
        catch { this.fatal = true; this.requestAbort(slot, execution); }
        if (event.type === 'tool_execution_end') {
          execution.pendingTools.delete(event.toolCallId);
          if (!execution.pendingTools.size) execution.toolsSettled?.();
        }
      });
      execution.baselineEntries = manager.getEntryCount();
      execution.prompting = true;
      await engine.prompt(text, () => {
        // Cancel can arrive during async Pi preflight, before abort() sees an active agent.
        if (execution.cancelled || this.fatal) this.requestAbort(slot, execution);
      });
      await engine.waitForIdle();
      if (stopReason === 'aborted' || execution.abortedAtSettle) { status = 'interrupted'; code = 'PROMPT_ABORTED'; }
      else if (execution.settled && stopReason === 'stop') status = 'completed';
      else code = execution.settled ? 'PROMPT_INCOMPLETE' : 'PROMPT_NOT_SETTLED';
    } catch {
      code = 'PROMPT_OR_SESSION_FAILED';
      if (execution.prompting) this.requestAbort(slot, execution);
    } finally {
      try {
        await execution.abort;
        if (execution.prompting) await slot.engine!.waitForIdle();
        execution.prompting = false;
        // Codemode aborts unawaited nested calls when its VM exits, but does not await their host
        // cleanup. Keep the Run and the subscription until Box cancel/receipt reconciliation ends.
        if (execution.pendingTools.size) {
          await new Promise<void>((resolve) => {
            const timer = setTimeout(resolve, 20_000);
            execution.toolsSettled = () => { clearTimeout(timer); resolve(); };
          });
          if (execution.pendingTools.size) {
            // An uncleared host call is not proof of quiescence; require operator recovery.
            this.fatal = true;
            execution.unknown = true;
          }
        }
        execution.closed = true;
        unsubscribe?.();
        if (execution.unknown) {
          this.unconfirmedToolWork = true;
          status = 'outcome_unknown';
          code = 'TOOL_OUTCOME_UNKNOWN';
        }
        else if (execution.cancelled) { status = 'cancelled'; code = 'CANCEL_REQUESTED'; }
        const leaf = execution.state.leaf;
        if (leaf !== undefined && !this.options.durable?.structured) {
          const manager = this.manager(ws, slot);
          if (status !== 'completed') {
            recoverLeaf(manager, leaf, runId);
            slot.engine?.refreshContext();
          }
          const file = manager.getSessionFile();
          if (file) syncFile(file);
        }
        execution.state = this.transition(ws, execution.state, status, code);
      } finally {
        slot.run = undefined;
        this.scheduleReload(ws, slot);
      }
    }
  }

  private recordPiEvent(ws: Workspace, execution: Execution, event: AgentSessionEvent) {
    const emit = (type: string, payload?: Event['payload']) => this.emit(ws, execution, type, payload);
    const message = () => this.options.durable ? { messageId: execution.messageId ??= randomUUID() } : {};
    if (event.type === 'message_update' && event.assistantMessageEvent.type === 'text_delta') {
      emit('message.delta', { ...message(), text: this.text(ws, event.assistantMessageEvent.delta, true) });
    } else if (event.type === 'message_end' && event.message.role === 'user') {
      emit('message.completed', { role: 'user', text: this.text(ws, blocks(event.message.content)) });
    } else if (event.type === 'message_end' && event.message.role === 'assistant') {
      emit('message.completed', { ...message(), text: this.text(ws, blocks(event.message.content), true), stopReason: event.message.stopReason });
      execution.messageId = undefined;
      const { input, output, cacheRead, cacheWrite, totalTokens } = event.message.usage;
      emit('usage.recorded', { input, output, cacheRead, cacheWrite, totalTokens });
    } else if (event.type === 'tool_execution_start') {
      emit('tool.started', { toolCallId: event.toolCallId, toolName: event.toolName, parentToolCallId: event.parentToolCallId,
        inputSummary: this.text(ws, toolInputSummary(event.toolName, event.args)) });
    } else if (event.type === 'tool_execution_update') {
      const text = blocks(event.partialResult?.content);
      if (text) emit('tool.output', { toolCallId: event.toolCallId, text: this.text(ws, text) });
    } else if (event.type === 'tool_execution_end') {
      emit('tool.completed', { toolCallId: event.toolCallId, toolName: event.toolName, isError: event.isError, parentToolCallId: event.parentToolCallId,
        output: this.text(ws, blocks(event.result.content)), detail: this.text(ws, toolResultDetail(event.result.details)), durationMs: event.durationMs });
    } else if (event.type === 'compaction_end' && event.result && !event.aborted) {
      emit('session.compacted');
    }
  }

  private text(ws: Workspace, text: string, assistant = false) {
    for (const token of [ws.box.options.token, ...(this.options.redact ?? [])]) {
      if (token) text = text.replaceAll(token, '[redacted]');
    }
    if (!this.options.durable || !assistant) return text.length > 4096 ? text.slice(0, 4096) + TRUNCATED : text;
    if (Buffer.byteLength(text) <= MAX_DURABLE_MESSAGE_BYTES) return text;
    const bytes = Buffer.from(text);
    let end = MAX_DURABLE_MESSAGE_BYTES - Buffer.byteLength(TRUNCATED);
    // Stop at the start of the first incomplete UTF-8 character.
    while ((bytes[end] & 0xc0) === 0x80) end--;
    return bytes.toString('utf8', 0, end) + TRUNCATED;
  }

  private emit(ws: Workspace, execution: Execution, type: string, payload: Event['payload'] = {}) {
    const { workspaceId, sessionId, runId, agentVersionId } = execution.state.run;
    const event = ws.journal.event({ workspaceId, sessionId, runId, agentVersionId }, type, payload);
    if (this.options.durable) this.options.durable.onEvent(event);
    else ws.journal.append({ kind: 'event', event });
  }

  private saveRun(ws: Workspace, state: RunState, type: string) {
    const { workspaceId, sessionId, runId, agentVersionId, status, outcome } = state.run;
    const { startedAt, finishedAt } = state.run;
    ws.journal.append({ kind: 'run', state, event: ws.journal.event({ workspaceId, sessionId, runId, agentVersionId }, type, { status, outcome, startedAt, finishedAt }) });
  }

  private transition(ws: Workspace, state: RunState, status: Exclude<RunStatus, 'accepted'>, code?: string): RunState {
    const now = new Date().toISOString();
    const run = { ...state.run, status, ...(status === 'running' ? { startedAt: now } : { finishedAt: now, outcome: code ? { code } : undefined }) };
    const next = { ...state, run };
    this.saveRun(ws, next, status === 'running' ? 'run.started' : `run.${status}`);
    return next;
  }
}

function blocks(content: unknown): string {
  if (!Array.isArray(content)) return '';
  return content.map((block) => block?.type === 'text' && typeof block.text === 'string' ? block.text : '').join('');
}

function toolInputSummary(name: string, input: unknown): string {
  const args = input && typeof input === 'object' ? input as Record<string, unknown> : {};
  const str = (key: string) => typeof args[key] === 'string' ? args[key] as string : '';
  switch (name) {
    case 'read': return str('path');
    case 'write': return str('path');
    case 'edit': return str('path');
    case 'ls': return str('path') || '/workspace';
    case 'bash': return str('command');
    case 'grep': return [str('pattern'), str('path')].filter(Boolean).join('  ·  ');
    case 'find': return [str('pattern'), str('path')].filter(Boolean).join('  ·  ');
    default: return ''; // MCP/codemode/custom arguments are not projected implicitly.
  }
}

function toolResultDetail(details: unknown): string {
  if (!details || typeof details !== 'object') return '';
  const value = details as Record<string, unknown>;
  for (const key of ['diff', 'patch']) {
    if (typeof value[key] === 'string') return value[key] as string;
  }
  return '';
}

export function sameToken(expected: string, actual: string): boolean {
  return timingSafeEqual(Buffer.from(sha256(expected), 'hex'), Buffer.from(sha256(actual), 'hex'));
}
