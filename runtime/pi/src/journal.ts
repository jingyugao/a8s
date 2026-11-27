import { closeSync, fsyncSync, openSync, readFileSync, truncateSync, writeFileSync } from 'node:fs';
import { isNotFound, type Event, type Run, type Version } from './protocol.ts';

export interface RunState {
  run: Run;
  fingerprint: string;
  /** Last safe Pi leaf, recorded durably before invoking prompt. */
  leaf?: string | null;
}

type Record =
  | { kind: 'workspace'; workspaceId: string }
  | { kind: 'version'; version: Version; event: Event }
  | { kind: 'session'; sessionId: string; version: Version }
  | { kind: 'run'; state: RunState; event: Event }
  | { kind: 'event'; event: Event };

/** The final newline is the commit delimiter. Keep earlier records if a process dies mid-append. */
export function readCommitted(path: string): Buffer {
  let bytes: Buffer;
  try {
    bytes = readFileSync(path);
  } catch (error) {
    if (isNotFound(error)) return Buffer.alloc(0);
    throw error;
  }
  const end = bytes.lastIndexOf(10) + 1;
  if (bytes.length !== end) truncateSync(path, end);
  return bytes.subarray(0, end);
}

export function syncFile(path: string): void {
  const fd = openSync(path, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

/** Single-writer journal: a run snapshot and its transition event are one durable record. */
export class Journal {
  readonly events: Event[] = [];
  readonly runs = new Map<string, RunState>();
  readonly keys = new Map<string, string>();
  readonly versions = new Map<string, Version>();
  readonly sessions = new Map<string, Version>();
  readonly path: string;
  desired?: Version;
  workspaceId?: string;
  failed = false;

  constructor(path: string, workspaceId: string) {
    this.path = path;
    const lines = readCommitted(path).toString('utf8').split('\n');
    lines.pop();
    for (const line of lines) this.apply(JSON.parse(line) as Record);
    if (!this.workspaceId) this.append({ kind: 'workspace', workspaceId });
  }

  event(scope: Omit<Event, 'id' | 'createdAt' | 'type' | 'payload'>, type: string, payload: Event['payload'] = {}): Event {
    return { ...scope, id: this.events.length + 1, type, createdAt: new Date().toISOString(), payload };
  }

  append(record: Record): void {
    if (this.failed) throw new Error('Journal unavailable');
    try {
      writeFileSync(this.path, `${JSON.stringify(record)}\n`, { flag: 'a', mode: 0o600, flush: true });
    } catch (error) {
      this.failed = true;
      throw error;
    }
    this.apply(record);
  }

  private apply(record: Record): void {
    switch (record.kind) {
      case 'workspace': this.workspaceId = record.workspaceId; break;
      case 'version':
        this.versions.set(record.version.id, record.version);
        this.desired = record.version;
        break;
      case 'session':
        this.sessions.set(record.sessionId, record.version);
        this.versions.set(record.version.id, record.version);
        break;
      case 'run': {
        const { run } = record.state;
        this.runs.set(run.runId, record.state);
        this.keys.set(JSON.stringify([run.sessionId, run.requestKey]), run.runId);
        break;
      }
      case 'event': break;
      default: throw new Error('Invalid journal record');
    }
    if ('event' in record) {
      if (record.event.id !== this.events.length + 1 || record.event.workspaceId !== this.workspaceId) {
        throw new Error('Invalid journal cursor or workspace');
      }
      this.events.push(record.event);
    }
  }
}
