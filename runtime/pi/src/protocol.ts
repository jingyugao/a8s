import { createHash } from 'node:crypto';
import { isAbsolute } from 'node:path';

export class Fault extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export const bad = (message: string) => new Fault(400, 'INVALID_ARGUMENT', message);
export const conflict = (message: string) => new Fault(409, 'CONFLICT', message);
export const missing = (message: string) => new Fault(404, 'NOT_FOUND', message);
export const unavailable = (message: string) => new Fault(503, 'UNAVAILABLE', message);
export const sha256 = (data: string | Uint8Array) => createHash('sha256').update(data).digest('hex');

export function object(input: unknown, name = 'body'): Record<string, unknown> {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw bad(`Invalid ${name}`);
  return input as Record<string, unknown>;
}

export function string(input: unknown, name: string, limit: number): string {
  if (typeof input !== 'string' || !input.trim() || Buffer.byteLength(input) > limit || input.includes('\0')) {
    throw bad(`Invalid ${name}`);
  }
  return input;
}

export function id(input: unknown, name: string): string {
  const value = string(input, name, 128);
  if (!/^[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?$/.test(value)) throw bad(`Invalid ${name}`);
  return value;
}

export function localPath(input: unknown, name: string): string {
  const value = string(input, name, 4096);
  if (!isAbsolute(value)) throw bad(`${name} must be absolute`);
  return value;
}

export function bearer(input: unknown, name: string): string {
  const value = string(input, name, 4096);
  if (!/^[\x21-\x7e]+$/.test(value)) throw bad(`Invalid ${name}`);
  return value;
}

export function origin(input: unknown, name: string): string {
  const url = httpURL(input, name);
  if (url.pathname !== '/' || url.search) throw bad(`${name} must be an HTTP(S) origin`);
  return url.origin;
}

export function httpURL(input: unknown, name: string): URL {
  const value = string(input, name, 2048);
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw bad(`Invalid ${name}`);
  }
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.hash) throw bad(`Invalid ${name}`);
  return url;
}

export interface Version {
  id: string;
  digest: string;
  sourcePath: string;
}

export function version(input: unknown): Version {
  const value = object(input, 'version');
  const digest = string(value.digest, 'digest', 71);
  if (!/^sha256:[a-f0-9]{64}$/.test(digest)) throw bad('Invalid SHA-256 digest');
  return { id: id(value.id, 'version id'), digest, sourcePath: localPath(value.sourcePath, 'sourcePath') };
}

export type RunStatus = 'accepted' | 'running' | 'completed' | 'failed' | 'cancelled' | 'interrupted' | 'outcome_unknown';
export const active = (status: RunStatus) => status === 'accepted' || status === 'running';

export interface Run {
  workspaceId: string;
  sessionId: string;
  runId: string;
  requestKey: string;
  agentVersionId: string;
  status: RunStatus;
  createdAt: string;
  startedAt?: string;
  finishedAt?: string;
  outcome?: { code: string };
}

export interface Event {
  id: number;
  workspaceId: string;
  sessionId?: string;
  runId?: string;
  agentVersionId?: string;
  type: string;
  createdAt: string;
  payload: Record<string, unknown>;
}

export function isNotFound(error: unknown): boolean {
  return error instanceof Error && 'code' in error && error.code === 'ENOENT';
}
