// Structured context <-> Pi native entry adapter.
//
// The durable store keeps an immutable structured message tree (context_entries).
// Pi's input is rebuilt from that tree on every turn (buildPiEntries ->
// SessionManager.inMemory), and Pi's newly appended entries are parsed back into
// structured rows (parsePiEntry, fed by the SDK's `entry_appended` event). Pi-native
// entry ids are regenerated on each build; the store's own ids drive branching, so
// nothing opaque is persisted. See plan/pi-table-design-v3.md.
import { randomUUID } from 'node:crypto';
import type { SessionEntry } from '@earendil-works/pi-coding-agent';

// StructuredEntry mirrors storage.ContextEntry's content side. `content` holds the
// Pi message (for entryType 'message') or the entry-specific payload (state entries).
// role is one of system|user|assistant|tool; state-only entries use 'system' as a
// placeholder and are discriminated by entryType.
export interface StructuredEntry {
  role: string;
  entryType: string;
  content: Record<string, unknown>;
}

function entryId(used: Set<string>): string {
  let id = randomUUID().slice(0, 8);
  while (used.has(id)) id = randomUUID().slice(0, 8);
  used.add(id);
  return id;
}

// buildPiEntries turns the active root->leaf path into a linear Pi entry chain.
// Store ids/parentIds are ignored: Pi ids are regenerated and chained sequentially.
// No header is emitted; SessionManager.inMemory synthesizes one (options.id sets it).
export function buildPiEntries(entries: StructuredEntry[]): SessionEntry[] {
  const out: SessionEntry[] = [];
  const used = new Set<string>();
  let parentId: string | null = null;
  for (const e of entries) {
    const base: { id: string; parentId: string | null; timestamp: string } =
      { id: entryId(used), parentId, timestamp: new Date().toISOString() };
    let entry: SessionEntry;
    switch (e.entryType) {
      case 'message':
        entry = { type: 'message', ...base, message: e.content as never };
        break;
      case 'model_change':
        entry = { type: 'model_change', ...base, provider: String(e.content.provider), modelId: String(e.content.modelId) };
        break;
      case 'thinking_level_change':
        entry = { type: 'thinking_level_change', ...base, thinkingLevel: String(e.content.thinkingLevel) };
        break;
      default:
        entry = { ...e.content, type: e.entryType, ...base } as SessionEntry;
    }
    out.push(entry);
    parentId = base.id;
  }
  return out;
}

// parsePiEntry converts one Pi entry (e.g. from `entry_appended`) back into a
// structured row. The full Pi message is preserved verbatim in content so a later
// buildPiEntries reproduces it exactly.
export function parsePiEntry(entry: SessionEntry): StructuredEntry {
  switch (entry.type) {
    case 'message': {
      const role = (entry.message as { role: string }).role;
      const normalized = role === 'toolResult' ? 'tool'
        : role === 'system' || role === 'user' || role === 'assistant' ? role : 'assistant';
      return { role: normalized, entryType: 'message', content: entry.message as unknown as Record<string, unknown> };
    }
    case 'model_change':
      return { role: 'system', entryType: 'model_change', content: { provider: entry.provider, modelId: entry.modelId } };
    case 'thinking_level_change':
      return { role: 'system', entryType: 'thinking_level_change', content: { thinkingLevel: entry.thinkingLevel } };
    default: {
      const { type, id: _id, parentId: _p, timestamp: _t, ...rest } = entry as unknown as Record<string, unknown>;
      return { role: 'system', entryType: String(type), content: rest };
    }
  }
}