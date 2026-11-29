export type Role = 'USER' | 'ASSISTANT' | 'TOOL';
export type RunStatus = 'ACCEPTED' | 'RUNNING' | 'COMPLETED' | 'FAILED' | 'CANCELLED' | 'INTERRUPTED' | 'OUTCOME_UNKNOWN';

export interface Workspace { id: string; name: string; status: string; agentId: string; agentVersionId: string }
export interface Session { id: string; workspaceId: string; status: string; agentVersionId: string; createdAt?: string }
export interface ToolView {
  toolCallId: string;
  name: string;
  inputSummary: string;
  output: string;
  detail: string;
  durationMs: number;
  truncated: boolean;
  error?: string;
}
export interface ChatEvent {
  id: string;
  type: string;
  sessionId: string;
  runId: string;
  agentVersionId: string;
  message?: { id: string; role: Role; text: string; runId: string };
  delta?: string;
  tool?: ToolView;
  run?: { id: string; status: RunStatus; error?: string };
  usage?: { input: number; output: number; model: string };
}
