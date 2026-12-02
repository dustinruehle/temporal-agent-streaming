/**
 * Redis side channel: the Workflow runs the agent loop, each model call and
 * each tool call is its own Activity, and those Activities stream events to a
 * Redis Stream that an SSE gateway (here, a terminal consumer) reads.
 * Temporal keeps the durable state and the result; streaming traffic does not
 * go through Temporal.
 */
export const REDIS_TASK_QUEUE = process.env.REDIS_TASK_QUEUE ?? 'redis-sidechannel-task-queue';

// One Redis Stream per agent run, so many runs stream in parallel.
export const streamKey = (runId: string): string => `agent-events:${runId}`;

// Every write refreshes the key's expiry, so a run that never finishes cleanly
// still expires. Size it to your longest reconnect window (here, one day).
export const STREAM_TTL_SECONDS = Number(process.env.STREAM_TTL_SECONDS ?? 86400);
// After the run closes, keep the stream long enough for late readers.
export const CLOSED_TTL_SECONDS = 3600;

// `retry` tells readers to drop what an earlier attempt of the same step
// showed. `done` ends the stream.
export type AgentEventType =
  'thinking' | 'text' | 'tool_call' | 'tool_result' | 'approval_needed' | 'approval' | 'retry' | 'done';

export interface AgentEvent {
  runId: string;
  step: number;
  // Which Activity wrote the event (`model:1`, `tool:2:0`), or `run` for the
  // Workflow's own events. Readers track attempts per call.
  call: string;
  type: AgentEventType;
  data?: string;
}

export interface AgentRunInput {
  runId: string;
  prompt: string;
}

export interface AgentRunResult {
  text: string;
  steps: number;
  toolCalls: number;
}

export interface ToolCall {
  name: string;
  args: Record<string, string>;
  // Tools that change something wait for a person to approve them.
  needsApproval?: boolean;
}

export interface ModelStepInput {
  runId: string;
  step: number;
  transcript: string[];
}

// A model step either asks for tool calls or returns the final answer.
export interface ModelStepResult {
  toolCalls: ToolCall[];
  final?: string;
}

// What the run is doing now, for a UI that opens after the stream expired.
export interface Progress {
  step: number;
  waitingFor?: string;
  transcript: string[];
}

export interface ToolInput {
  runId: string;
  step: number;
  index: number;
  call: ToolCall;
  // Pass this to the system the tool changes, so a retried call acts once.
  idempotencyKey: string;
}

export interface Approval {
  // Which tool call it answers (`<step>:<index>`), so an early or repeated
  // approval can't apply to the wrong tool call.
  id: string;
  approved: boolean;
  by: string;
}
