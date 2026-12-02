import { Context, log } from '@temporalio/activity';
import Redis from 'ioredis';
import {
  type AgentEvent,
  CLOSED_TTL_SECONDS,
  type ModelStepInput,
  type ModelStepResult,
  STREAM_TTL_SECONDS,
  type ToolCall,
  type ToolInput,
  streamKey,
} from './shared';

// Fail fast when Redis is unreachable, so a publish never stalls a step.
const redis = new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379', {
  maxRetriesPerRequest: 1,
  commandTimeout: 2000,
});
// Outside an Activity, so log with console, not the Activity logger.
redis.on('error', (e: NodeJS.ErrnoException) => console.warn('redis error:', e.message || e.code || String(e)));
// After a failed write, skip publishing for a while, so a hung Redis can't
// stall every model call for the full command timeout on each event.
let skipUntil = 0;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const delayMs = () => Number(process.env.EVENT_DELAY_MS ?? 120);

/**
 * Append one event to the run's Redis Stream. Best effort: the stream is a
 * view, and the Workflow result is the source of truth. A Redis outage logs
 * a warning instead of failing the agent step.
 */
async function publish(e: AgentEvent, attempt: number): Promise<void> {
  const key = streamKey(e.runId);
  if (redis.status !== 'ready' || Date.now() < skipUntil) {
    log.warn('stream offline; event skipped', { key, type: e.type });
    return;
  }
  try {
    await redis
      .multi()
      // MAXLEN ~ caps the stream; the gateway only needs recent events.
      .xadd(
        key,
        'MAXLEN',
        '~',
        '10000',
        '*',
        'type',
        e.type,
        'data',
        e.data ?? '',
        'call',
        e.call,
        'step',
        String(e.step),
        'attempt',
        String(attempt),
      )
      // Expiry on every write, so the key can't leak if the run never closes.
      .expire(key, STREAM_TTL_SECONDS)
      .exec();
  } catch (err) {
    skipUntil = Date.now() + 10_000;
    log.warn('stream publish failed; skipping writes for 10 s', { key, error: String(err) });
  }
}

// Split text into small chunks so it streams like model output.
const chunks = (text: string): string[] => text.match(/\S+(\s+\S+){0,2}\s*/g) ?? [text];

// A scripted model, so the sample needs no model key. Swap in your agent's
// model call (for example one step of a Mastra agent) and map its stream
// chunks to these events: reasoning to `thinking`, text to `text`.
const SCRIPT: Array<{ thinking: string; toolCalls?: ToolCall[]; final?: string }> = [
  {
    thinking: 'The user wants the status of permit 4471. Look it up first.',
    toolCalls: [{ name: 'lookupPermit', args: { id: '4471' } }],
  },
  {
    thinking: 'Zoning review is the current step. Check where it sits in the zoning queue.',
    toolCalls: [{ name: 'zoningQueue', args: { permit: '4471' } }],
  },
  {
    thinking: 'An inspection slot opens Thursday. Booking it changes the schedule, so ask first.',
    toolCalls: [{ name: 'bookInspection', args: { permit: '4471', day: 'Thursday' }, needsApproval: true }],
  },
  {
    thinking: 'All set. Summarize for the user.',
    final: 'Permit 4471 is in zoning review, third in the queue. The site inspection is booked for Thursday.',
  },
];

/** One model call. It streams thinking and answer text, then returns. */
export async function modelStep(input: ModelStepInput): Promise<ModelStepResult> {
  const { attempt } = Context.current().info;
  const s = SCRIPT[Math.min(input.step, SCRIPT.length - 1)];
  const emit = (type: AgentEvent['type'], data?: string) =>
    publish({ runId: input.runId, step: input.step, call: `model:${input.step}`, type, data }, attempt);

  // A retried attempt replays this step only. Earlier steps and their tool
  // calls stay done, because the Workflow recorded their results.
  if (attempt > 1) await emit('retry', `step ${input.step}, attempt ${attempt}`);

  for (const [i, c] of chunks(s.thinking).entries()) {
    // Demo switch: fail the first attempt of step 1 partway through.
    if (process.env.FAIL_FIRST_ATTEMPT === '1' && input.step === 1 && attempt === 1 && i === 2) {
      throw new Error('simulated failure mid-stream');
    }
    await emit('thinking', c);
    // Heartbeat so a lost Worker is detected in seconds, not at the
    // Start-To-Close timeout.
    Context.current().heartbeat(i);
    await sleep(delayMs());
  }
  if (s.final) {
    for (const c of chunks(s.final)) {
      await emit('text', c);
      Context.current().heartbeat();
      await sleep(delayMs());
    }
    return { toolCalls: [], final: s.final };
  }
  return { toolCalls: s.toolCalls ?? [] };
}

const TOOL_RESULTS: Record<string, string> = {
  lookupPermit: '{"status":"in review","step":"zoning"}',
  zoningQueue: '{"position":3,"avgDays":2}',
  bookInspection: '{"booked":"Thursday 9:00"}',
};

/** One tool call. A real tool sends `idempotencyKey` to the system it changes. */
export async function callTool(input: ToolInput): Promise<string> {
  const { attempt } = Context.current().info;
  const emit = (type: AgentEvent['type'], data?: string) =>
    publish({ runId: input.runId, step: input.step, call: `tool:${input.step}:${input.index}`, type, data }, attempt);
  await emit('tool_call', `${input.call.name}(${JSON.stringify(input.call.args)})`);
  await sleep(delayMs() * 3);
  const result = TOOL_RESULTS[input.call.name] ?? '{}';
  await emit('tool_result', result);
  return result;
}

/** Coarse events from the Workflow (approval needed, approval given). */
export async function publishEvent(e: Omit<AgentEvent, 'call'> & { call?: string }): Promise<void> {
  await publish({ ...e, call: e.call ?? 'run' }, Context.current().info.attempt);
}

/** Last step of every run: mark the stream done and shorten its expiry. */
export async function closeStream(input: { runId: string; step: number }): Promise<void> {
  await publish({ runId: input.runId, step: input.step, call: 'run', type: 'done' }, 1);
  try {
    await redis.expire(streamKey(input.runId), CLOSED_TTL_SECONDS);
  } catch (err) {
    log.warn('stream expire failed', { error: String(err) });
  }
}
