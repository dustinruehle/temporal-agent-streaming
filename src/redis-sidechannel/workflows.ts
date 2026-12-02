import {
  CancellationScope,
  condition,
  defineQuery,
  defineSignal,
  proxyActivities,
  setHandler,
} from '@temporalio/workflow';
import type * as activities from './activities';
import type { AgentRunInput, AgentRunResult, Approval, Progress } from './shared';

// Each model call streams for seconds; the heartbeat timeout catches a lost
// Worker, so Start-To-Close only needs to cover the longest model call.
const { modelStep } = proxyActivities<typeof activities>({
  startToCloseTimeout: '2 minutes',
  heartbeatTimeout: '10 seconds',
  retry: { initialInterval: '1 second' },
});
const { callTool } = proxyActivities<typeof activities>({
  startToCloseTimeout: '1 minute',
  retry: { initialInterval: '1 second' },
});
const { publishEvent, closeStream } = proxyActivities<typeof activities>({
  startToCloseTimeout: '10 seconds',
});

export const approveSignal = defineSignal<[Approval]>('approve');
export const progressQuery = defineQuery<Progress>('progress');

const MAX_STEPS = 10;

/**
 * The Workflow owns the agent loop. Each model call and each tool call is
 * its own Activity, so a retry repeats one call, not the whole turn. An
 * approval is the Workflow waiting on a Signal between Activities: nothing
 * runs and no stream stays open while a person decides. The Workflow never
 * reads Redis.
 */
export async function agentRun(input: AgentRunInput): Promise<AgentRunResult> {
  const approvals = new Map<string, Approval>();
  let pending: string | undefined;
  // Accept an approval only for the tool call that is waiting for one.
  setHandler(approveSignal, (a) => {
    if (a.id === pending) approvals.set(a.id, a);
  });

  const { runId } = input;
  const transcript: string[] = [`user: ${input.prompt}`];
  let text = '';
  let toolCalls = 0;
  let step = 0;
  let waitingFor: string | undefined;
  setHandler(progressQuery, () => ({ step, waitingFor, transcript }));
  try {
    for (; step < MAX_STEPS; step++) {
      const r = await modelStep({ runId, step, transcript });
      if (r.final !== undefined) {
        text = r.final;
        break;
      }
      for (const [i, call] of r.toolCalls.entries()) {
        if (call.needsApproval) {
          const id = `${step}:${i}`;
          pending = id;
          waitingFor = `approval ${id} for ${call.name}`;
          await publishEvent({ runId, step, call: `approval:${id}`, type: 'approval_needed', data: call.name });
          // This can wait for days. Continue-As-New, if a run needs it, also
          // happens at boundaries like this one.
          await condition(() => approvals.has(id));
          pending = undefined;
          waitingFor = undefined;
          const approval = approvals.get(id)!;
          await publishEvent({
            runId,
            step,
            call: `approval:${id}`,
            type: 'approval',
            data: `${approval.approved ? 'approved' : 'denied'} by ${approval.by}`,
          });
          if (!approval.approved) {
            transcript.push(`${call.name}: denied`);
            continue;
          }
        }
        const result = await callTool({ runId, step, index: i, call, idempotencyKey: `${runId}:${step}:${i}` });
        toolCalls++;
        transcript.push(`${call.name}: ${result}`);
      }
    }
  } finally {
    // Close the stream even if the run fails or is cancelled.
    await CancellationScope.nonCancellable(() => closeStream({ runId, step }));
  }
  return { text, steps: step + 1, toolCalls };
}
