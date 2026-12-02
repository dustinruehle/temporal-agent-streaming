/**
 * Stand-in for an SSE gateway: start an agent run, then read its Redis Stream
 * from the last seen ID. A browser's Last-Event-ID maps to `lastId`, so a
 * reconnect resumes without gaps or duplicates.
 *
 * This is a single reader, for illustration. A gateway node serving many runs
 * uses one blocking XREAD over all the keys it serves and fans out in process,
 * because a blocking read holds its Redis connection.
 */
import Redis from 'ioredis';
import { nanoid } from 'nanoid';
import { connectClient } from '../connection';
import { REDIS_TASK_QUEUE, streamKey } from './shared';
import { agentRun, approveSignal, progressQuery } from './workflows';

async function run() {
  const { client, connection } = await connectClient();
  const url = process.env.REDIS_URL ?? 'redis://localhost:6379';
  let redis = new Redis(url);
  const runId = `agent-run-${nanoid(8)}`;
  const handle = await client.workflow.start(agentRun, {
    args: [{ runId, prompt: 'Where is permit 4471?' }],
    taskQueue: REDIS_TASK_QUEUE,
    workflowId: runId,
  });
  console.log(`started ${runId}; reading ${streamKey(runId)}`);

  let lastId = '0';
  const disconnectAt = Number(process.env.DISCONNECT_AFTER ?? 0);
  let seen = 0;
  let reconnected = false;
  // Highest attempt seen per Activity call. Events from a lower attempt of
  // the same call come from an attempt Temporal already replaced, so the
  // reader drops them, including late writes from a Worker that lost contact.
  const attemptByCall = new Map<string, number>();
  for (;;) {
    const res = await redis.xread('COUNT', 100, 'BLOCK', 5000, 'STREAMS', streamKey(runId), lastId);
    if (!res) {
      // No events for 5 s. If the run already closed, stop waiting.
      const { status } = await handle.describe();
      if (status.name !== 'RUNNING') break;
      continue;
    }
    let done = false;
    for (const [id, fields] of res[0][1]) {
      const f: Record<string, string> = {};
      for (let i = 0; i < fields.length; i += 2) f[fields[i]] = fields[i + 1];
      lastId = id;
      seen++;
      const step = Number(f.step);
      const attempt = Number(f.attempt);
      const best = attemptByCall.get(f.call) ?? 0;
      if (attempt < best) continue;
      attemptByCall.set(f.call, attempt);
      const tag = `[${id}] step ${step}`;
      if (f.type === 'retry')
        console.log(`  ${tag} retry: ${f.data} (drop what the earlier attempt of this call showed)`);
      else if (f.type === 'done') {
        console.log(`  ${tag} done`);
        done = true;
      } else if (f.type === 'approval_needed') {
        const id = f.call.slice('approval:'.length);
        console.log(`  ${tag} approval_needed ${f.data} (${id}): nothing runs until someone approves`);
        // A UI that opens now, even after the stream expired, asks the run.
        const p = await handle.query(progressQuery);
        console.log(
          `  progress query: step ${p.step}, waiting for ${p.waitingFor}, ${p.transcript.length} transcript entries`,
        );
        if (process.env.AUTO_APPROVE !== '0') {
          // Stand-in for a person approving from a phone notification.
          setTimeout(() => void handle.signal(approveSignal, { id, approved: true, by: 'permit-clerk' }), 2000);
        }
      } else console.log(`  ${tag} ${f.type.padEnd(15)} ${f.data}${attempt > 1 ? `  (attempt ${attempt})` : ''}`);
    }
    if (done) break;
    if (disconnectAt && !reconnected && seen >= disconnectAt) {
      console.log(`  ... disconnected at ${lastId}; reconnecting in 2 s from that ID`);
      reconnected = true;
      redis.disconnect();
      await new Promise((r) => setTimeout(r, 2000));
      // A new connection, like a browser reconnecting with Last-Event-ID.
      redis = new Redis(url);
    }
  }
  const result = await handle.result();
  console.log(`workflow result: ${result.steps} model steps, ${result.toolCalls} tool calls, text: "${result.text}"`);
  redis.disconnect();
  await connection.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
