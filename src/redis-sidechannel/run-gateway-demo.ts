/**
 * Check the gateway with many runs at once: start RUNS agent runs, attach two
 * browsers to each through the gateway, drop one browser per run partway
 * through and reconnect it with Last-Event-ID, approve each run's tool call,
 * then compare what every browser received with the full Redis Stream.
 *
 * Needs the Worker (npm run start.redis) and the gateway (npm run gateway.redis).
 */
import Redis from 'ioredis';
import { nanoid } from 'nanoid';
import { connectClient } from '../connection';
import { REDIS_TASK_QUEUE, streamKey } from './shared';
import { agentRun, approveSignal } from './workflows';

const gateway = process.env.GATEWAY_URL ?? 'http://localhost:8790';
const RUNS = Number(process.env.RUNS ?? 3);
const DROP_AFTER = 6;

interface Ev {
  id: string;
  type: string;
  step: number;
  call: string;
}

// Read one SSE connection until `done`, or until `stopAfter` events.
async function readSse(runId: string, lastId: string | undefined, stopAfter: number, onEvent: (e: Ev) => void) {
  const ctl = new AbortController();
  const res = await fetch(`${gateway}/runs/${runId}/events`, {
    headers: lastId ? { 'last-event-id': lastId } : {},
    signal: ctl.signal,
  });
  const decoder = new TextDecoder();
  let buf = '';
  let n = 0;
  let last: string | undefined;
  try {
    for await (const chunk of res.body as unknown as AsyncIterable<Uint8Array>) {
      buf += decoder.decode(chunk, { stream: true });
      let i: number;
      while ((i = buf.indexOf('\n\n')) >= 0) {
        const frame = buf.slice(0, i);
        buf = buf.slice(i + 2);
        if (frame.startsWith(':')) continue; // keepalive comment
        const id = /^id: (.*)$/m.exec(frame)?.[1] ?? '';
        const data = JSON.parse(/^data: (.*)$/m.exec(frame)?.[1] ?? '{}');
        const e = { id, type: data.type, step: Number(data.step), call: String(data.call) };
        onEvent(e);
        last = id;
        if (e.type === 'done') return { done: true, lastId: id };
        if (++n >= stopAfter) {
          ctl.abort(); // the browser goes away
          return { done: false, lastId: id };
        }
      }
    }
  } catch (err) {
    if ((err as Error).name !== 'AbortError') throw err;
  }
  // Aborting ends the loop with an AbortError; keep the last ID either way.
  return { done: false, lastId: last };
}

async function run() {
  const { client, connection } = await connectClient();
  const redis = new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379');
  const t0 = Date.now();
  const ids = Array.from({ length: RUNS }, () => `agent-run-${nanoid(8)}`);
  const handles = await Promise.all(
    ids.map((runId) =>
      client.workflow.start(agentRun, {
        args: [{ runId, prompt: 'Where is permit 4471?' }],
        taskQueue: REDIS_TASK_QUEUE,
        workflowId: runId,
      }),
    ),
  );
  console.log(`started ${RUNS} runs; two browsers each through ${gateway}`);

  const got = new Map<string, Ev[]>(); // `${runId}/A` and `${runId}/B`
  let reconnects = 0;
  await Promise.all(
    ids.map(async (runId, r) => {
      const a: Ev[] = [];
      const b: Ev[] = [];
      got.set(`${runId}/A`, a);
      got.set(`${runId}/B`, b);
      const browserA = readSse(runId, undefined, Infinity, (e) => {
        a.push(e);
        if (e.type === 'approval_needed')
          void handles[r].signal(approveSignal, { id: e.call.slice('approval:'.length), approved: true, by: 'clerk' });
      });
      const browserB = (async () => {
        const first = await readSse(runId, undefined, DROP_AFTER, (e) => b.push(e));
        if (first.done) return;
        await new Promise((res) => setTimeout(res, 1000));
        reconnects++;
        await readSse(runId, first.lastId, Infinity, (e) => b.push(e));
      })();
      await Promise.all([browserA, browserB]);
    }),
  );
  await Promise.all(handles.map((h) => h.result()));

  // Every browser must match the stream exactly: same IDs, same order.
  let bad = 0;
  let events = 0;
  for (const runId of ids) {
    const all = ((await redis.xrange(streamKey(runId), '-', '+')) as Array<[string, string[]]>).map(([id]) => id);
    events += all.length;
    for (const who of ['A', 'B']) {
      const seen = got.get(`${runId}/${who}`)!.map((e) => e.id);
      if (seen.join() !== all.join()) {
        bad++;
        console.log(`  mismatch ${runId}/${who}: got ${seen.length}, stream has ${all.length}`);
      }
    }
  }
  const stats = await (await fetch(`${gateway}/stats`)).text();
  console.log(
    `${RUNS} runs, ${RUNS * 2} browsers, ${reconnects} reconnects, ${events} events in Redis, ` +
      `${bad} browsers with gaps or repeats, ${((Date.now() - t0) / 1000).toFixed(1)} s; gateway now ${stats}`,
  );
  redis.disconnect();
  await connection.close();
  if (bad) process.exit(1);
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
