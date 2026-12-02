/**
 * SSE gateway: one process serves many runs and many browsers.
 *
 * - One blocking XREAD over every run this node serves, on one dedicated
 *   Redis connection. A blocking read holds its connection, so readers never
 *   share it with other commands.
 * - Fan-out in process: every browser watching a run gets the same entries.
 * - Resume: a browser sends Last-Event-ID (the Redis entry ID) and gets what
 *   it missed first, then live entries, with no gaps or repeats.
 * - A run's subscription opens with its first browser and closes with its
 *   last. Runs nobody watches cost the gateway nothing.
 * - A run that goes quiet is checked in Temporal. If it closed without a
 *   `done` event (Redis was down, or the run was terminated), its browsers
 *   get a `closed` event and load the result from Temporal.
 *
 * A sketch for one gateway process. Run it with: npm run gateway.redis
 * (GET /runs/<runId>/events). Browsers should close their EventSource on
 * `done` or `closed`; otherwise EventSource reconnects on its own.
 */
import http from 'node:http';
import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { WorkflowNotFoundError } from '@temporalio/client';
import { connectClient } from '../connection';
import { streamKey } from './shared';

const url = process.env.REDIS_URL ?? 'redis://localhost:6379';
const port = Number(process.env.GATEWAY_PORT ?? 8790);
const MAX_BUFFERED_BYTES = 1_000_000; // drop a browser this far behind; it reconnects with Last-Event-ID
const KEEPALIVE_MS = 15_000; // a comment line keeps idle connections open through load balancers
const IDLE_CHECK_MS = Number(process.env.IDLE_CHECK_MS ?? 30_000); // ask Temporal about runs this quiet
const CATCH_UP_PAGE = 500;

const reader = new Redis(url); // only the blocking XREAD runs here
const commands = new Redis(url); // catch-up reads and wake-ups
for (const r of [reader, commands]) r.on('error', (e) => console.warn('redis:', e.message));

// Adding to this node's wake key ends the blocking read, so a new run joins
// at once. It needs no admin command and survives reconnects.
const wakeKey = `gw-wake:${randomUUID()}`;
let wakeCursor = '0-0';

interface Viewer {
  res: http.ServerResponse;
  lastSent: string; // last entry ID written to this browser
  backlog: Array<[string, string[]]> | null; // live entries held while catching up
}
interface Run {
  runId: string;
  cursor: string; // last entry ID the shared reader has read
  viewers: Set<Viewer>;
  lastEventAt: number;
}
const runs = new Map<string, Run>(); // by stream key

const ENTRY_ID = /^\d{1,15}-\d{1,10}$/; // bounded, so an out-of-range ID can't fail the shared read
// Redis entry IDs are "<ms>-<seq>"; compare them numerically.
function after(a: string, b: string): boolean {
  const [am, as] = a.split('-').map(Number);
  const [bm, bs] = b.split('-').map(Number);
  return am > bm || (am === bm && as > bs);
}

function send(v: Viewer, key: string, id: string, fields: string[]): void {
  if (!after(id, v.lastSent)) return; // already sent (resume overlap)
  const f: Record<string, string> = {};
  for (let i = 0; i < fields.length; i += 2) f[fields[i]] = fields[i + 1];
  v.res.write(`id: ${id}\nevent: ${f.type}\ndata: ${JSON.stringify(f)}\n\n`);
  v.lastSent = id;
  if (f.type === 'done') return detach(key, v, true);
  if (v.res.writableLength > MAX_BUFFERED_BYTES) detach(key, v, true);
}

function detach(key: string, v: Viewer, end: boolean): void {
  const run = runs.get(key);
  run?.viewers.delete(v);
  if (run && run.viewers.size === 0) runs.delete(key); // last viewer gone: stop reading this run
  if (end) v.res.end();
}

async function wakeReader(): Promise<void> {
  await commands.multi().xadd(wakeKey, 'MAXLEN', '~', '10', '*', 'w', '1').expire(wakeKey, 3600).exec();
}

async function readLoop(): Promise<void> {
  for (;;) {
    try {
      const keys = [...runs.keys()];
      const ids = keys.map((k) => runs.get(k)!.cursor);
      // One call for every run on this node, plus the wake key. In Redis
      // Cluster, every key in one call must share a hash slot: hash-tag keys
      // into groups and run one loop per group.
      const res = (await reader.xread(
        'COUNT',
        100,
        'BLOCK',
        5000,
        'STREAMS',
        wakeKey,
        ...keys,
        wakeCursor,
        ...ids,
      )) as Array<[string, Array<[string, string[]]>]> | null;
      for (const [key, entries] of res ?? []) {
        if (key === wakeKey) {
          wakeCursor = entries[entries.length - 1][0];
          continue;
        }
        const run = runs.get(key);
        if (!run) continue; // its last browser left during the read
        run.lastEventAt = Date.now();
        for (const [id, fields] of entries) {
          if (after(id, run.cursor)) run.cursor = id;
          for (const v of [...run.viewers]) {
            if (v.backlog) v.backlog.push([id, fields]);
            else send(v, key, id, fields);
          }
        }
      }
    } catch (err) {
      // A bad cursor or a Redis error must not stop every other run.
      console.warn('read loop:', (err as Error).message);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

async function attach(runId: string, req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
  const key = streamKey(runId);
  const header = String(req.headers['last-event-id'] ?? '');
  const from = ENTRY_ID.test(header) ? header : '0-0';
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
  const v: Viewer = { res, lastSent: from, backlog: [] };
  let run = runs.get(key);
  const isNew = !run;
  if (!run) {
    run = { runId, cursor: from, viewers: new Set(), lastEventAt: Date.now() };
    runs.set(key, run);
  }
  run.viewers.add(v); // live entries buffer in v.backlog from here on
  req.on('close', () => detach(key, v, false));
  if (isNew) await wakeReader();

  // Catch up from Last-Event-ID in pages, then flush what arrived meanwhile.
  let start = from === '0-0' ? '-' : `(${from}`;
  for (;;) {
    const page = (await commands.xrange(key, start, '+', 'COUNT', CATCH_UP_PAGE)) as Array<[string, string[]]>;
    for (const [id, fields] of page) send(v, key, id, fields);
    if (page.length < CATCH_UP_PAGE || res.writableEnded) break;
    start = `(${page[page.length - 1][0]}`;
  }
  // The shared reader can skip what this browser already read.
  if (isNew && after(v.lastSent, run.cursor)) run.cursor = v.lastSent;
  const backlog = v.backlog!;
  v.backlog = null;
  for (const [id, fields] of backlog) {
    if (res.writableEnded) break;
    send(v, key, id, fields);
  }
}

// Keepalive, and a status check in Temporal for runs that went quiet.
async function housekeeping(client: Awaited<ReturnType<typeof connectClient>>['client']): Promise<void> {
  for (const run of runs.values()) for (const v of run.viewers) v.res.write(': ping\n\n');
  const now = Date.now();
  for (const [key, run] of runs) {
    if (now - run.lastEventAt < IDLE_CHECK_MS) continue;
    run.lastEventAt = now; // check each quiet run once per interval
    let status: string;
    try {
      status = (await client.workflow.getHandle(run.runId).describe()).status.name;
    } catch (err) {
      // An unknown run, or one past retention, would otherwise hold its browsers forever.
      if (!(err instanceof WorkflowNotFoundError)) {
        console.warn('status check:', (err as Error).message);
        continue;
      }
      status = 'NOT_FOUND';
    }
    if (status === 'RUNNING') continue; // parked, for example waiting for an approval
    for (const v of [...run.viewers]) {
      v.res.write(`event: closed\ndata: ${JSON.stringify({ status })}\n\n`);
      detach(key, v, true);
    }
  }
}

async function main(): Promise<void> {
  const { client } = await connectClient();
  await commands.del(wakeKey);
  setInterval(() => void housekeeping(client), KEEPALIVE_MS);
  void readLoop();
  const server = http.createServer((req, res) => {
    const m = /^\/runs\/([\w-]+)\/events$/.exec(req.url ?? '');
    if (req.method === 'GET' && m) {
      attach(m[1], req, res).catch((err) => {
        console.error(err);
        res.end();
      });
      return;
    }
    if (req.url === '/stats') {
      res.end(JSON.stringify({ runs: runs.size, viewers: [...runs.values()].reduce((n, r) => n + r.viewers.size, 0) }));
      return;
    }
    res.writeHead(404).end();
  });
  server.listen(port, () => console.log(`gateway on :${port}, one Redis reader for all runs`));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
