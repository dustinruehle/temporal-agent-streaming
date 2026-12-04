# Streaming agent events from Temporal

This repository shows two ways to stream what an AI agent is doing (thinking, tool calls, approvals and the answer) to a browser while Temporal runs the agent durably.

- **Redis side channel.** The Workflow runs the agent loop. Activities write events to a Redis Stream, and a small gateway serves them to browsers over Server-Sent Events (SSE). Temporal keeps the state and the result; Redis carries the live view.
- **Workflow Streams** (Public Preview). The Workflow hosts the event log itself, with no extra infrastructure. The `@temporalio/workflow-streams` package marks its API as experimental.

The agent is scripted (a building permit assistant), so the Redis scenarios need no model API key. The Workflow Streams LLM scenario calls OpenAI.

## Architecture

### Redis side channel

![Redis side channel: Workflow code runs the agent loop on your Worker; model and tool Activities write events to a Redis Stream; the SSE gateway reads it and serves browsers; Temporal records steps, not tokens](docs/architecture-redis.svg)

Blue arrows: calls and writes. Green arrows: reads and deliveries.

How it works:

1. The Workflow calls the model and each tool as separate Activities. A failure repeats one call, not the whole turn.
2. Both Activities write events to the run's Redis Stream as they go. The model Activity heartbeats, so a lost Worker is noticed in about 10 seconds.
3. The gateway reads every stream it serves with one blocking read and sends each event to that run's browsers over SSE. Each SSE event ID is the Redis entry ID, so a browser that reconnects sends `Last-Event-ID` and gets what it missed, once.
4. When a tool needs approval, the Workflow publishes `approval_needed` and waits on a Signal, for days if needed. Your app sends the approve Signal with the request's ID.
5. The last event of a run is `done`. A `progress` Query returns the step and what the run waits for, so a UI that opens late still knows where the run is.

Temporal never carries the tokens, so its Event History grows with steps, not with output length.

### Workflow Streams (Public Preview)

![Workflow Streams: the model Activity publishes batches to the Workflow; the SSE gateway subscribes from an offset and serves browsers](docs/architecture-workflow-streams.svg)

Blue arrows: calls and writes. Green arrows: reads and deliveries.

The model Activity publishes batches into the Workflow, and your gateway subscribes by Workflow ID from an offset. You run nothing extra, and the stream's history grows with the tokens delivered.

| | Redis side channel | Workflow Streams |
|---|---|---|
| Extra infrastructure | Redis, which you run and secure | None |
| Event History per run | Grows with steps and tool calls | Also stores the streamed content |
| Readers per run | As many as your gateway serves | Up to 10 waiting at once |
| Resume after a disconnect | From the last entry ID (`Last-Event-ID`) | From the last offset |
| Long runs | Expiry and a length cap on the key | Continue-As-New carries the stream |

## What you need

- Node.js 22, or 20.11 or later
- [Temporal CLI](https://docs.temporal.io/cli/setup-cli) for the local dev server, or a Temporal Cloud Namespace and API key
- Redis 6.2 or later (tested with 8.6), for example with Docker

All the code runs on your machine: the Worker, the reader scripts, the gateway and Redis. Only the Temporal Service can be remote (Temporal Cloud).

## Run it

Part A runs the Redis side channel. Part B runs Temporal's Workflow Streams sample.

### 0. Set up

```bash
git clone https://github.com/dustinruehle/temporal-agent-streaming
cd temporal-agent-streaming
npm install
```

Start Redis and the Temporal dev server, each in its own terminal:

```bash
docker run --rm -p 6379:6379 redis:8
```

```bash
temporal server start-dev
```

To use Temporal Cloud instead of the dev server, set these in every terminal before you start a Worker or a run. `src/connection.ts` reads them with `@temporalio/envconfig`; you can also set `TEMPORAL_PROFILE` to use a profile from your Temporal config file:

```bash
export TEMPORAL_ADDRESS=<namespace>.<account>.tmprl.cloud:7233
export TEMPORAL_NAMESPACE=<namespace>.<account>
export TEMPORAL_API_KEY=<your-api-key>
```

### A1. Run one agent

Stream thinking, tool calls, an approval and a retry through Redis.

Start the Worker. `FAIL_FIRST_ATTEMPT=1` makes the first attempt of the second model call fail partway, so you see a retry:

```bash
FAIL_FIRST_ATTEMPT=1 npm run start.redis
```

In another terminal, start one agent run and read its stream. `DISCONNECT_AFTER=8` drops the reader after 8 events and reconnects from the last entry ID:

```bash
DISCONNECT_AFTER=8 npm run workflow.redis
```

What you see (lines starting "... disconnected" are output; other "..." lines mark trimmed output):

```text
started agent-run-JvyQqT1a; reading agent-events:agent-run-JvyQqT1a
  [1796238476026-0] step 0 thinking        The user wants
  ...
  [1796238476563-0] step 0 tool_call       lookupPermit({"id":"4471"})
  [1796238476927-0] step 0 tool_result     {"status":"in review","step":"zoning"}
  [1796238476958-0] step 1 thinking        Zoning review is
  [1796238477081-0] step 1 thinking        the current step.
  ... disconnected at 1796238477081-0; reconnecting in 2 s from that ID
  [1796238478252-0] step 1 retry: step 1, attempt 2 (drop what the earlier attempt of this call showed)
  [1796238478256-0] step 1 thinking        Zoning review is   (attempt 2)
  ...
  [1796238478904-0] step 1 tool_call       zoningQueue({"permit":"4471"})
  ...
  [1796238479941-0] step 2 approval_needed bookInspection (2:0): nothing runs until someone approves
  progress query: step 2, waiting for approval 2:0 for bookInspection, 3 transcript entries
  [1796238481997-0] step 2 approval        approved by permit-clerk
  [1796238482008-0] step 2 tool_call       bookInspection({"permit":"4471","day":"Thursday"})
  ...
  [1796238483415-0] step 3 done
workflow result: 4 model steps, 3 tool calls, text: "Permit 4471 is in zoning review, third in the queue. The site inspection is booked for Thursday."
```

What happened:

- The reader resumed from entry `1796238477081-0` on a new connection and missed nothing.
- Only the second model call retried. The `lookupPermit` call before it didn't run again.
- The progress Query showed the step and the approval the run waits for. The reader then stood in for an approver and sent the approve Signal 2 seconds later.

To approve by hand instead, run the reader with `AUTO_APPROVE=0 npm run workflow.redis` and send the request ID from the `approval_needed` event. An approval for any other ID is ignored:

```bash
temporal workflow signal --workflow-id <runId> --name approve \
  --input '{"id":"2:0","approved":true,"by":"you"}'
```

### A2. Serve many runs through one gateway

Start 500 runs with two browsers each, drop one browser per run mid-stream, and check that every browser got every event once.

Restart the Worker without the switch. Each streaming model call holds an Activity slot for its whole length, and a Worker has 100 by default, so raise it to stream 500 runs at once. `EVENT_DELAY_MS=1000` makes each scripted model call stream for about 6 seconds, like a real model:

```bash
MAX_CONCURRENT_ACTIVITIES=1000 EVENT_DELAY_MS=1000 npm run start.redis
```

Start the gateway, then the demo:

```bash
npm run gateway.redis
```

```bash
RUNS=500 npm run workflow.redis.gateway
```

What you see:

```text
started 500 runs; two browsers each through http://localhost:8790
500 runs, 1000 browsers, 500 reconnects, 15500 events in Redis, 0 browsers with gaps or repeats, 43.0 s; gateway now {"runs":0,"viewers":0}
```

The check compares each browser's entry IDs with `XRANGE` over the whole stream. Watch one run yourself with `curl -N localhost:8790/runs/<runId>/events`. In a browser, close the `EventSource` on `done` or `closed`; otherwise it reconnects on its own.

### B1. Workflow Streams: disconnect and resume

Start the Workflow Streams Worker, then run the reconnect scenario:

```bash
npm run start
```

```bash
npm run workflow.reconnecting
```

What you see:

```text
...
proc= 0  avail= 0  pend= 0    │ [phase 1] connecting
proc= 1  avail= 0  pend= 0    │   offset= 0  stage=validating
...
proc= 2  avail= 1  pend= 0    │   offset= 1  stage=loading data
proc= 2  avail= 1  pend= 0    │ [phase 1] disconnecting
...
proc= 2  avail= 3  pend= 1    │ [phase 2] reconnecting
proc= 3  avail= 3  pend= 0    │   offset= 2  stage=transforming
...
proc= 6  avail= 6  pend= 0    │ workflow result: pipeline workflow-stream-pipeline-T7Q65EXM done
```

The reader drops off after two events. While it's away, events wait in the Workflow (`pend= 1`). The new reader subscribes from offset 2 and gets exactly what it missed.

The same Worker runs the other Workflow Streams scenarios:

```bash
npm run workflow.publisher       # publish and subscribe on two topics
npm run workflow.external        # publish from code outside the Workflow
npm run workflow.ticker          # bound the log with truncate()
```

### B2. Workflow Streams: stream model tokens

The LLM scenario has its own Worker and needs an OpenAI API key. `LLM_MODEL` chooses the model:

```bash
export OPENAI_API_KEY=<your-key>
npm run start.llm
```

```bash
npm run workflow.llm
```

To see a retry, stop the LLM Worker while text streams, then start it again. The sample sets no heartbeat timeout, so the retry starts after the 5-minute Start-To-Close Timeout. The next attempt sends a `retry` event, and the reader clears and redraws the output.

## How each design scales

Redis side channel:

- **Temporal load grows with steps, not tokens.** The A1 run (4 model calls, 3 tool calls, 1 approval, 1 retry) wrote 69 Event History events.
- **Gateway load grows with viewers.** In A2, one gateway process served 500 runs streaming at once and 1,000 browsers on 2 Redis connections. A run nobody watches holds no connection.
- **Redis write load grows with tokens.** The code writes each chunk as it arrives. At scale, buffer chunks and write every 50 to 100 ms.
- **Worker load grows with model calls in flight.** Each streaming model call holds one Activity slot. Size `maxConcurrentActivityTaskExecutions` per Worker, or add Workers, to match your concurrent model calls.

Workflow Streams:

- **Temporal load grows with tokens and viewers.** Each batch is a Signal and each poll an Update, so batch size, readers per run and Continue-As-New decide how long a run can stream. See the [Workflow Streams docs](https://docs.temporal.io/develop/typescript/workflows/workflow-streams).

## Reference

### Files

Redis side channel (`src/redis-sidechannel/`):

| File | What it does |
|---|---|
| `workflows.ts` | `agentRun`: the agent loop. Each model call and each tool call is its own Activity. A tool that needs approval waits for an `approve` Signal keyed to that call. A `progress` Query returns the step and what the run waits for. |
| `activities.ts` | `modelStep` streams thinking and text chunks to Redis and heartbeats. `callTool` runs a tool. Publishing is best effort: if Redis is down, the Worker skips events and the run still completes. |
| `worker.ts` | The Worker for the Redis scenarios. |
| `run-consumer.ts` | Starts a run and reads its Redis Stream with `XREAD BLOCK`, resuming from the last entry ID. |
| `gateway.ts` | One SSE gateway process for many runs: one blocking read for all runs, fan-out to browsers, resume with `Last-Event-ID`, and a status check in Temporal for runs that go quiet. |
| `run-gateway-demo.ts` | Starts `RUNS` runs with two simulated browsers each, drops one browser mid-run, and checks every browser got every event once. |

Workflow Streams (`src/*.ts`) are the scenarios from Temporal's TypeScript sample. `src/connection.ts` connects every script to the dev server or Temporal Cloud.

### Settings

| Variable | Default | Use |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379` | Redis for the Worker, reader and gateway |
| `STREAM_TTL_SECONDS` | `86400` | How long a run's stream lives after its last write |
| `GATEWAY_PORT` | `8790` | Gateway port |
| `IDLE_CHECK_MS` | `30000` | How quiet a run gets before the gateway checks it in Temporal |
| `AUTO_APPROVE` | on | `run-consumer.ts` sends the approve Signal; set to `0` to approve by hand |
| `FAIL_FIRST_ATTEMPT` | off | Set to `1` to fail the first attempt of the second model call |
| `DISCONNECT_AFTER` | `0` (off) | `run-consumer.ts` drops its reader after this many events and resumes |
| `EVENT_DELAY_MS` | `120` | Delay between scripted model chunks |
| `MAX_CONCURRENT_ACTIVITIES` | `100` | Activity slots per Worker; each streaming model call holds one |
| `RUNS` | `3` | Runs started by `run-gateway-demo.ts` |
| `GATEWAY_URL` | `http://localhost:8790` | Gateway used by `run-gateway-demo.ts` |
| `REDIS_TASK_QUEUE` | `redis-sidechannel-task-queue` | Task Queue for the Redis scenarios |

## Learn more

- [Workflow Streams](https://docs.temporal.io/develop/typescript/workflows/workflow-streams)
- [Signals, Queries and Updates](https://docs.temporal.io/encyclopedia/workflow-message-passing)
- [Activity heartbeats](https://docs.temporal.io/encyclopedia/detecting-activity-failures#activity-heartbeat)
- [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)

## License and attribution

MIT. The Workflow Streams scenarios come from [temporalio/samples-typescript](https://github.com/temporalio/samples-typescript/tree/main/workflow-streams) (MIT, Copyright Temporal Technologies Inc.). The Redis side channel scenarios, the gateway and the connection setup are new in this repository.
