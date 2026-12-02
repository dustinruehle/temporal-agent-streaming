# Streaming agent events from Temporal

This repository shows two ways to stream what an AI agent is doing (thinking, tool calls, approvals and the answer) to a browser while Temporal runs the agent durably.

- **Redis side channel.** The Workflow runs the agent loop. Activities write events to a Redis Stream, and a small gateway serves them to browsers over Server-Sent Events (SSE). Temporal keeps the state and the result; Redis carries the live view.
- **Workflow Streams** (Public Preview). The Workflow hosts the event log itself, with no extra infrastructure. The `@temporalio/workflow-streams` package marks its API as experimental.

## Where the code runs

Your code runs on your machine:

- A Worker (Node.js) runs the Workflow and Activity code.
- A Temporal Service: the local development server, or a Temporal Cloud Namespace you connect to.
- Redis 6.2 or later (tested with 8.6), for the side channel scenarios only.
- The SSE gateway (Node.js), for the gateway scenario only.

The agent is scripted (a building permit assistant), so the Redis scenarios need no model API key. The Workflow Streams LLM scenario calls OpenAI.

## Prerequisites

- Node.js 22, or 20.11 or later
- [Temporal CLI](https://docs.temporal.io/cli/setup-cli)
- Docker, or another way to run Redis

## Quick start

1. Install dependencies:

   ```bash
   git clone https://github.com/dustinruehle/temporal-agent-streaming
   cd temporal-agent-streaming
   npm install
   ```

2. Start Temporal and Redis, each in its own terminal:

   ```bash
   temporal server start-dev
   ```

   ```bash
   docker run --rm -p 6379:6379 redis:8
   ```

3. Start the Worker. `FAIL_FIRST_ATTEMPT=1` fails the first attempt of the second model call, so you see a retry:

   ```bash
   FAIL_FIRST_ATTEMPT=1 npm run start.redis
   ```

4. In another terminal, run one agent. `DISCONNECT_AFTER=8` drops the reader after 8 events and reconnects from the last entry ID:

   ```bash
   DISCONNECT_AFTER=8 npm run workflow.redis
   ```

   You see each event as it arrives, a retry marker, a pause for approval (the script approves after 2 seconds) and the final answer.

### Use Temporal Cloud

Set these before you start the Worker and the run, in each terminal:

```bash
export TEMPORAL_ADDRESS=<namespace>.<account>.tmprl.cloud:7233
export TEMPORAL_NAMESPACE=<namespace>.<account>
export TEMPORAL_API_KEY=<your-api-key>
```

`src/connection.ts` reads these with `@temporalio/envconfig`. You can also set `TEMPORAL_PROFILE` to use a profile from your Temporal config file. With nothing set, the code connects to `localhost:7233`.

## Scenarios

### Redis side channel (`src/redis-sidechannel/`)

| File | What it does |
|---|---|
| `workflows.ts` | `agentRun`: the agent loop. Each model call and each tool call is its own Activity. A tool that needs approval waits for an `approve` Signal keyed to that call. A `progress` Query returns the step and what the run waits for. |
| `activities.ts` | `modelStep` streams thinking and text chunks to Redis and heartbeats. `callTool` runs a tool. Publishing is best effort: if Redis is down, the Worker skips events and the run still completes. |
| `run-consumer.ts` | Starts a run and reads its Redis Stream with `XREAD BLOCK`, resuming from the last entry ID. |
| `gateway.ts` | One SSE gateway process for many runs: one blocking read for all runs, fan-out to browsers, resume with `Last-Event-ID`, and a status check in Temporal for runs that go quiet. |
| `run-gateway-demo.ts` | Starts `RUNS` runs with two simulated browsers each, drops one browser mid-run, and checks every browser got every event once. |

Restart the Worker without the switch. Each streaming model call holds an Activity slot, and the default is 100 per Worker, so raise it to stream 500 runs at once. `EVENT_DELAY_MS=1000` makes each scripted model call stream for about 6 seconds, like a real model:

```bash
MAX_CONCURRENT_ACTIVITIES=1000 EVENT_DELAY_MS=1000 npm run start.redis
```

Then start the gateway and the demo:

```bash
npm run gateway.redis
```

```bash
RUNS=500 npm run workflow.redis.gateway
```

Settings (environment variables):

| Variable | Default | Use |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379` | Redis for the Worker, reader and gateway |
| `STREAM_TTL_SECONDS` | `86400` | How long a run's stream lives after its last write |
| `GATEWAY_PORT` | `8790` | Gateway port |
| `IDLE_CHECK_MS` | `30000` | How quiet a run gets before the gateway checks it in Temporal |
| `AUTO_APPROVE` | on | Set to `0` to approve by hand (command below) |
| `FAIL_FIRST_ATTEMPT` | off | Set to `1` to fail the first attempt of the second model call |
| `DISCONNECT_AFTER` | `0` (off) | `run-consumer.ts` drops its reader after this many events and resumes |
| `EVENT_DELAY_MS` | `120` | Delay between scripted model chunks |
| `MAX_CONCURRENT_ACTIVITIES` | `100` | Activity slots per Worker; each streaming model call holds one |
| `RUNS` | `3` | Runs started by `run-gateway-demo.ts` |
| `GATEWAY_URL` | `http://localhost:8790` | Gateway used by `run-gateway-demo.ts` |
| `REDIS_TASK_QUEUE` | `redis-sidechannel-task-queue` | Task Queue for the Redis scenarios |

To approve by hand, send the request ID from the `approval_needed` event. An approval for any other ID is ignored:

```bash
temporal workflow signal --workflow-id <runId> --name approve \
  --input '{"id":"2:0","approved":true,"by":"you"}'
```

### Workflow Streams (`src/*.ts`)

These are the scenarios from the Temporal TypeScript samples. Start their Worker with `npm run start`, then run one:

```bash
npm run workflow.publisher       # publish and subscribe on two topics
npm run workflow.reconnecting    # a subscriber disconnects and resumes from an offset
npm run workflow.external        # publish from code outside the Workflow
npm run workflow.ticker          # bound the log with truncate()
```

The LLM scenario has its own Worker and needs an OpenAI API key. `LLM_MODEL` chooses the model:

```bash
export OPENAI_API_KEY=<your-key>
npm run start.llm
```

```bash
npm run workflow.llm
```

Stop the LLM Worker while output streams, then start it again. The sample sets no heartbeat timeout, so the retry starts after the 5-minute Start-To-Close Timeout. The next attempt sends a retry event, and the reader clears and redraws the output.

## Learn more

- [Workflow Streams](https://docs.temporal.io/develop/typescript/workflows/workflow-streams)
- [Signals, Queries and Updates](https://docs.temporal.io/encyclopedia/workflow-message-passing)
- [Activity heartbeats](https://docs.temporal.io/encyclopedia/detecting-activity-failures#activity-heartbeat)
- [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)

## License and attribution

MIT. The Workflow Streams scenarios come from [temporalio/samples-typescript](https://github.com/temporalio/samples-typescript/tree/main/workflow-streams) (MIT, Copyright Temporal Technologies Inc.). The Redis side channel scenarios, the gateway and the connection setup are new in this repository.
