import { Worker } from '@temporalio/worker';
import { connectWorker, namespace } from '../connection';
import * as activities from './activities';
import { REDIS_TASK_QUEUE } from './shared';

async function run() {
  const connection = await connectWorker();
  try {
    const worker = await Worker.create({
      connection,
      namespace,
      taskQueue: REDIS_TASK_QUEUE,
      workflowsPath: require.resolve('./workflows'),
      activities,
      // Each streaming model call holds an Activity slot for its whole run.
      // The SDK default is 100; raise it to stream more runs at once per Worker.
      maxConcurrentActivityTaskExecutions: Number(process.env.MAX_CONCURRENT_ACTIVITIES ?? 100),
    });
    await worker.run();
  } finally {
    await connection.close();
  }
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
