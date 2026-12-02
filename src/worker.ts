import { Worker } from '@temporalio/worker';
import { connectWorker, namespace } from './connection';
import * as activities from './activities';
import { TASK_QUEUE } from './shared';

async function run() {
  const connection = await connectWorker();
  try {
    const worker = await Worker.create({
      connection,
      namespace,
      taskQueue: TASK_QUEUE,
      workflowsPath: require.resolve('./workflows'),
      activities,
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
