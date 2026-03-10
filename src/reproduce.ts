/**
 * Reproduction: executeUpdateWithStart leaks an unhandled Promise rejection.
 *
 * Root cause
 * ----------
 * WithStartWorkflowOperation creates workflowHandlePromise eagerly in its
 * constructor with no .catch() handler (workflow-client.ts ~line 487):
 *
 *   this.workflowHandlePromise = new Promise((resolve, reject) => {
 *     this[withStartWorkflowOperationResolve] = resolve;
 *     this[withStartWorkflowOperationReject] = reject;
 *   });
 *
 * When executeMultiOperation fails at the gRPC level (e.g. RESOURCE_EXHAUSTED),
 * _updateWithStartHandler (workflow-client.ts ~line 1114) catches the error and,
 * because no response was received yet (seenStart === false):
 *
 *   1. Calls onStartError(err)  → rejects workflowHandlePromise
 *   2. Re-throws the error      → propagates to the caller's try/catch
 *
 * The caller handles step 2 correctly. But workflowHandlePromise (step 1) is
 * now a permanently-rejected Promise that was never awaited or .catch()'d, so
 * Node.js fires 'unhandledRejection' — which terminates the process in Node 15+.
 *
 * Trigger condition
 * -----------------
 * Any gRPC error from executeMultiOperation before the first response triggers
 * the bug. The most reliable way is to exceed MaxConcurrentUpdatesPerWorkflow
 * (server default: 10): with the worker stopped, updates pile up as ADMITTED;
 * the 11th call returns RESOURCE_EXHAUSTED, which takes the failing code path.
 *
 * SDK-level gRPC retries are disabled (interceptors: []) so the error surfaces
 * immediately instead of being masked by ~35 s of retry backoff.
 */
import { TestWorkflowEnvironment } from '@temporalio/testing';
import { Worker } from '@temporalio/worker';
import { Client, Connection, WithStartWorkflowOperation } from '@temporalio/client';
import { enqueueItem, queueWorkflow } from './workflow';

const WORKFLOW_ID = 'reproduce-unhandled-rejection';
const TASK_QUEUE = 'reproduce-unhandled-rejection';
const CONCURRENT_UPDATES = 11; // one more than MaxConcurrentUpdatesPerWorkflow (10)

async function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  const unhandledRejections: Error[] = [];
  let bugCheckComplete = false;
  process.on('unhandledRejection', (reason: any) => {
    if (bugCheckComplete) return; // ignore errors from teardown (e.g. ECONNRESET on close)
    console.error('UNHANDLED REJECTION:', reason?.message ?? reason);
    unhandledRejections.push(reason);
  });

  const env = await TestWorkflowEnvironment.createLocal();

  // Disable SDK-level gRPC retries so RESOURCE_EXHAUSTED surfaces immediately.
  const connection = await Connection.connect({
    address: env.connection.options.address,
    interceptors: [],
  });
  const client = new Client({ connection });

  try {
    // Start a worker just long enough to get the workflow running and reach
    // condition(), then stop it so subsequent updates pile up as ADMITTED.
    const worker = await Worker.create({
      connection: env.nativeConnection,
      namespace: 'default',
      taskQueue: TASK_QUEUE,
      workflowsPath: require.resolve('./workflow'),
    });
    const workerRun = worker.run();

    await client.workflow.start(queueWorkflow, {
      taskQueue: TASK_QUEUE,
      workflowId: WORKFLOW_ID,
      args: [],
    });

    await sleep(500); // let the workflow reach condition()
    worker.shutdown();
    await workerRun;

    // Fire CONCURRENT_UPDATES concurrent executeUpdateWithStart calls.
    // All errors are caught via .catch(). The bug: when the 11th call fails with
    // RESOURCE_EXHAUSTED, the SDK rejects workflowHandlePromise (via onStartError)
    // AND re-throws the error. The .catch() handles the re-throw, but
    // workflowHandlePromise has no handler — leaking an unhandledRejection.
    const caught: string[] = [];
    const ops = Array.from({ length: CONCURRENT_UPDATES }, (_, i) => {
      const startOp = new WithStartWorkflowOperation(queueWorkflow, {
        workflowId: WORKFLOW_ID,
        taskQueue: TASK_QUEUE,
        args: [],
        workflowIdConflictPolicy: 'USE_EXISTING',
      });

      // startOp.workflowHandle().catch((err: any) => caught.push(err.message));

      return client.workflow
        .executeUpdateWithStart(enqueueItem, {
          args: [`item-${i}`],
          startWorkflowOperation: startOp,
        })
        .catch((err: any) => caught.push(err.message));
    });

    // The RESOURCE_EXHAUSTED calls fail fast (< 1 s). The up-to-10 admitted calls
    // hang in the SDK's do-while loop polling for ACCEPTED stage (no worker → never
    // accepted). We don't need to wait for them; move on after 2 s and let the
    // connection.close() in finally clean them up.
    await Promise.race([Promise.allSettled(ops), sleep(2000)]);
    await sleep(200); // let the event loop flush any pending unhandledRejection events

    console.log(`\nCaught errors:        ${caught.length}`);
    console.log(`Unhandled rejections: ${unhandledRejections.length}`);

    if (unhandledRejections.length > 0) {
      console.log('\nBUG REPRODUCED: unhandledRejection fired despite all errors being caught.');
      process.exitCode = 1;
    } else {
      console.log('\nNo unhandled rejections (bug not triggered or already fixed).');
    }
  } finally {
    bugCheckComplete = true; // stop counting — teardown will cause ECONNRESET on pending calls
    await connection.close();
    await env.teardown();
  }
}

main().catch((err) => {
  console.error('Fatal:', err);
  process.exit(1);
});
