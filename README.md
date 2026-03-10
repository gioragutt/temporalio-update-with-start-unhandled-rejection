# Bug Reproduction: `executeUpdateWithStart` leaks unhandled Promise rejection

Reproduces a bug in `@temporalio/client` ≤ 1.14.1 where `executeUpdateWithStart`
leaks a rejected Promise that the caller cannot reach with `.catch()`, causing Node.js
to fire `unhandledRejection` and terminate the process.

## Root cause

`WithStartWorkflowOperation` creates `workflowHandlePromise` eagerly in its constructor
with no `.catch()` attached:

```ts
// workflow-client.ts ~line 487
this.workflowHandlePromise = new Promise<WorkflowHandle<T>>((resolve, reject) => {
  this[withStartWorkflowOperationResolve] = resolve;
  this[withStartWorkflowOperationReject] = reject;
});
```

When `executeMultiOperation` fails at the gRPC level before any response is received
(`seenStart === false`), the SDK's internal handler does two things:

```ts
// workflow-client.ts ~line 1114-1130
} catch (thrownError) {
  if (!seenStart) {
    onStartError(err); // ① rejects workflowHandlePromise
  }
  throw err;           // ② re-throws to caller
}
```

- ① rejects `workflowHandlePromise`, which has no `.catch()` handler and is never
  awaited by the SDK after a failure.
- ② re-throws to the caller, who catches it normally.

The caller's `.catch()` handles ②, but ① has already created an uncaught rejected
Promise → `unhandledRejection` fires and kills the process.

## Trigger condition

Any gRPC-level error from `executeMultiOperation` before the first response. The most
reliable trigger: exceed `MaxConcurrentUpdatesPerWorkflow` (server default: 10). With
no running worker, updates pile up as `ADMITTED`; the 11th concurrent call returns
`RESOURCE_EXHAUSTED`, which takes the failing code path.

## Run

```bash
npm install
npm run reproduce
```

### Expected output (bug present)

```
UNHANDLED REJECTION: limit on number of concurrent in-flight updates has been reached (10)

Caught errors:        1
Unhandled rejections: 1

BUG REPRODUCED: unhandledRejection fired despite all errors being caught.
```

### Expected output (bug fixed)

```
Caught errors:        1
Unhandled rejections: 0

No unhandled rejections (bug not triggered or already fixed).
```

## Suggested fix

The SDK already uses this pattern in `packages/worker/src/activity.ts` (line 98) and
`packages/worker/src/worker.ts` (line 640), and documents it in
`packages/worker/src/errors.ts` (lines 18–20).

```diff
 this.workflowHandlePromise = new Promise<WorkflowHandle<T>>((resolve, reject) => {
   this[withStartWorkflowOperationResolve] = resolve;
   this[withStartWorkflowOperationReject] = reject;
 });
+// Prevent unhandled rejection if executeUpdateWithStart fails before any response
+// is received. The error already propagates via the executeUpdateWithStart promise.
+this.workflowHandlePromise.catch(() => undefined);
```

## Workaround (until fixed)

Attach `.catch()` to `startOp.workflowHandle()` before calling `executeUpdateWithStart`:

```ts
const startOp = new WithStartWorkflowOperation(queueWorkflow, { ... });
startOp.workflowHandle().catch(() => undefined); // suppress potential unhandled rejection
await client.workflow.executeUpdateWithStart(enqueueItem, {
  startWorkflowOperation: startOp,
  ...
});
```

## Environment

- SDK: `@temporalio/client` 1.14.1
- Server: Temporal 1.30.1 / CLI 1.6.1 (embedded via `@temporalio/testing`)
- Node.js: 22
- OS: macOS Darwin 25.3.0
