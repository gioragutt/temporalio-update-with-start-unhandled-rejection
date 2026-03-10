import { condition, defineUpdate, log, setHandler } from '@temporalio/workflow';

export const enqueueItem = defineUpdate<boolean, [string]>('enqueueItem');

export async function queueWorkflow(): Promise<void> {
  const queue: string[] = [];
  setHandler(enqueueItem, (item: string) => {
    log.info('Enqueuing item', { item });
    queue.push(item);
    return true;
  });
  await condition(() => false, '1 hour');
}
