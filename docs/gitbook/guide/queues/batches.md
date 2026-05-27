# Working with batches

BullMQ uses the word "batch" for a few related workflows. In open source BullMQ
you can add many jobs atomically, model one batch as one job, or create many
related jobs at once with flows. Processing several waiting jobs in one worker
callback is provided by [BullMQ Pro batches](../../bullmq-pro/batches.md).

## Add many jobs to one queue

Use `Queue.addBulk` when you already have a list of independent jobs and want
to add them to the same queue in one operation:

```typescript
import { Queue } from 'bullmq';

const queue = new Queue('invoices', { connection });

await queue.addBulk([
  { name: 'send', data: { invoiceId: 'A-100' } },
  { name: 'send', data: { invoiceId: 'A-101' } },
  { name: 'send', data: { invoiceId: 'A-102' } },
]);
```

This is the right tool when every item should still be processed and retried as
its own job. See [Adding jobs in bulk](adding-bulks.md) for the API details.

## Add related jobs with flows

If a batch is really a group of related jobs with dependencies, use
`FlowProducer.addBulk` or a single flow with children. This keeps each job
observable while letting BullMQ track parent and child relationships.

```typescript
import { FlowProducer } from 'bullmq';

const flow = new FlowProducer({ connection });

await flow.addBulk([
  {
    name: 'import-file',
    queueName: 'imports',
    data: { fileId: 'first.csv' },
    children: [
      {
        name: 'parse',
        queueName: 'import-steps',
        data: { fileId: 'first.csv' },
      },
      {
        name: 'index',
        queueName: 'import-steps',
        data: { fileId: 'first.csv' },
      },
    ],
  },
  {
    name: 'import-file',
    queueName: 'imports',
    data: { fileId: 'second.csv' },
    children: [
      {
        name: 'parse',
        queueName: 'import-steps',
        data: { fileId: 'second.csv' },
      },
      {
        name: 'index',
        queueName: 'import-steps',
        data: { fileId: 'second.csv' },
      },
    ],
  },
]);
```

See [Adding flows in bulk](../flows/adding-bulks.md) for more details.

## Model a batch as one job

When a batch must be processed as one unit, another simple pattern is to put
the items in a single job payload:

```typescript
await queue.add('send-batch', {
  invoiceIds: ['A-100', 'A-101', 'A-102'],
});
```

```typescript
import { Worker } from 'bullmq';

const worker = new Worker(
  'invoices',
  async job => {
    for (const invoiceId of job.data.invoiceIds) {
      await sendInvoice(invoiceId);
    }

    return { sent: job.data.invoiceIds.length };
  },
  { connection },
);
```

This is useful when all items share the same retry, timeout, and completion
semantics. If each item needs separate retries or separate progress tracking,
prefer individual jobs with `addBulk` or flows.

## Worker-side batch processing

Open source BullMQ workers receive one job per processor call. If you need the
worker to receive up to N waiting jobs in one callback, use
[BullMQ Pro batches](../../bullmq-pro/batches.md). Pro batches also document
the failure semantics and event handling differences that come from wrapping
several jobs in one batch.

## Real-time updates

For live UIs, pair a batch pattern with `QueueEvents` and job progress updates.
For example, a worker can report progress for a single batch job:

```typescript
import { Worker } from 'bullmq';

const worker = new Worker(
  'invoices',
  async job => {
    const invoiceIds = job.data.invoiceIds;

    for (const [index, invoiceId] of invoiceIds.entries()) {
      await sendInvoice(invoiceId);
      await job.updateProgress({
        completed: index + 1,
        total: invoiceIds.length,
      });
    }
  },
  { connection },
);
```

Then a web process can listen from one place:

```typescript
import { QueueEvents } from 'bullmq';

const queueEvents = new QueueEvents('invoices', { connection });

queueEvents.on('progress', ({ jobId, data }) => {
  // Forward this to a websocket, SSE response, or dashboard store.
  console.log(jobId, data);
});
```

See [Events](../events/README.md) for the full `QueueEvents` overview.
