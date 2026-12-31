import { afterAll, expect, it } from 'vitest';
import { pool, uniqueQueue } from './helpers.js';
import {
  ackJob,
  claimJobs,
  enqueueJob,
  failJob,
  heartbeatJobs,
  reapExpiredLeases,
} from '../../src/db/queries.js';

afterAll(() => pool.end());

it('rejects expired claims and old tokens even when the same worker reclaims', async () => {
  const queue = uniqueQueue('fence');
  const { job } = await enqueueJob(
    { queue, type: 'noop', payload: {}, priority: 0, delayMs: 0, maxAttempts: 3 },
    pool,
  );
  const [first] = await claimJobs([queue], 'same-worker', 1, 30, pool);
  const old = first!.lease_token!;
  await pool.query(
    "UPDATE jobs SET locked_until = clock_timestamp() - interval '1 second' WHERE id = $1",
    [job.id],
  );
  expect(await heartbeatJobs([{ id: job.id, token: old }], 'same-worker', 30, pool)).toEqual([]);
  expect(await ackJob(job.id, 'same-worker', old, pool)).toBe(false);
  expect(await failJob(job.id, 'same-worker', old, 'stale', 0, pool)).toBeUndefined();
  await reapExpiredLeases(pool);
  const [second] = await claimJobs([queue], 'same-worker', 1, 30, pool);
  expect(second!.lease_token).not.toBe(old);
  expect(await ackJob(job.id, 'same-worker', old, pool)).toBe(false);
  expect(await failJob(job.id, 'same-worker', old, 'stale', 0, pool)).toBeUndefined();
  expect(await heartbeatJobs([{ id: job.id, token: old }], 'same-worker', 30, pool)).toEqual([]);
  expect(await ackJob(job.id, 'same-worker', second!.lease_token!, pool)).toBe(true);
});

it('heartbeats a whole claimed batch while the first job is running', async () => {
  const queue = uniqueQueue('batch');
  const { startWorker, stopAllWorkers, waitForAllFinished } = await import('./helpers.js');
  try {
    await pool.query(
      `INSERT INTO jobs (id, queue, type, payload, state)
      SELECT gen_random_uuid(), $1, 'probe', '{"ms": 1400}', 'queued' FROM generate_series(1, 3)`,
      [queue],
    );
    startWorker({
      queue,
      concurrency: 1,
      claimBatch: 3,
      leaseSeconds: 2,
      reaperIntervalSeconds: 0.2,
    });
    await waitForAllFinished(queue, 3, 25000);
    const { rows } = await pool.query('SELECT attempts FROM jobs WHERE queue = $1', [queue]);
    expect(rows.map((r) => r.attempts)).toEqual([1, 1, 1]);
  } finally {
    stopAllWorkers();
  }
}, 30000);
