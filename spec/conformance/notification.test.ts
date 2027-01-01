import { afterAll, expect, it } from 'vitest';
import { Wakeup } from '../../src/worker/wakeup.js';
import { enqueueJob } from '../../src/db/queries.js';
import { DATABASE_URL, pool, sleep, uniqueQueue } from './helpers.js';

afterAll(() => pool.end());
it('delivers only committed ready jobs and protects the empty-claim race', async () => {
  const queue = uniqueQueue('notify');
  const events: string[] = [];
  const listener = new Wakeup(DATABASE_URL, [queue], (event) => events.push(event));
  const client = await pool.connect();
  const input = { queue, type: 'noop', payload: {}, priority: 0, delayMs: 0, maxAttempts: 3 };
  try {
    listener.start();
    const deadline = Date.now() + 5000;
    while (!events.includes('connected') && Date.now() < deadline) await sleep(25);
    expect(events).toContain('connected');
    const initial = listener.version();
    await client.query('BEGIN');
    await enqueueJob(input, client);
    await sleep(100);
    expect(listener.version()).toBe(initial);
    await client.query('ROLLBACK');
    await sleep(100);
    expect(listener.version()).toBe(initial);
    await enqueueJob({ ...input, queue: uniqueQueue() }, pool);
    await sleep(100);
    expect(listener.version()).toBe(initial);
    await enqueueJob(input, pool);
    await listener.wait(initial, 5000);
    expect(events).toContain('notification');
    expect(listener.version()).toBeGreaterThan(initial);
    const start = Date.now();
    await listener.wait(initial, 5000); // notification arrived before wait
    expect(Date.now() - start).toBeLessThan(1000);
    const before = listener.version();
    await enqueueJob({ ...input, delayMs: 10000 }, pool);
    await listener.wait(before, 150); // bounded fallback for delayed jobs
    expect(listener.version()).toBe(before);
  } finally {
    await client.query('ROLLBACK').catch(() => undefined);
    client.release();
    await listener.close();
    await pool.query('DELETE FROM jobs WHERE queue = $1', [queue]);
  }
}, 15000);
