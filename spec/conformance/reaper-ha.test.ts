import { spawn, type ChildProcess } from 'node:child_process';
import { afterAll, expect, it } from 'vitest';
import { DATABASE_URL, pool, sleep, uniqueQueue } from './helpers.js';
import { claimJobs, enqueueJob } from '../../src/db/queries.js';

afterAll(() => pool.end());
function runReaper() {
  const child = spawn(process.execPath, ['dist/src/reaper/main.js'], {
    env: { ...process.env, DATABASE_URL, REAPER_INTERVAL_SECONDS: '0.2', METRICS_PORT: '0' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const logs: string[] = [];
  child.stdout.on('data', (chunk) => logs.push(String(chunk)));
  child.stderr.on('data', (chunk) => logs.push(String(chunk)));
  return { child, logs };
}
async function until(condition: () => boolean | Promise<boolean>, timeout = 8000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await sleep(50);
  }
  throw new Error('Condition did not become true');
}
async function kill(child: ChildProcess) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  await new Promise<void>((resolve) => {
    child.once('exit', () => resolve());
    child.kill('SIGKILL');
  });
}
it('elects exactly one reaper and recovers after leader SIGKILL', async () => {
  const a = runReaper(),
    b = runReaper();
  const queue = uniqueQueue('reaper-ha');
  const elected = (x: typeof a) => x.logs.join('').includes('reaper elected leader');
  try {
    await until(() => elected(a) || elected(b));
    await sleep(500);
    expect([elected(a), elected(b)].filter(Boolean)).toHaveLength(1);
    const [first, second] = elected(a) ? [a, b] : [b, a];
    await kill(first.child);
    await until(() => elected(second));
    const { job } = await enqueueJob(
      { queue, type: 'noop', payload: {}, priority: 0, delayMs: 0, maxAttempts: 3 },
      pool,
    );
    await claimJobs([queue], 'crashed-worker', 1, 0.2, pool);
    await until(
      async () =>
        (await pool.query('SELECT state FROM jobs WHERE id=$1', [job.id])).rows[0]?.state ===
        'queued',
    );
    await until(() => second.logs.join('').includes('expired lease reaped'));
  } finally {
    await Promise.all([kill(a.child), kill(b.child)]);
    await pool.query('DELETE FROM jobs WHERE queue=$1', [queue]);
  }
}, 20000);
