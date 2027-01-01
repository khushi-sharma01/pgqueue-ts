import pino from 'pino';
import pg from 'pg';
import { setTimeout as sleep } from 'node:timers/promises';
import { config } from '../config.js';
import { reapExpiredLeases } from '../db/queries.js';
import { leader, reaped, startMetrics } from '../metrics/index.js';

const log = pino({ name: 'reaper', level: process.env.LOG_LEVEL ?? 'info' });
const interval = Number(process.env.REAPER_INTERVAL_SECONDS ?? 5) * 1000;
if (!Number.isFinite(interval) || interval <= 0) throw new Error('Invalid reaper interval');
const abort = new AbortController();
for (const sig of ['SIGINT', 'SIGTERM'] as const) process.on(sig, () => abort.abort());
const metrics = await startMetrics();
const pause = () => sleep(interval, undefined, { signal: abort.signal }).catch(() => undefined);

// A session advisory lock is held on exactly the connection executing recovery.
// On connection loss the DB releases the lock; standby processes contend again.
while (!abort.signal.aborted) {
  const client = new pg.Client({
    connectionString: config.databaseUrl,
    connectionTimeoutMillis: 3000,
    keepAlive: true,
  });
  let lost = false;
  client.on('error', () => {
    lost = true;
    leader.set(0);
  });
  client.on('end', () => {
    lost = true;
    leader.set(0);
  });
  try {
    await client.connect();
    let elected = false;
    while (!abort.signal.aborted && !lost) {
      if (!elected) {
        const { rows } = await client.query('SELECT pg_try_advisory_lock(81024002) AS acquired');
        elected = rows[0]?.acquired === true;
        if (elected) {
          leader.set(1);
          log.info('reaper elected leader');
        }
      }
      if (elected && !abort.signal.aborted) {
        for (const job of await reapExpiredLeases(client)) {
          reaped.inc({ state: job.state });
          log.warn({ jobId: job.id, queue: job.queue, state: job.state }, 'expired lease reaped');
        }
      }
      await pause();
    }
  } catch (err) {
    log.warn({ err }, 'reaper connection lost');
  } finally {
    leader.set(0);
    await client.end().catch(() => undefined);
  }
  if (!abort.signal.aborted) await pause();
}
metrics?.close();
