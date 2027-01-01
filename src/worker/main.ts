import os from 'node:os';
import pino from 'pino';
import {
  ackJob,
  claimJobs,
  failJob,
  heartbeatJobs,
  reapExpiredLeases,
  type JobRow,
} from '../db/queries.js';
import { config } from '../config.js';
import { Wakeup } from './wakeup.js';
import {
  claims,
  notifications,
  heartbeats,
  jobs as jobMetrics,
  duration,
  executing,
  reaped as reapMetrics,
  startMetrics,
} from '../metrics/index.js';
import { createPool } from '../db/pool.js';
import { HashPool } from './hash-pool.js';
import { runHandler } from './handlers.js';
import { retryDelaySeconds } from './backoff.js';

// A playground child must not outlive its local orchestrator.
if (process.env.PGQUEUE_DEMO_CHILD === 'true' && process.connected) {
  process.on('disconnect', () => process.exit(1));
}

const log = pino({ name: 'worker', level: process.env.LOG_LEVEL ?? 'info' });

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function required(name: string): string {
  const value = process.env[name];
  if (!value) {
    log.error(`${name} is required`);
    process.exit(1);
  }
  return value;
}

function positiveNumber(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    log.error(`${name} must be a positive number, got "${raw}"`);
    process.exit(1);
  }
  return parsed;
}

const queues = required('QUEUES')
  .split(',')
  .map((queue) => queue.trim())
  .filter(Boolean);
const concurrency = Math.trunc(positiveNumber('WORKER_CONCURRENCY', 4));
const leaseSeconds = positiveNumber('LEASE_SECONDS', 30);
const reaperIntervalSeconds = positiveNumber('REAPER_INTERVAL_SECONDS', 5);
const claimBatch = Math.trunc(positiveNumber('CLAIM_BATCH', 4));
const hashExecution = process.env.HASH_EXECUTION === 'inline' ? 'inline' : 'threads';
const claimMode = process.env.CLAIM_MODE ?? 'notify';
if (!['notify', 'poll'].includes(claimMode)) throw new Error('Invalid CLAIM_MODE');
const idlePollMs = positiveNumber('IDLE_POLL_MS', claimMode === 'notify' ? 1000 : 100);
const reaperMode = process.env.REAPER_MODE ?? 'embedded';
if (!['embedded', 'disabled'].includes(reaperMode)) throw new Error('Invalid REAPER_MODE');
const wakeup = new Wakeup(config.databaseUrl, queues, (event) => {
  notifications.inc({ event });
  if (event === 'notification') log.debug({ event }, 'listener event');
  else log.info({ event }, 'listener event');
});
let metrics: Awaited<ReturnType<typeof startMetrics>>;
// Heartbeat interval is LEASE_SECONDS / 3, per spec/worker-contract.md.
const heartbeatIntervalMs = Math.max(100, (leaseSeconds * 1000) / 3);
const shutdownGraceMs = 30_000;

const db = createPool(Math.max(6, concurrency + 4));
const hashPool = new HashPool();
const hostname = os.hostname();

// `<hostname>-<pid>-<loop index>`, the format the crash test reads a pid from.
const workerIdFor = (loopIndex: number) => `${hostname}-${process.pid}-${loopIndex}`;

let stopping = false;
const inFlight = new Set<Promise<void>>();

async function runJob(workerId: string, job: JobRow, held: Map<string, string>): Promise<void> {
  const endTimer = duration.startTimer();
  executing.inc();
  try {
    await runHandler(job, { db, hashPool, hashExecution, log });
    const acked = await ackJob(job.id, workerId, job.lease_token!, db);
    jobMetrics.inc({ result: acked ? 'completed' : 'lease_lost' });
    if (!acked) {
      // The lease was lost while the handler ran: the reaper has already handed
      // this job to another worker, so this result is discarded.
      log.warn({ jobId: job.id, workerId }, 'lease lost before ack, result discarded');
    }
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    try {
      const state = await failJob(
        job.id,
        workerId,
        job.lease_token!,
        message.slice(0, 2000),
        retryDelaySeconds(job.attempts),
        db,
      );
      jobMetrics.inc({ result: state ?? 'lease_lost' });
      if (state === undefined) {
        log.warn({ jobId: job.id, workerId }, 'lease lost before fail, reaper will requeue');
      } else if (state === 'dead') {
        log.warn({ jobId: job.id, attempts: job.attempts }, 'job moved to dead after max attempts');
      }
    } catch (failErr) {
      jobMetrics.inc({ result: 'db_error' });
      log.error({ err: failErr, jobId: job.id }, 'could not record job failure');
    }
  } finally {
    held.delete(job.id);
    executing.dec();
    endTimer();
  }
}

async function claimLoop(loopIndex: number): Promise<void> {
  const workerId = workerIdFor(loopIndex);
  // Jobs claimed by this loop that it still owns, including the rest of a batch
  // that has not started yet, so every lease it holds stays alive.
  const held = new Map<string, string>();
  let renewing = false;
  const heartbeat = setInterval(async () => {
    if (held.size === 0 || renewing) return;
    renewing = true;
    const snapshot = [...held].map(([id, token]) => ({ id, token }));
    try {
      const renewed = new Set(await heartbeatJobs(snapshot, workerId, leaseSeconds, db));
      heartbeats.inc({ result: 'ok' });
      for (const { id, token } of snapshot) {
        if (!renewed.has(id) && held.get(id) === token) held.delete(id);
      }
    } catch (err) {
      heartbeats.inc({ result: 'error' });
      log.warn({ err }, 'heartbeat failed');
    } finally {
      renewing = false;
    }
  }, heartbeatIntervalMs);

  try {
    while (!stopping) {
      const version = wakeup.version();
      let jobs: JobRow[];
      try {
        jobs = await claimJobs(queues, workerId, claimBatch, leaseSeconds, db);
        claims.inc({ result: jobs.length ? 'claimed' : 'empty' });
      } catch (err) {
        claims.inc({ result: 'error' });
        log.error({ err }, 'claim failed, backing off');
        await sleep(500);
        continue;
      }

      if (jobs.length === 0) {
        await wakeup.wait(version, idlePollMs);
        continue;
      }

      for (const job of jobs) held.set(job.id, job.lease_token!);
      for (const job of jobs) {
        if (stopping) break;
        const token = held.get(job.id);
        if (!token) continue;
        // Revalidate ownership immediately before running an unstarted claim.
        try {
          const renewed = await heartbeatJobs([{ id: job.id, token }], workerId, leaseSeconds, db);
          if (!renewed.length) {
            held.delete(job.id);
            continue;
          }
        } catch (err) {
          held.delete(job.id);
          log.warn({ err, jobId: job.id }, 'cannot verify lease before execution');
          continue;
        }
        if (stopping) break;
        const work = runJob(workerId, job, held);
        inFlight.add(work);
        try {
          await work;
        } finally {
          inFlight.delete(work);
        }
        if (stopping) break;
      }
    }
  } finally {
    clearInterval(heartbeat);
  }
}

async function reaperLoop(): Promise<void> {
  while (!stopping) {
    try {
      const reaped = await reapExpiredLeases(db);
      for (const job of reaped) {
        reapMetrics.inc({ state: job.state });
        log.warn(
          { jobId: job.id, queue: job.queue, attempts: job.attempts, state: job.state },
          'expired lease reaped',
        );
      }
    } catch (err) {
      log.error({ err }, 'reaper pass failed');
    }
    await sleep(reaperIntervalSeconds * 1000);
  }
}

async function shutdown(signal: string): Promise<void> {
  if (stopping) return;
  stopping = true;
  await wakeup.close();
  metrics?.close();
  log.info({ signal, inFlight: inFlight.size }, 'shutting down, finishing in-flight jobs');

  // Stop claiming, give in-flight jobs up to 30 s to finish and ack, then leave.
  await Promise.race([Promise.allSettled([...inFlight]), sleep(shutdownGraceMs)]);
  await hashPool.close().catch(() => undefined);
  await db.end().catch(() => undefined);
  process.exit(0);
}

async function main(): Promise<void> {
  log.info(
    { queues, concurrency, leaseSeconds, reaperIntervalSeconds, claimBatch, pid: process.pid },
    'worker starting',
  );

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  metrics = await startMetrics();
  if (claimMode === 'notify') wakeup.start();
  const loops = Array.from({ length: concurrency }, (_, index) => claimLoop(index));
  await Promise.all([...(reaperMode === 'embedded' ? [reaperLoop()] : []), ...loops]);
}

main().catch((err) => {
  log.error({ err }, 'worker crashed');
  process.exit(1);
});
