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
import { createPool } from '../db/pool.js';
import { HashPool } from './hash-pool.js';
import { runHandler } from './handlers.js';
import { retryDelaySeconds } from './backoff.js';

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
const idlePollMs = 100;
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

async function runJob(workerId: string, job: JobRow, held: Set<string>): Promise<void> {
  try {
    await runHandler(job, { db, hashPool, hashExecution, log });
    const acked = await ackJob(job.id, workerId, db);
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
        message.slice(0, 2000),
        retryDelaySeconds(job.attempts),
        db,
      );
      if (state === undefined) {
        log.warn({ jobId: job.id, workerId }, 'lease lost before fail, reaper will requeue');
      } else if (state === 'dead') {
        log.warn({ jobId: job.id, attempts: job.attempts }, 'job moved to dead after max attempts');
      }
    } catch (failErr) {
      log.error({ err: failErr, jobId: job.id }, 'could not record job failure');
    }
  } finally {
    held.delete(job.id);
  }
}

async function claimLoop(loopIndex: number): Promise<void> {
  const workerId = workerIdFor(loopIndex);
  // Jobs claimed by this loop that it still owns, including the rest of a batch
  // that has not started yet, so every lease it holds stays alive.
  const held = new Set<string>();
  const heartbeat = setInterval(() => {
    if (held.size === 0) return;
    heartbeatJobs([...held], workerId, leaseSeconds, db).catch((err: unknown) => {
      log.warn({ err }, 'heartbeat failed');
    });
  }, heartbeatIntervalMs);

  try {
    while (!stopping) {
      let jobs: JobRow[];
      try {
        jobs = await claimJobs(queues, workerId, claimBatch, leaseSeconds, db);
      } catch (err) {
        log.error({ err }, 'claim failed, backing off');
        await sleep(500);
        continue;
      }

      if (jobs.length === 0) {
        await sleep(idlePollMs);
        continue;
      }

      for (const job of jobs) {
        held.add(job.id);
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

  const loops = Array.from({ length: concurrency }, (_, index) => claimLoop(index));
  await Promise.all([reaperLoop(), ...loops]);
}

main().catch((err) => {
  log.error({ err }, 'worker crashed');
  process.exit(1);
});
