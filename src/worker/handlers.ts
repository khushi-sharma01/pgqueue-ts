import { createHash } from 'node:crypto';
import type pg from 'pg';
import { HashPool } from './hash-pool.js';
import type { JobRow } from '../db/queries.js';

export interface HandlerContext {
  db: pg.Pool;
  hashPool: HashPool;
  // `inline` runs the hash on the event loop. It exists so benchmark S3 can show
  // what blocking the loop costs; workers default to the thread pool.
  hashExecution: 'threads' | 'inline';
  log: { warn: (obj: unknown, msg?: string) => void };
}

function hashInline(n: number): string {
  const hash = createHash('sha256');
  for (let i = 0; i < n; i += 1) hash.update(`block-${i}`);
  return hash.digest('hex');
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));

function int(value: unknown, fallback: number): number {
  const parsed = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(parsed) ? Math.trunc(parsed) : fallback;
}

// Built-in job types only: workers never run arbitrary user code, which keeps a
// benchmark run reproducible and the process safe.
export async function runHandler(job: JobRow, ctx: HandlerContext): Promise<void> {
  const payload = job.payload ?? {};

  switch (job.type) {
    case 'noop':
      return;

    // Test-only type from spec/worker-contract.md: it records its own runs so the
    // conformance suite can prove what happened to a job, including a killed run.
    case 'probe': {
      const { rows } = await ctx.db.query<{ id: string }>(
        'INSERT INTO job_runs (job_id, worker_id) VALUES ($1, $2) RETURNING id',
        [job.id, job.locked_by],
      );
      const runId = rows[0]?.id;
      await sleep(int(payload.ms, 1000));
      await ctx.db.query('UPDATE job_runs SET finished_at = clock_timestamp() WHERE id = $1', [
        runId,
      ]);
      return;
    }

    case 'flaky': {
      const p = typeof payload.p === 'number' ? payload.p : 0.5;
      if (Math.random() < p) {
        throw new Error(`flaky handler failed (p=${p})`);
      }
      return;
    }

    case 'hash': {
      const n = int(payload.n, 100_000);
      if (ctx.hashExecution === 'inline') {
        hashInline(n);
        return;
      }
      await ctx.hashPool.run(n);
      return;
    }

    case 'sleep': {
      await sleep(int(payload.ms, 1000));
      return;
    }

    default:
      throw new Error(`unknown job type "${job.type}"`);
  }
}
