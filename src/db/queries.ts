import type pg from 'pg';
import { pool as defaultPool } from './pool.js';

export type JobState = 'queued' | 'active' | 'completed' | 'dead';

export interface JobRow {
  id: string;
  queue: string;
  type: string;
  payload: Record<string, unknown>;
  state: JobState;
  priority: number;
  attempts: number;
  max_attempts: number;
  run_at: Date;
  locked_by: string | null;
  lease_token: string | null;
  locked_until: Date | null;
  idempotency_key: string | null;
  last_error: string | null;
  created_at: Date;
  finished_at: Date | null;
}

// Public shape from spec/openapi.yaml (no lease columns, no idempotency key).
export interface Job {
  id: string;
  queue: string;
  type: string;
  payload: Record<string, unknown>;
  state: JobState;
  priority: number;
  attempts: number;
  max_attempts: number;
  run_at: string;
  last_error: string | null;
  created_at: string;
  finished_at: string | null;
}

export interface QueueStats {
  queue: string;
  counts: { queued: number; active: number; completed: number; dead: number };
  oldest_queued_age_seconds: number | null;
}

export const JOB_COLUMNS = `id, queue, type, payload, state, priority, attempts, max_attempts,
  run_at, locked_by, lease_token, locked_until, idempotency_key, last_error, created_at, finished_at`;

// Same columns, qualified for statements that join another relation.
const JOB_COLUMNS_QUALIFIED = JOB_COLUMNS.split(',')
  .map((column) => `j.${column.trim()}`)
  .join(', ');

const iso = (value: Date | null): string | null => (value ? value.toISOString() : null);

export function toJob(row: JobRow): Job {
  return {
    id: row.id,
    queue: row.queue,
    type: row.type,
    payload: row.payload,
    state: row.state,
    priority: row.priority,
    attempts: row.attempts,
    max_attempts: row.max_attempts,
    run_at: row.run_at.toISOString(),
    last_error: row.last_error,
    created_at: row.created_at.toISOString(),
    finished_at: iso(row.finished_at),
  };
}

type Db = pg.Pool | pg.PoolClient | pg.Client;

export interface EnqueueInput {
  queue: string;
  type: string;
  payload: Record<string, unknown>;
  priority: number;
  delayMs: number;
  maxAttempts: number;
  idempotencyKey?: string | null;
}

// Idempotent enqueue: a duplicate (queue, idempotency_key) inserts nothing and the
// original row is returned instead, so a retried request never makes a second job.
export async function enqueueJob(
  input: EnqueueInput,
  db: Db = defaultPool,
): Promise<{ job: JobRow; created: boolean }> {
  const inserted = await db.query<JobRow>(
    `INSERT INTO jobs (id, queue, type, payload, state, priority, run_at, max_attempts,
                       idempotency_key)
     VALUES (gen_random_uuid(), $1, $2, $3::jsonb, 'queued', $4,
             now() + ($5::int * interval '1 millisecond'), $6, $7)
     ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
     RETURNING ${JOB_COLUMNS}`,
    [
      input.queue,
      input.type,
      JSON.stringify(input.payload),
      input.priority,
      input.delayMs,
      input.maxAttempts,
      input.idempotencyKey ?? null,
    ],
  );
  const insertedRow = inserted.rows[0];
  if (insertedRow) return { job: insertedRow, created: true };

  const existing = await db.query<JobRow>(
    `SELECT ${JOB_COLUMNS} FROM jobs WHERE queue = $1 AND idempotency_key = $2`,
    [input.queue, input.idempotencyKey],
  );
  const existingRow = existing.rows[0];
  if (!existingRow) {
    throw new Error(`idempotency conflict for queue ${input.queue} but no row was found`);
  }
  return { job: existingRow, created: false };
}

export async function getJob(id: string, db: Db = defaultPool): Promise<JobRow | undefined> {
  const { rows } = await db.query<JobRow>(`SELECT ${JOB_COLUMNS} FROM jobs WHERE id = $1`, [id]);
  return rows[0];
}

export async function getQueueStats(queue: string, db: Db = defaultPool): Promise<QueueStats> {
  const { rows } = await db.query<{
    state: JobState;
    n: number;
    oldest_queued_age_seconds: string | null;
  }>(
    `SELECT state,
            count(*)::int AS n,
            (EXTRACT(EPOCH FROM (now() - MIN(run_at) FILTER (WHERE state = 'queued'))))::text
              AS oldest_queued_age_seconds
     FROM jobs WHERE queue = $1 GROUP BY state`,
    [queue],
  );

  const counts = { queued: 0, active: 0, completed: 0, dead: 0 };
  let oldest: number | null = null;
  for (const row of rows) {
    counts[row.state] = row.n;
    if (row.oldest_queued_age_seconds !== null) {
      oldest = Math.max(0, Number(row.oldest_queued_age_seconds));
    }
  }
  return { queue, counts, oldest_queued_age_seconds: oldest };
}

// Claim up to `limit` jobs in one statement. SKIP LOCKED lets many workers claim
// concurrently from the same table without blocking each other or double claiming.
export async function claimJobs(
  queues: string[],
  workerId: string,
  limit: number,
  leaseSeconds: number,
  db: Db = defaultPool,
): Promise<JobRow[]> {
  const { rows } = await db.query<JobRow>(
    `WITH next AS (
       SELECT id FROM jobs
       WHERE queue = ANY($1::text[]) AND state = 'queued' AND run_at <= now()
       ORDER BY priority DESC, run_at
       LIMIT $2
       FOR UPDATE SKIP LOCKED
     )
     UPDATE jobs j
     SET state = 'active',
         locked_by = $3,
         lease_token = gen_random_uuid(),
         locked_until = clock_timestamp() + make_interval(secs => $4::double precision),
         attempts = attempts + 1
     FROM next
     WHERE j.id = next.id
     RETURNING ${JOB_COLUMNS_QUALIFIED}`,
    [queues, limit, workerId, leaseSeconds],
  );
  return rows;
}

// Fenced: only the worker that holds the lease can extend it.
export interface Lease {
  id: string;
  token: string;
}

export async function heartbeatJobs(
  leases: Lease[],
  workerId: string,
  leaseSeconds: number,
  db: Db = defaultPool,
): Promise<string[]> {
  if (leases.length === 0) return [];
  const { rows } = await db.query<{ id: string }>(
    `UPDATE jobs j
     SET locked_until = clock_timestamp() + make_interval(secs => $4::double precision)
     FROM unnest($1::uuid[], $2::uuid[]) AS held(id, token)
     WHERE j.id = held.id AND j.lease_token = held.token
       AND j.state = 'active' AND j.locked_by = $3
       AND j.locked_until > clock_timestamp()
     RETURNING j.id`,
    [leases.map((l) => l.id), leases.map((l) => l.token), workerId, leaseSeconds],
  );
  return rows.map((r) => r.id);
}

// Fenced ack: false means the lease was lost (reaper requeued it), so the result
// must be discarded instead of overwriting whatever the new owner does.
export async function ackJob(
  jobId: string,
  workerId: string,
  token: string,
  db: Db = defaultPool,
): Promise<boolean> {
  const { rowCount } = await db.query(
    `UPDATE jobs
     SET state = 'completed', finished_at = now(), locked_by = NULL, lease_token = NULL, locked_until = NULL
     WHERE id = $1 AND state = 'active' AND locked_by = $2
       AND lease_token = $3 AND locked_until > clock_timestamp()`,
    [jobId, workerId, token],
  );
  return (rowCount ?? 0) > 0;
}

export async function failJob(
  jobId: string,
  workerId: string,
  token: string,
  error: string,
  retryDelaySeconds: number,
  db: Db = defaultPool,
): Promise<JobState | undefined> {
  const { rows } = await db.query<{ state: JobState }>(
    `UPDATE jobs
     SET state = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
         finished_at = CASE WHEN attempts >= max_attempts THEN now() ELSE NULL END,
         last_error = $4,
         locked_by = NULL,
         lease_token = NULL,
         locked_until = NULL,
         run_at = CASE WHEN attempts >= max_attempts THEN run_at
                       ELSE now() + make_interval(secs => $5::double precision) END
     WHERE id = $1 AND state = 'active' AND locked_by = $2
       AND lease_token = $3 AND locked_until > clock_timestamp()
     RETURNING state`,
    [jobId, workerId, token, error, retryDelaySeconds],
  );
  return rows[0]?.state;
}

export interface Reaped {
  id: string;
  queue: string;
  state: JobState;
  attempts: number;
}

// Expired leases go back to queued, or to dead when the job has no attempts left,
// so a job that crashes its worker every time cannot loop forever.
export async function reapExpiredLeases(db: Db = defaultPool): Promise<Reaped[]> {
  const { rows } = await db.query<Reaped>(
    `UPDATE jobs
     SET state = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
         finished_at = CASE WHEN attempts >= max_attempts THEN now() ELSE NULL END,
         last_error = CASE WHEN attempts >= max_attempts
                           THEN COALESCE(last_error, 'lease expired with no attempts left')
                           ELSE last_error END,
         locked_by = NULL,
         lease_token = NULL,
         locked_until = NULL,
         run_at = CASE WHEN attempts >= max_attempts THEN run_at ELSE now() END
     WHERE state = 'active' AND locked_until <= clock_timestamp()
     RETURNING id, queue, state, attempts`,
  );
  return rows;
}

export async function requeueJob(jobId: string, db: Db = defaultPool): Promise<JobRow | undefined> {
  const { rows } = await db.query<JobRow>(
    `UPDATE jobs
     SET state = 'queued', attempts = 0, last_error = NULL, locked_by = NULL,
         lease_token = NULL, locked_until = NULL, finished_at = NULL, run_at = now()
     WHERE id = $1 AND state = 'dead'
     RETURNING ${JOB_COLUMNS}`,
    [jobId],
  );
  return rows[0];
}
