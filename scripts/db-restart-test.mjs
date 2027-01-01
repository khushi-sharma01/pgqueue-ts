// Destructive test: use ONLY a disposable database. Commands are operator-provided
// locally or by CI, never exposed through the API or playground.
import { spawn, execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import assert from 'node:assert/strict';
import pg from 'pg';
const url = process.env.DATABASE_URL;
const stop = process.env.DB_STOP_COMMAND,
  start = process.env.DB_START_COMMAND;
if (!url || !stop || !start || process.env.ALLOW_DB_RESTART_TEST !== 'true')
  throw new Error('Explicit disposable DB restart test configuration required');
const pool = new pg.Pool({ connectionString: url, connectionTimeoutMillis: 1000 });
pool.on('error', () => {});
const queue = 'restart-' + randomUUID(),
  id = randomUUID();
const children = [];
let down = false;
function worker() {
  const child = spawn(process.execPath, ['dist/src/worker/main.js'], {
    env: {
      ...process.env,
      QUEUES: queue,
      WORKER_CONCURRENCY: '1',
      CLAIM_BATCH: '1',
      LEASE_SECONDS: '2',
      REAPER_INTERVAL_SECONDS: '0.2',
      IDLE_POLL_MS: '300',
      METRICS_PORT: '0',
    },
    stdio: 'inherit',
  });
  children.push(child);
  return child;
}
async function until(fn, timeout = 30000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    try {
      const result = await fn();
      if (result) return result;
    } catch {
      /* DB may be offline */
    }
    await sleep(100);
  }
  throw new Error('Timed out waiting for DB restart experiment');
}
try {
  await pool.query(
    "INSERT INTO jobs(id,queue,type,payload,state,max_attempts) VALUES($1,$2,'probe','{\"ms\":16000}','queued',3)",
    [id, queue],
  );
  const a = worker();
  await until(
    async () => (await pool.query('SELECT id FROM job_runs WHERE job_id=$1', [id])).rowCount === 1,
  );
  execFileSync('sh', ['-c', stop], { stdio: 'inherit' });
  down = true;
  await sleep(3200); // longer than lease
  const b = worker();
  execFileSync('sh', ['-c', start], { stdio: 'inherit' });
  down = false;
  await until(
    async () =>
      (await pool.query('SELECT count(*)::int n FROM job_runs WHERE job_id=$1', [id])).rows[0].n ===
      2,
  );
  assert.equal(a.exitCode, null);
  assert.equal(b.exitCode, null);
  const job = await until(async () => {
    const r = (await pool.query('SELECT state, attempts FROM jobs WHERE id=$1', [id])).rows[0];
    return r?.state === 'completed' && r;
  }, 45000);
  assert.equal(job.attempts, 2);
  const runs = (
    await pool.query(
      'SELECT worker_id, started_at, finished_at FROM job_runs WHERE job_id=$1 ORDER BY id',
      [id],
    )
  ).rows;
  assert.notEqual(runs[0].worker_id, runs[1].worker_id);
  assert.ok(runs[1].finished_at);
  console.log(
    'DATABASE RESTART RECOVERY PASSED: two attempts on different workers; final state completed',
  );
} finally {
  if (down) execFileSync('sh', ['-c', start], { stdio: 'inherit' });
  for (const child of children) child.kill('SIGKILL');
  await pool.query('DELETE FROM job_runs WHERE job_id=$1', [id]).catch(() => {});
  await pool.query('DELETE FROM jobs WHERE id=$1', [id]).catch(() => {});
  await pool.end();
}
