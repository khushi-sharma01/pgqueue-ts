// Repeatable paired idle-polling + short-job drain benchmark. Disposable DB only.
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { writeFile, mkdir } from 'node:fs/promises';
import os from 'node:os';
import pg from 'pg';
const url = process.env.DATABASE_URL ?? 'postgres://pgqueue:pgqueue@127.0.0.1:5432/pgqueue';
const pool = new pg.Pool({ connectionString: url });
const port = 19091,
  sampleMs = 5000,
  jobCount = 1000;
const results = [];
async function readMetrics() {
  const res = await fetch('http://127.0.0.1:' + port + '/metrics');
  if (!res.ok) throw new Error('metrics unavailable');
  return await res.text();
}
const metric = (text, name, labels) =>
  Number(
    text
      .split('\n')
      .find((line) => line.startsWith(name + labels + ' '))
      ?.split(' ')
      .at(-1) ?? 0,
  );
async function until(fn, ms = 15000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    try {
      const x = await fn();
      if (x) return x;
    } catch {}
    await sleep(50);
  }
  throw new Error('benchmark timeout');
}
for (let run = 1; run <= 3; run++) {
  for (const mode of run % 2 ? ['poll', 'notify'] : ['notify', 'poll']) {
    const queue = 'bench-notify-' + randomUUID();
    const env = {
      ...process.env,
      DATABASE_URL: url,
      QUEUES: queue,
      CLAIM_MODE: mode,
      IDLE_POLL_MS: mode === 'poll' ? '100' : '1000',
      WORKER_CONCURRENCY: '4',
      CLAIM_BATCH: '4',
      REAPER_MODE: 'disabled',
      METRICS_PORT: String(port),
      METRICS_HOST: '127.0.0.1',
      LOG_LEVEL: 'warn',
    };
    const child = spawn(process.execPath, ['dist/src/worker/main.js'], {
      env,
      stdio: ['ignore', 'ignore', 'inherit'],
    });
    try {
      await until(async () => {
        const t = await readMetrics();
        return (
          metric(t, 'pgqueue_claim_queries_total', '{result="empty"}') > 0 &&
          (mode === 'poll' || metric(t, 'pgqueue_listener_events_total', '{event="connected"}') > 0)
        );
      });
      const before = metric(await readMetrics(), 'pgqueue_claim_queries_total', '{result="empty"}'),
        t0 = performance.now();
      await sleep(sampleMs);
      const after = metric(await readMetrics(), 'pgqueue_claim_queries_total', '{result="empty"}'),
        elapsed = (performance.now() - t0) / 1000;
      // One small durable enqueue; measure time until completed including observer polling.
      const id = randomUUID();
      const wakeStart = performance.now();
      await pool.query(
        "INSERT INTO jobs(id,queue,type,payload,state) VALUES($1,$2,'noop','{}','queued')",
        [id, queue],
      );
      await until(
        async () =>
          (await pool.query('SELECT state FROM jobs WHERE id=$1', [id])).rows[0]?.state ===
          'completed',
      );
      const wakeMs = performance.now() - wakeStart;
      await pool.query(
        "INSERT INTO jobs(id,queue,type,payload,state) SELECT gen_random_uuid(), $1, 'noop','{}','queued' FROM generate_series(1,$2::int)",
        [queue, jobCount],
      );
      const drainStart = performance.now();
      await until(
        async () =>
          (
            await pool.query(
              "SELECT count(*)::int n FROM jobs WHERE queue=$1 AND state='completed'",
              [queue],
            )
          ).rows[0].n ===
          jobCount + 1,
        30000,
      );
      const drainSecs = (performance.now() - drainStart) / 1000;
      const result = {
        run,
        mode,
        idleClaimQueries: after - before,
        idleSeconds: elapsed,
        idleQueriesPerSecond: (after - before) / elapsed,
        wakeToCompleteMs: wakeMs,
        drainJobsPerSecond: jobCount / drainSecs,
      };
      results.push(result);
      console.log(JSON.stringify(result));
    } finally {
      if (child.exitCode === null && child.signalCode === null)
        await new Promise((resolve) => {
          child.once('exit', resolve);
          child.kill('SIGKILL');
        });
      await pool.query('DELETE FROM jobs WHERE queue=$1', [queue]);
    }
  }
}
const version = (await pool.query('SELECT version()')).rows[0].version;
const output = {
  environment: {
    node: process.version,
    postgres: version,
    os: os.platform(),
    logicalCpuCount: os.availableParallelism(),
    sampleMs,
    jobCount,
    concurrency: 4,
    batch: 4,
  },
  results,
};
await mkdir('bench/results', { recursive: true });
await writeFile('bench/results/notify-comparison.json', JSON.stringify(output, null, 2) + '\n');
await pool.end();
