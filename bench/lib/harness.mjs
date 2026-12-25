import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';

export const DATABASE_URL =
  process.env.DATABASE_URL ?? 'postgres://pgqueue:pgqueue@localhost:5432/pgqueue';
export const API_URL = process.env.API_URL ?? 'http://localhost:3000';

export { delay };

export function createPool(max = 4) {
  const pool = new pg.Pool({ connectionString: DATABASE_URL, max });
  pool.on('error', (err) => console.error('bench pool error', err.message));
  return pool;
}

export async function waitForHttp(url, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {
      // not up yet
    }
    await delay(100);
  }
  throw new Error(`${url} did not become ready within ${timeoutMs}ms`);
}

// Spawns a process, collects its output in a file, and hands back a stop() that
// kills it cleanly so no stray API or worker survives a benchmark run.
export function startProcess(name, command, args, env, logFile) {
  const child = spawn(command, args, {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const chunks = [];
  child.stdout.on('data', (chunk) => chunks.push(chunk));
  child.stderr.on('data', (chunk) => chunks.push(chunk));
  let exited = false;
  child.on('exit', () => {
    exited = true;
  });

  return {
    name,
    pid: child.pid,
    child,
    async stop() {
      if (exited) return;
      child.kill('SIGKILL');
      const deadline = Date.now() + 5000;
      while (!exited && Date.now() < deadline) await delay(50);
    },
    async log() {
      const inline = Buffer.concat(chunks).toString('utf8');
      if (inline) return inline;
      return readFile(logFile, 'utf8').catch(() => '');
    },
  };
}

const CLOCK_TICKS_PER_SECOND = 100;

// CPU time and peak RSS straight from /proc, so the numbers come from the kernel
// rather than from the process under test.
export async function readProc(pid) {
  try {
    const stat = await readFile(`/proc/${pid}/stat`, 'utf8');
    const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
    const utime = Number(fields[11]);
    const stime = Number(fields[12]);
    const status = await readFile(`/proc/${pid}/status`, 'utf8');
    const hwm = /VmHWM:\s+(\d+) kB/.exec(status);
    const rss = /VmRSS:\s+(\d+) kB/.exec(status);
    return {
      cpu_seconds: (utime + stime) / CLOCK_TICKS_PER_SECOND,
      peak_rss_kb: hwm ? Number(hwm[1]) : null,
      rss_kb: rss ? Number(rss[1]) : null,
    };
  } catch {
    return null;
  }
}

export async function sampleUntil(pid, isDone, intervalMs = 250) {
  let peakRss = 0;
  let cpuSeconds = 0;
  while (true) {
    const sample = await readProc(pid);
    if (sample) {
      peakRss = Math.max(peakRss, sample.peak_rss_kb ?? sample.rss_kb ?? 0);
      cpuSeconds = sample.cpu_seconds;
    }
    if (await isDone()) break;
    await delay(intervalMs);
  }
  return { peak_rss_kb: peakRss, cpu_seconds: cpuSeconds };
}

export async function queueState(pool, queue) {
  const { rows } = await pool.query(
    `SELECT
       count(*) FILTER (WHERE state = 'queued')::int AS queued,
       count(*) FILTER (WHERE state = 'active')::int AS active,
       count(*) FILTER (WHERE state = 'completed')::int AS completed,
       count(*) FILTER (WHERE state = 'dead')::int AS dead,
       COALESCE(EXTRACT(EPOCH FROM (now() - MIN(run_at) FILTER (WHERE state = 'queued'))), 0)::float
         AS oldest_queued_age_seconds
     FROM jobs WHERE queue = $1`,
    [queue],
  );
  return rows[0];
}

export function percentile(values, p) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[Math.max(0, index)];
}

export function median(values) {
  const present = values.filter((value) => typeof value === 'number' && Number.isFinite(value));
  if (present.length === 0) return null;
  const sorted = [...present].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[mid - 1] + sorted[mid]) / 2 : sorted[mid];
}

export const round = (value, digits = 2) =>
  value === null || value === undefined ? null : Number(value.toFixed(digits));
