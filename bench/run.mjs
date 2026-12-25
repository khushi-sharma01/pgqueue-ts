#!/usr/bin/env node
// Benchmark harness for pgqueue-ts. Runs the scenarios from docs/plan.md against
// a local API, worker and Postgres, and writes one JSON file per run plus an
// environment snapshot. bench/report.mjs turns those files into summary.md.
//
// Usage:
//   node bench/run.mjs                 # every scenario, 3 runs each
//   node bench/run.mjs --scenario s2   # one scenario
//   node bench/run.mjs --runs 1        # fewer runs (a smoke test)
//   node bench/run.mjs --fresh         # clear bench/results first
import { spawn } from 'node:child_process';
import { mkdir, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { analyzeS1 } from './lib/analyze-s1.mjs';
import {
  API_URL,
  DATABASE_URL,
  createPool,
  delay,
  queueState,
  readProc,
  round,
  startProcess,
  waitForHttp,
} from './lib/harness.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const repo = path.resolve(here, '..');
const resultsDir = path.join(here, 'results');
const tmpDir = path.join(os.tmpdir(), 'pgqueue-bench');

const SCENARIOS = {
  s1: { dir: 's1-enqueue', title: 'S1 enqueue ramp (HTTP)' },
  s2: { dir: 's2-drain', title: 'S2 drain 20k noop jobs' },
  s3: { dir: 's3-hash', title: 'S3 CPU-bound hash jobs' },
};

function parseArgs(argv) {
  const args = { scenarios: Object.keys(SCENARIOS), runs: 3, fresh: false };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--fresh') args.fresh = true;
    else if (arg === '--runs') args.runs = Number(argv[++i]);
    else if (arg === '--scenario') {
      const list = String(argv[++i]).split(',').map((s) => s.trim());
      args.scenarios = list;
    } else if (arg === '--help' || arg === '-h') {
      console.log('usage: node bench/run.mjs [--scenario s1,s2,s3] [--runs N] [--fresh]');
      process.exit(0);
    } else {
      console.error(`unknown argument: ${arg}`);
      process.exit(2);
    }
  }
  for (const scenario of args.scenarios) {
    if (!SCENARIOS[scenario]) {
      console.error(`unknown scenario "${scenario}", expected one of ${Object.keys(SCENARIOS).join(', ')}`);
      process.exit(2);
    }
  }
  return args;
}

const config = {
  databaseUrl: DATABASE_URL,
  apiUrl: API_URL,
  s1: { queue: 'bench-s1', requestsTargetP99: 250 },
  s2: { queue: 'bench-s2', jobs: 20_000, concurrency: 8, claimBatch: 10 },
  s3: { queue: 'bench-s3', jobs: 500, iterations: 100_000, concurrency: 4, claimBatch: 1 },
};

async function sampleWhile(pid, isDone, intervalMs = 500) {
  let peakRss = 0;
  let firstCpu = null;
  let lastCpu = 0;
  while (true) {
    const sample = await readProc(pid);
    if (sample) {
      peakRss = Math.max(peakRss, sample.peak_rss_kb ?? 0);
      if (firstCpu === null) firstCpu = sample.cpu_seconds;
      lastCpu = sample.cpu_seconds;
    }
    if (await isDone()) break;
    await delay(intervalMs);
  }
  return {
    peak_rss_kb: peakRss,
    cpu_seconds: round(firstCpu === null ? 0 : lastCpu - firstCpu, 2),
  };
}

async function environment() {
  const pool = createPool(1);
  const { rows } = await pool.query(
    `SELECT version() AS version, current_setting('fsync') AS fsync,
            current_setting('synchronous_commit') AS synchronous_commit,
            current_setting('full_page_writes') AS full_page_writes,
            current_setting('max_connections') AS max_connections`,
  );
  await pool.end();
  const k6 = await k6Version();
  const commit = await gitCommit();
  return {
    recorded_at: new Date().toISOString(),
    commit,
    node: process.version,
    platform: `${os.platform()} ${os.release()}`,
    cpus: os.cpus().length,
    cpu_model: os.cpus()[0]?.model ?? 'unknown',
    total_memory_mb: Math.round(os.totalmem() / 1024 / 1024),
    postgres: rows[0].version,
    postgres_settings: {
      fsync: rows[0].fsync,
      synchronous_commit: rows[0].synchronous_commit,
      full_page_writes: rows[0].full_page_writes,
      max_connections: rows[0].max_connections,
    },
    k6,
    // True when the run was recorded from a working tree with uncommitted
    // changes, so a reader knows the numbers may not match the commit exactly.
    working_tree_dirty: await gitDirty(),
    config,
  };
}

async function gitCommit() {
  try {
    const out = await new Promise((resolve, reject) => {
      const child = spawn('git', ['rev-parse', 'HEAD'], { cwd: repo });
      let text = '';
      child.stdout.on('data', (chunk) => (text += chunk));
      child.on('error', reject);
      child.on('close', () => resolve(text.trim()));
    });
    return out;
  } catch {
    return null;
  }
}

async function gitDirty() {
  try {
    const out = await new Promise((resolve, reject) => {
      const child = spawn('git', ['status', '--porcelain'], { cwd: repo });
      let text = '';
      child.stdout.on('data', (chunk) => (text += chunk));
      child.on('error', reject);
      child.on('close', () => resolve(text));
    });
    return out.trim() !== '';
  } catch {
    return null;
  }
}

async function k6Version() {
  const bin = process.env.K6_BIN ?? 'k6';
  try {
    const out = await new Promise((resolve, reject) => {
      const child = spawn(bin, ['version']);
      let text = '';
      child.stdout.on('data', (chunk) => (text += chunk));
      child.on('error', reject);
      child.on('close', () => resolve(text.trim()));
    });
    return out.split('\n')[0] ?? null;
  } catch {
    return null;
  }
}

async function clearQueue(pool, queue) {
  await pool.query('DELETE FROM jobs WHERE queue = $1', [queue]);
}

async function insertJobs(pool, queue, type, payload, count) {
  await pool.query(
    `INSERT INTO jobs (id, queue, type, payload, state)
     SELECT gen_random_uuid(), $1, $2, $3::jsonb, 'queued' FROM generate_series(1, $4)`,
    [queue, type, JSON.stringify(payload), count],
  );
}

// ---------------------------------------------------------------- scenarios

async function runS1(runIndex, runDir, pool) {
  const bin = process.env.K6_BIN ?? 'k6';
  const version = await k6Version();
  if (!version) {
    throw new Error(
      'k6 is not installed. Install it (https://grafana.com/docs/k6/latest/set-up/install-k6/) ' +
        'or point K6_BIN at the binary.',
    );
  }

  await clearQueue(pool, config.s1.queue);
  const api = startProcess(
    'api',
    process.execPath,
    ['dist/src/api/server.js'],
    { DATABASE_URL, PORT: '3000', DB_POOL_MAX: '20', LOG_LEVEL: 'warn' },
    path.join(tmpDir, 'api.log'),
  );

  try {
    await waitForHttp(`${API_URL}/healthz`);
    await delay(1000); // let the pool open its connections before the ramp starts

    const rawPath = path.join(tmpDir, 's1-points.json');
    const summaryPath = path.join(tmpDir, 's1-summary.json');
    await rm(rawPath, { force: true });

    const started = Date.now();
    const k6 = spawn(
      bin,
      [
        'run',
        `--out=json=${rawPath}`,
        `--summary-export=${summaryPath}`,
        path.join(here, 'k6', 's1-enqueue.js'),
      ],
      {
        cwd: repo,
        env: { ...process.env, TARGET: API_URL, QUEUE: config.s1.queue },
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );
    let k6Out = '';
    k6.stdout.on('data', (chunk) => (k6Out += chunk));
    k6.stderr.on('data', (chunk) => (k6Out += chunk));

    // Registered before sampling: a listener added after the process exits never
    // fires, and the run would hang waiting for a close event that already happened.
    const k6Done = new Promise((resolve) => k6.on('close', resolve));
    const sampled = await sampleWhile(api.pid, async () => k6.exitCode !== null);
    const exitCode = await k6Done;
    const elapsed = (Date.now() - started) / 1000;

    const analysis = await analyzeS1(rawPath, { targetP99: config.s1.requestsTargetP99 });
    // The raw point stream is ~100 MB per run; the buckets above keep what the
    // report needs.
    await rm(rawPath, { force: true });
    const summary = JSON.parse(await readFile(summaryPath, 'utf8'));
    // k6 0.5x puts the stats straight on the metric; older versions nest them
    // under `values`.
    const metric = (name) => summary.metrics?.[name]?.values ?? summary.metrics?.[name] ?? {};
    const durations = metric('http_req_duration');
    const failed = metric('http_req_failed');
    const state = await queueState(pool, config.s1.queue);

    if (exitCode !== 0) {
      console.warn(`k6 exited with ${exitCode}; keeping its output in ${runDir}/k6-output.txt`);
      await writeFile(path.join(runDir, 'k6-output.txt'), k6Out);
    }

    return {
      scenario: 's1',
      run: runIndex,
      elapsed_s: round(elapsed, 1),
      enqueue_rate_per_s: analysis.buckets.length
        ? round(analysis.total_requests / elapsed, 1)
        : null,
      max_rate_p99_under_target: analysis.max_rate_p99_under_target,
      target_p99_ms: analysis.target_p99_ms,
      total_requests: analysis.total_requests,
      latency_ms: {
        p50: round(durations.med ?? null, 1),
        p95: round(durations['p(95)'] ?? null, 1),
        p99: round(durations['p(99)'] ?? null, 1),
        max: round(durations.max ?? null, 1),
      },
      error_rate: round(failed.value ?? failed.rate ?? null, 4),
      buckets: analysis.buckets,
      queued_at_end: state.queued,
      api: sampled,
    };
  } finally {
    await api.stop();
    await clearQueue(pool, config.s1.queue);
  }
}

async function runDrain({ runIndex, queue, type, payload, count, concurrency, claimBatch, extraEnv, pool, withProgress = true }) {
  await clearQueue(pool, queue);
  await insertJobs(pool, queue, type, payload, count);

  const worker = startProcess(
    'worker',
    process.execPath,
    ['dist/src/worker/main.js'],
    {
      DATABASE_URL,
      QUEUES: queue,
      WORKER_CONCURRENCY: String(concurrency),
      CLAIM_BATCH: String(claimBatch),
      LEASE_SECONDS: '30',
      REAPER_INTERVAL_SECONDS: '5',
      LOG_LEVEL: 'warn',
      ...extraEnv,
    },
    path.join(tmpDir, 'worker.log'),
  );

  const spawnedAt = Date.now();
  let firstActiveAt = null;
  let finishedAt = null;

  const sampled = await sampleWhile(worker.pid, async () => {
    const state = await queueState(pool, queue);
    if (firstActiveAt === null && state.active > 0) firstActiveAt = Date.now();
    if (state.queued + state.active === 0 && state.completed + state.dead >= count) {
      finishedAt = Date.now();
      return true;
    }
    return false;
  }, withProgress ? 200 : 1000);

  await worker.stop();
  const state = await queueState(pool, queue);
  const drainSeconds = firstActiveAt && finishedAt ? (finishedAt - firstActiveAt) / 1000 : null;

  return {
    jobs: count,
    completed: state.completed,
    dead: state.dead,
    startup_s: firstActiveAt ? round((firstActiveAt - spawnedAt) / 1000, 2) : null,
    drain_s: round(drainSeconds, 2),
    jobs_per_s: drainSeconds ? round(count / drainSeconds, 1) : null,
    oldest_queued_age_seconds_at_end: round(state.oldest_queued_age_seconds, 2),
    worker: sampled,
    log: await worker.log(),
  };
}

async function runS2(runIndex, _runDir, pool) {
  const result = await runDrain({
    runIndex,
    queue: config.s2.queue,
    type: 'noop',
    payload: {},
    count: config.s2.jobs,
    concurrency: config.s2.concurrency,
    claimBatch: config.s2.claimBatch,
    extraEnv: {},
    pool,
  });
  const { log, ...rest } = result;
  void log;
  return { scenario: 's2', run: runIndex, ...rest };
}

async function runS3(runIndex, _runDir, pool) {
  const modes = [];
  for (const mode of ['threads', 'inline']) {
    const result = await runDrain({
      runIndex,
      queue: `${config.s3.queue}-${mode}`,
      type: 'hash',
      payload: { n: config.s3.iterations },
      count: config.s3.jobs,
      concurrency: config.s3.concurrency,
      claimBatch: config.s3.claimBatch,
      extraEnv: { HASH_EXECUTION: mode },
      pool,
    });
    const { log, ...rest } = result;
    void log;
    modes.push({ hash_execution: mode, ...rest });
  }
  return {
    scenario: 's3',
    run: runIndex,
    iterations_per_job: config.s3.iterations,
    modes,
  };
}

// ------------------------------------------------------------------- runner

async function main() {
  const args = parseArgs(process.argv.slice(2));
  await mkdir(tmpDir, { recursive: true });

  if (!existsSync(path.join(repo, 'dist', 'src', 'api', 'server.js'))) {
    console.error('dist/ is missing. Run "npm run build" first.');
    process.exit(1);
  }

  const pool = createPool(2);
  const { rows } = await pool.query(`SELECT to_regclass('public.jobs') AS jobs`);
  if (!rows[0].jobs) {
    console.error(`schema not loaded in ${DATABASE_URL}; run "make schema" first.`);
    process.exit(1);
  }

  if (args.fresh) await rm(resultsDir, { recursive: true, force: true });
  await mkdir(resultsDir, { recursive: true });
  await writeFile(
    path.join(resultsDir, 'environment.json'),
    `${JSON.stringify(await environment(), null, 2)}\n`,
  );

  const runners = { s1: runS1, s2: runS2, s3: runS3 };

  for (const scenario of args.scenarios) {
    const dir = path.join(resultsDir, SCENARIOS[scenario].dir);
    await mkdir(dir, { recursive: true });
    const existing = (await readdir(dir)).filter((file) => /^run-\d+\.json$/.test(file));
    const startIndex = existing.length;

    for (let i = 1; i <= args.runs; i += 1) {
      const runIndex = startIndex + i;
      process.stdout.write(`${SCENARIOS[scenario].title} run ${runIndex} ... `);
      const result = await runners[scenario](runIndex, dir, pool);
      await writeFile(path.join(dir, `run-${runIndex}.json`), `${JSON.stringify(result, null, 2)}\n`);
      const summary =
        scenario === 's1'
          ? `${result.enqueue_rate_per_s} req/s, p99 ${result.latency_ms.p99} ms, errors ${result.error_rate}`
          : scenario === 's2'
            ? `${result.jobs_per_s} jobs/s, ${result.completed}/${result.jobs} completed`
            : result.modes
                .map((mode) => `${mode.hash_execution} ${mode.jobs_per_s} jobs/s`)
                .join(', ');
      console.log(summary);
    }
  }

  await pool.end();
  console.log(`\nwrote results to ${path.relative(repo, resultsDir)}/`);
  console.log('run "make report" to rebuild bench/results/summary.md');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
