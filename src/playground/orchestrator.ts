import { spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import type pg from 'pg';
import { PlaygroundMetrics } from './metrics.js';
import { enqueueJob, type JobState } from '../db/queries.js';

type WorkerState = 'not-started' | 'running' | 'crashed' | 'stopped';
type DemoEvent = { at: string; kind: string; message: string };
type ManagedWorker = {
  child: ChildProcess;
  exit: Promise<void>;
  state: WorkerState;
};
type Run = { worker_id: string; started_at: Date; finished_at: Date | null };
type Snapshot = {
  state: JobState;
  attempts: number;
  locked_by: string | null;
  locked_until: Date | null;
  finished_at: Date | null;
  remaining_ms: number | null;
};
type Session = {
  id: string;
  queue: string;
  jobId: string;
  events: DemoEvent[];
  a?: ManagedWorker;
  b?: ManagedWorker;
  crashedAt?: string;
  busy: boolean;
  timer: ReturnType<typeof setTimeout>;
  lastState?: JobState;
  lastAttempts?: number;
  countedReap?: boolean;
  countedRecovery?: boolean;
};

export class DemoError extends Error {
  constructor(
    public statusCode: number,
    message: string,
  ) {
    super(message);
  }
}

export class Playground {
  readonly metrics = new PlaygroundMetrics();
  private session?: Session;
  private starting = false;
  private closing = false;
  private lastStart = 0;
  private timer: ReturnType<typeof setInterval>;
  constructor(
    private db: pg.Pool,
    private databaseUrl: string,
  ) {
    // Poll independently of the browser so workers are stopped even if the tab closes.
    this.timer = setInterval(() => {
      const s = this.session;
      if (s && !s.busy) void this.snapshot(s.id).catch(() => undefined);
    }, 500);
    this.timer.unref();
  }

  private record(s: Session, kind: string, message: string, at = new Date().toISOString()) {
    if (this.session === s && kind === 'reaped' && !s.countedReap) {
      s.countedReap = true;
      this.metrics.reaped.inc();
    }
    if (s.events.length < 100) s.events.push({ at, kind, message });
  }

  private get(id: string): Session {
    if (!this.session || this.session.id !== id)
      throw new DemoError(404, 'Session not found or expired');
    return this.session;
  }

  private worker(s: Session, name: 'A' | 'B'): ManagedWorker {
    // Vitest loads this module from source; the actual worker must always be compiled.
    const sibling = fileURLToPath(new URL('../worker/main.js', import.meta.url));
    const entry = existsSync(sibling)
      ? sibling
      : fileURLToPath(new URL('../../dist/src/worker/main.js', import.meta.url));
    const child = spawn(process.execPath, [entry], {
      env: {
        ...process.env,
        DATABASE_URL: this.databaseUrl,
        QUEUES: s.queue,
        WORKER_CONCURRENCY: '1',
        CLAIM_BATCH: '1',
        LEASE_SECONDS: '6',
        REAPER_INTERVAL_SECONDS: '0.5',
        REAPER_MODE: 'embedded',
        METRICS_PORT: '0',
        HASH_EXECUTION: 'threads',
        LOG_LEVEL: 'info',
        PGQUEUE_DEMO_CHILD: 'true',
      },
      stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    });
    const w: ManagedWorker = { child, state: 'running', exit: Promise.resolve() };
    w.exit = new Promise<void>((resolve) => {
      child.once('close', () => {
        if (w.state === 'running') {
          w.state = 'stopped';
          this.record(s, 'worker-exit', `Worker ${name} exited`);
        }
        resolve();
      });
    });
    child.on('error', () => this.record(s, 'error', `Worker ${name} process error`));
    if (process.env.WORKER_LOGS) child.stderr?.pipe(process.stderr);
    else child.stderr?.resume();
    if (child.stdout) {
      const lines = createInterface({ input: child.stdout });
      lines.on('line', (line) => {
        try {
          const log = JSON.parse(line);
          if (log.msg === 'expired lease reaped' && log.jobId === s.jobId) {
            this.record(
              s,
              'reaped',
              'Worker B reaper detected the expired lease and requeued the job',
              new Date(log.time).toISOString(),
            );
          }
        } catch {
          /* ignore non-JSON worker output */
        }
      });
    }
    this.record(s, 'worker-start', `Worker ${name} process spawned`);
    return w;
  }

  private async stop(w: ManagedWorker | undefined, crash = false) {
    if (!w || w.state !== 'running') return;
    w.state = crash ? 'crashed' : 'stopped';
    const sent = w.child.kill('SIGKILL');
    if (!sent && w.child.exitCode === null && w.child.signalCode === null) {
      w.state = 'running';
      throw new DemoError(409, 'Unable to terminate demo worker');
    }
    await w.exit;
  }

  async start() {
    if (this.closing || this.session || this.starting || Date.now() - this.lastStart < 2000) {
      throw new DemoError(409, 'A demo is already active or cooling down. Reset it first.');
    }
    this.starting = true;
    try {
      const id = randomUUID();
      const queue = `playground-${id}`;
      const { job } = await enqueueJob(
        { queue, type: 'probe', payload: { ms: 12000 }, priority: 0, delayMs: 0, maxAttempts: 3 },
        this.db,
      );
      const s: Session = {
        id,
        queue,
        jobId: job.id,
        events: [],
        busy: false,
        timer: setTimeout(() => void this.reset(id).catch(() => undefined), 120000),
      };
      s.timer.unref();
      this.session = s;
      this.lastStart = Date.now();
      this.record(s, 'enqueued', 'Probe job inserted into PostgreSQL');
      s.a = this.worker(s, 'A');
      this.metrics.experiments.inc();
      this.metrics.active.set(1);
      this.metrics.setState('queued');
      this.metrics.setWorkers(true, false);
      return { id, jobId: job.id };
    } finally {
      this.starting = false;
    }
  }

  private async read(s: Session) {
    const {
      rows: [job],
    } = await this.db.query<Snapshot>(
      `SELECT state, attempts, locked_by, locked_until, finished_at,
        CASE WHEN locked_until IS NULL THEN NULL ELSE
          GREATEST(0, EXTRACT(EPOCH FROM (locked_until - clock_timestamp())) * 1000)::float8 END AS remaining_ms
        FROM jobs WHERE id = $1 AND queue = $2`,
      [s.jobId, s.queue],
    );
    if (!job) throw new DemoError(404, 'Demo job missing');
    const { rows: runs } = await this.db.query<Run>(
      'SELECT worker_id, started_at, finished_at FROM job_runs WHERE job_id = $1 ORDER BY id',
      [s.jobId],
    );
    for (const [index, run] of runs.entries()) {
      const kind = `run-${index + 1}`;
      if (!s.events.some((e) => e.kind === kind)) {
        this.record(
          s,
          kind,
          `Attempt ${index + 1} started on Worker ${index === 0 ? 'A' : 'B'}`,
          run.started_at.toISOString(),
        );
      }
    }
    if (s.lastState !== job.state || s.lastAttempts !== job.attempts) {
      if (job.state === 'completed')
        this.record(
          s,
          'completed',
          'Job acknowledged in PostgreSQL',
          job.finished_at?.toISOString(),
        );
      if (job.state === 'dead') this.record(s, 'dead', 'Job exhausted its attempts');
      s.lastState = job.state;
      s.lastAttempts = job.attempts;
    }
    return { job, runs };
  }

  async snapshot(id: string) {
    const s = this.get(id);
    const { job, runs } = await this.read(s);
    const terminal = job.state === 'completed' || job.state === 'dead';
    if (terminal && !s.busy) {
      await Promise.all([this.stop(s.a), this.stop(s.b)]);
    }
    const second = runs[1];
    const recovered = Boolean(
      s.crashedAt &&
      job.state === 'completed' &&
      second?.finished_at &&
      !runs[0]?.finished_at &&
      second.worker_id !== runs[0]?.worker_id,
    );
    const recoveryMs =
      s.crashedAt && second
        ? Math.max(0, second.started_at.getTime() - Date.parse(s.crashedAt))
        : null;
    if (this.session === s) {
      this.metrics.setState(job.state);
      this.metrics.attempts.set(job.attempts);
      this.metrics.lease.set((job.remaining_ms ?? 0) / 1000);
      this.metrics.setWorkers(s.a?.state === 'running', s.b?.state === 'running');
      if (recovered && !s.countedRecovery) {
        s.countedRecovery = true;
        this.metrics.recoveries.inc();
        this.metrics.recovery.set((recoveryMs ?? 0) / 1000);
      }
    }
    return {
      id: s.id,
      queue: s.queue,
      jobId: s.jobId,
      job,
      runs,
      workers: { a: s.a?.state ?? 'not-started', b: s.b?.state ?? 'not-started' },
      canCrash:
        !s.busy &&
        !s.crashedAt &&
        s.a?.state === 'running' &&
        job.state === 'active' &&
        runs.length === 1 &&
        !runs[0]?.finished_at,
      recovered,
      recoveryMs,
      events: [...s.events].sort((a, b) => a.at.localeCompare(b.at)),
    };
  }

  async crash(id: string) {
    const s = this.get(id);
    if (s.busy || s.crashedAt) throw new DemoError(409, 'Crash already requested');
    s.busy = true;
    try {
      const { job, runs } = await this.read(s);
      if (
        job.state !== 'active' ||
        runs.length !== 1 ||
        runs[0]?.finished_at ||
        s.a?.state !== 'running'
      ) {
        throw new DemoError(409, 'Worker A must be processing an unfinished job');
      }
      await this.stop(s.a, true);
      s.crashedAt = new Date().toISOString();
      this.record(s, 'crashed', 'Worker A terminated; heartbeats stopped', s.crashedAt);
      this.metrics.crashes.inc();
      s.b = this.worker(s, 'B');
      this.metrics.setWorkers(false, true);
      return { ok: true };
    } finally {
      s.busy = false;
    }
  }

  async reset(id: string) {
    const s = this.get(id);
    if (s.busy) {
      // Retry expiry after an in-progress crash operation.
      clearTimeout(s.timer);
      s.timer = setTimeout(() => void this.reset(id).catch(() => undefined), 1000);
      s.timer.unref();
      throw new DemoError(409, 'Demo operation in progress');
    }
    s.busy = true;
    clearTimeout(s.timer);
    try {
      await Promise.all([this.stop(s.a), this.stop(s.b)]);
      await this.db.query('DELETE FROM job_runs WHERE job_id = $1', [s.jobId]);
      await this.db.query('DELETE FROM jobs WHERE id = $1 AND queue = $2', [s.jobId, s.queue]);
    } catch (err) {
      s.busy = false;
      s.timer = setTimeout(() => void this.reset(id).catch(() => undefined), 2000);
      s.timer.unref();
      throw err;
    }
    this.session = undefined;
    this.metrics.clearSession();
  }

  async close() {
    this.closing = true;
    clearInterval(this.timer);
    if (this.session) {
      // Wait for the tiny in-progress operation before terminating child processes.
      while (this.session?.busy) await new Promise((resolve) => setTimeout(resolve, 25));
      if (this.session) await this.reset(this.session.id);
    }
  }
}
