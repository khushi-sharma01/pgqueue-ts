# pgqueue-ts

A job queue on Postgres and Node, built to stay correct when workers crash, plus the
benchmarks that show where it breaks under load.

Clients enqueue work over HTTP. A pool of workers claims jobs straight from the
database with `FOR UPDATE SKIP LOCKED`, runs them under a lease, and acks or fails them.
If a worker dies mid-job, the lease expires, a reaper puts the job back, and another
worker finishes it.

**Status:** the conformance suite is green in CI, `make bench` reproduces the numbers
below, and the crash test kills a worker with `kill -9` on every run.

```
              HTTP                     SQL
   k6  ─────────────►  Fastify API  ─────────────►  ┌──────────────┐
 (load gen)            enqueue · status · stats     │  PostgreSQL  │
                                                     │  jobs table  │
                       Worker pool  ◄───────────────►│  partial idx │
                       claim · run · ack             │  leases      │
                       heartbeat · reaper            └──────────────┘
```

Workers talk to Postgres directly, not through the API, so the claim path is the hot
path and the API stays free for enqueues.

## Interactive worker crash playground

Run a real failure experiment locally: watch a worker claim a job, terminate it,
observe the lease expire, and see a replacement worker recover the same job.
The React dashboard reads actual database state and worker events.

See [playground/README.md](playground/README.md) for the isolated PostgreSQL setup
and two-terminal start instructions. The demo is local-only by design.

## What it guarantees, and what it does not

Delivery is **at-least-once**. A worker that finishes the work and dies before acking
means the job runs again after the lease expires, so handlers have to be idempotent.
The healthy contention test demonstrates single execution in that scenario; it is not an exactly-once guarantee.

What the tests actually prove, on every run:

- **No double processing in the healthy contention test.** 10,000 jobs, 16 concurrent claim loops: every job completes
  exactly once, every loop takes part, and no two runs of one job overlap in time.
- **A crash does not lose the job.** A `probe` job records its start in `job_runs`, the
  test kills the worker with `SIGKILL`, and the job restarts on a different worker once
  the lease expires. The killed run stays unfinished forever, which is how you can tell
  the second run is a genuine re-run and not a retry inside one process.
- **Delayed jobs wait.** A job with `delay_ms` is not claimable before `run_at`.
- **Retries back off.** A job that always fails retries at about 1 s then 2 s and lands
  in `dead` after `max_attempts`, keeping its last error.
- **Idempotency keys collapse duplicates.** The same key in the same queue returns the
  original job with `200` and creates one row; the same key in another queue is a new job.

## How the hard parts work

**Claiming.** One statement claims a batch:

```sql
WITH next AS (
  SELECT id FROM jobs
  WHERE queue = ANY($1) AND state = 'queued' AND run_at <= now()
  ORDER BY priority DESC, run_at
  LIMIT $2
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET state = 'active', locked_by = $3,
    lease_token = gen_random_uuid(),
    locked_until = clock_timestamp() + make_interval(secs => $4), attempts = attempts + 1
FROM next WHERE j.id = next.id
RETURNING j.*;
```

`SKIP LOCKED` is what stops two workers claiming the same row: the second worker skips
the locked row and takes the next one instead of waiting behind it. Claiming a batch
amortizes the round trip, which is where most of the drain throughput comes from.

**Leases and heartbeats.** A claim sets `locked_until = clock_timestamp() + LEASE_SECONDS`. Each
claim loop heartbeats every `LEASE_SECONDS / 3` for every job it still holds, including
the unstarted rest of a batch. Time always comes from the database, never from the
worker's clock, so clock skew cannot shorten or extend a lease.

**Fenced acks.** Each claim generates a unique lease token. Ack, fail and heartbeat
require the current token, matching owner, active state, and an unexpired lease. If that updates no rows, the
worker's lease is no longer valid (expired or reclaimed), so the
worker throws its result away instead of overwriting the new owner's queue state. External side effects still require idempotency.

**The reaper.** Every worker process scans for `state = 'active' AND locked_until < now()`
and puts those jobs back to `queued`, or straight to `dead` when `attempts >= max_attempts`.
Without that second case a job that crashes its worker every time would loop forever.

**Retries.** `min(cap, base * 2^(attempt - 1))` plus up to 20% jitter, base 1 s, cap 1 h,
computed from the attempt count the database handed back at claim time.

**Idempotency.** `INSERT ... ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS
NOT NULL DO NOTHING`, then a select of the existing row when nothing was inserted.

**Delayed jobs** are just `run_at` in the future. No separate queue, no scheduler: the
claim query already filters on `run_at <= now()`.

## API

| Endpoint                      | Purpose                                                                                                                                                             |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /v1/jobs`               | Enqueue `{queue, type, payload, delay_ms?, max_attempts?, priority?}`, optional `Idempotency-Key` header. `201`, or `200` with the original job on a duplicate key. |
| `GET /v1/jobs/{id}`           | State, attempts, last error, timestamps.                                                                                                                            |
| `GET /v1/queues/{name}/stats` | Counts by state and the age of the oldest queued job.                                                                                                               |
| `POST /v1/jobs/{id}/requeue`  | Put a `dead` job back on the queue with fresh attempts.                                                                                                             |
| `GET /healthz`                | Liveness.                                                                                                                                                           |

The contract lives in [spec/openapi.yaml](spec/openapi.yaml).

## Job types

Workers run a fixed set of handlers, never arbitrary user code.

| Type    | What it does                                           | Used for                             |
| ------- | ------------------------------------------------------ | ------------------------------------ |
| `noop`  | returns immediately                                    | queue overhead, benchmarks S1 and S2 |
| `hash`  | SHA-256 over `n` blocks, in a `worker_threads` pool    | CPU-bound work, benchmark S3         |
| `flaky` | fails with probability `p`                             | retries, backoff, dead-letter        |
| `probe` | writes its start and end to `job_runs` and sleeps `ms` | the crash and contention tests       |
| `sleep` | waits `ms`                                             | I/O-shaped work                      |

## Run it yourself

Needs Node 22 (see `.nvmrc`) and Docker. Postgres comes from `infra/docker-compose.yml`
(Postgres 16 on `localhost:5432`, user and password `pgqueue`, database `pgqueue`), so you
do not need your own database. The compose file mounts `spec/schema.sql` into the container's
init directory, which applies the schema the first time the volume is created.

```bash
git clone https://github.com/khushi-sharma01/pgqueue-ts.git
cd pgqueue-ts
make up             # start Postgres in Docker; ~5 s, or ~40 s the first time while the image pulls
make wait-db        # blocks until it accepts connections
npm ci              # ~40 s with a warm npm cache, up to ~2 min cold
make test-conformance   # builds, starts the API on :3000, runs the suite; ~35 s
make bench          # needs k6; 3 runs per scenario, then writes the report; ~6 min
make report         # rebuilds bench/results/summary.md from the recorded runs
```

What a passing run looks like:

- `make test-conformance` ends with `Test Files 5 passed (5)` and `Tests 6 passed (6)`,
  in about 26 s of test time. That is crash recovery, contention (10,000 jobs), delayed
  jobs, retries and dead-letter, and idempotency.
- `make bench` prints one line per run, for example
  `S2 drain 20k noop jobs run 1 ... 1712 jobs/s, 20000/20000 completed`, and finishes by
  writing `bench/results/summary.md`. Your numbers will not match the ones in this README
  and should not: those came from a 1 vCPU box. What should hold on your machine is that
  repeated runs land close to each other.

`make bench` needs k6 on your `PATH` (`brew install k6` on macOS, or see the
[k6 install docs](https://grafana.com/docs/k6/latest/set-up/install-k6/)), or point
`K6_BIN` at the binary. If you already have Postgres on port 5432, change the published
port in `infra/docker-compose.yml` and pass `DATABASE_URL` to `make`.

## Run it in development

```bash
npm run dev:api     # API on :3000
DATABASE_URL=postgres://pgqueue:pgqueue@localhost:5432/pgqueue \
  QUEUES=default WORKER_CONCURRENCY=8 npm run dev:worker

curl -X POST localhost:3000/v1/jobs -H 'Content-Type: application/json' \
  -d '{"queue":"default","type":"noop","payload":{}}'
```

`npm test` runs the unit tests and needs no database.

The conformance suite is black-box: it talks to `API_URL` and `DATABASE_URL` and starts
worker processes through `WORKER_CMD` (default `node dist/src/worker/main.js`), so it
knows nothing about the internals and would survive a rewrite in another language.
Worker behaviour it relies on is written down in [spec/worker-contract.md](spec/worker-contract.md).

Configuration for a worker: `DATABASE_URL`, `QUEUES`, `WORKER_CONCURRENCY` (4),
`LEASE_SECONDS` (30), `REAPER_INTERVAL_SECONDS` (5), `CLAIM_BATCH` (4). Heartbeat
interval is `LEASE_SECONDS / 3`. SIGTERM stops claiming, lets in-flight jobs finish for
up to 30 s, then exits.

## Migrating an existing database

Stop the API and workers before applying
`psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f spec/migrations/001-lease-token.sql`.
Existing active leases are recovered after expiry. Fresh databases already include
the column in spec/schema.sql.

## Benchmarks

The figures below are the original baseline, recorded before lease-token and
batch-heartbeat hardening. Rerun the benchmark for performance of this revision.

Three runs per scenario, medians below. Full tables, per-run JSON and the machine's
details are in [bench/results/summary.md](bench/results/summary.md).

| Metric                              | Median      | Min  | Max  |
| ----------------------------------- | ----------- | ---- | ---- |
| S1 enqueue rate at p99 < 250 ms     | 1976 req/s  | 1859 | 2125 |
| S1 p99 at the 4800 req/s stage      | 410 ms      | 347  | 414  |
| S2 drain, 20k `noop` jobs           | 1670 jobs/s | 1580 | 1711 |
| S3 `hash`, `worker_threads`         | 106 jobs/s  | 106  | 113  |
| S3 `hash`, inline on the event loop | 106 jobs/s  | 106  | 108  |

The recording machine was **1 vCPU, 2 GB**, Node 22, Postgres 19 on the same box, with
default durability. That single core is the important caveat: the API and the workers
are fighting Postgres for it, so S1 flattens around 2000 req/s and p99 explodes at the
next step, and S3 cannot show a threading win because there is no second core to
overlap with.

What the numbers do say:

- Enqueue throughput is bounded by Postgres inserts and the connection pool, not by
  Fastify. Latency is flat under 1 ms at p50 until the insert path saturates, then it
  goes vertical rather than degrading gently.
- Drain is claim-and-ack bound. Claim batch 10 with 8 loops gets about 1670 jobs/s, and
  the worker uses 1.6 s of CPU to move 20,000 jobs, so it is waiting on the database,
  not on JavaScript.
- `worker_threads` costs about 10 MB of RSS and buys nothing in throughput on one core.
  It still keeps the event loop free for claims and heartbeats, which is the reason it
  stays.

## What is still missing

- The two build posts from the plan are not written or published yet.
- Stretch scenarios S4 (worker scaling) and S7 (Postgres restart under load) are not
  written yet. S7 is the one I most want, because recovery from a database restart is
  the failure mode the crash test does not cover.
- No `/metrics` endpoint or Prometheus/Grafana setup.
- Retention and partitioning: completed jobs stay in the table, which is fine at these
  sizes and wrong at 100x them.

Decisions and their trade-offs are in [docs/decisions](docs/decisions), the plan is in
[docs/plan.md](docs/plan.md), and the running log of bugs and surprises is in
[notes.md](notes.md).
