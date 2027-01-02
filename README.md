# PGQueue

[![CI](https://github.com/khushi-sharma01/pgqueue-ts/actions/workflows/ci.yml/badge.svg?branch=development)](https://github.com/khushi-sharma01/pgqueue-ts/actions/workflows/ci.yml)
[![License: ISC](https://img.shields.io/badge/license-ISC-blue.svg)](LICENSE)

A PostgreSQL-backed job queue and reliability playground built with TypeScript and Node.js.

**I built a job queue. Then I started trying to break it.**

[Read the technical blog on Medium](https://khushi-sharma01.medium.com/i-built-a-postgresql-job-queue-then-i-started-trying-to-break-it-eb8078ec2294) · [LinkedIn launch post](https://www.linkedin.com/feed/update/urn:li:activity:7545005015464230912/)

Kill a worker mid-job, watch its lease expire, and see a replacement worker recover the same job. The Playground runs real worker processes against an isolated PostgreSQL database.

<p align="center">
  <img src="docs/assets/worker-crash-recovery.gif" alt="Real Playground captures: Worker A claims a job, crashes, and Worker B completes it after lease recovery" width="700" />
</p>

*Actual experiment screenshots with condensed playback. The measured crash-to-reclaim time in this run was 4.993 seconds; the replacement job finished afterward.*

[Quick start](#quick-start) · [Architecture](#architecture) · [Playground](#worker-crash-playground) · [Benchmarks](#benchmarks) · [API](#api) · [Trade-offs](#what-it-guarantees-and-what-it-does-not)

## Features

- Atomic batch claiming with `FOR UPDATE SKIP LOCKED`, renewable leases, and fenced acknowledgements.
- At-least-once delivery, enqueue idempotency, delayed jobs, retries and dead-letter handling.
- Event-driven claiming with PostgreSQL `LISTEN/NOTIFY` and fallback polling.
- Standalone highly available reapers using session advisory locks.
- Worker crash, database restart and reaper failover integration tests.
- React failure playground, Prometheus metrics and Grafana dashboards.

In a paired local benchmark, the notification configuration reduced idle claim queries by **approximately 91%** (35.13 to 3.19 queries/s). This is a configuration-specific result, not a production throughput claim.

## Quick start

Run the complete local lab with Docker Compose:

```bash
git clone https://github.com/khushi-sharma01/pgqueue-ts.git
cd pgqueue-ts
docker compose -f infra/docker-compose.observability.yml up --build -d --wait
```

| Service | Address |
| --- | --- |
| Playground | [localhost:5173](http://127.0.0.1:5173) |
| Queue API | [localhost:3000/healthz](http://127.0.0.1:3000/healthz) |
| Prometheus | [localhost:9090](http://127.0.0.1:9090) |
| Grafana crash recovery dashboard | [localhost:3002/d/pgqueue-playground](http://127.0.0.1:3002/d/pgqueue-playground) |

Open the Playground and select **Run crash experiment**. The dashboard is backed by actual isolated job records and worker events. The local Grafana credentials and standalone setup are documented in [playground/README.md](playground/README.md).

This is a disposable local lab, not a hosted service. Do not expose the API, metrics, demo endpoints or example credentials publicly. To stop the lab, run:

```bash
docker compose -f infra/docker-compose.observability.yml down
```

## Architecture

![PGQueue architecture, enqueue API, PostgreSQL, workers, standalone reapers and monitoring](docs/assets/architecture.png)

Workers claim directly from PostgreSQL rather than through the API. The database coordinates job state and ownership; the separate reaper group handles expired leases. Embedded reaping remains available and is used by the isolated Playground.

## Worker crash playground

<table>
  <tr>
    <th>1. Worker A claims</th>
    <th>2. Worker A crashes</th>
    <th>3. Worker B completes</th>
  </tr>
  <tr>
    <td><img src="docs/assets/worker-active.png" alt="Original job active, attempt one" width="260" /></td>
    <td><img src="docs/assets/worker-crashed.png" alt="Worker A terminated and lease counting down" width="260" /></td>
    <td><img src="docs/assets/recovery-complete.png" alt="Recovery verified with two attempts" width="260" /></td>
  </tr>
</table>

The first execution stays unfinished; a different worker completes attempt two after the original lease expires. The three screenshots are from the same real local experiment.

![Recorded lease, worker state, attempts and recovery counters during the crash experiment](docs/assets/crash-timeline.png)

*Timeline generated from actual Playground metrics samples, not a Grafana screenshot. The dedicated Grafana dashboard is provisioned by the local Compose lab.*

See [Playground setup and monitoring](playground/README.md) for more details.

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

**The reaper.** In embedded mode every worker process scans for `state = 'active' AND locked_until <= clock_timestamp()`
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

- `make test-conformance` runs nine conformance test files covering crash recovery,
  contention (10,000 jobs), delayed jobs, retries and dead-letter, idempotency, leases,
  notifications, Playground behavior and reaper failover. Runtime varies by machine.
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

## Limitations and next experiments

- Full multi-worker scaling and database restart **under sustained load** still need benchmarks.
  A real database stop/start recovery experiment now covers a single in-flight probe.
- Prometheus/Grafana are validated by the local Compose integration test; production alerting and operational hardening remain follow-up work.
- Retention and partitioning: completed jobs stay in the table, which is fine at these
  sizes and wrong at 100x them.

Decisions and their trade-offs are in [docs/decisions](docs/decisions), the plan is in
[docs/plan.md](docs/plan.md), and the running log of bugs and surprises is in
[notes.md](notes.md).

## Resilience and event-driven workers

`CLAIM_MODE=notify` (default) uses one dedicated `LISTEN pgqueue_jobs` connection per
worker process, and wakes claim loops on matching commit-time notifications. The
jobs table is the durable source of truth: notifications are hints, not a delivery
guarantee. A generation counter closes the empty-claim/sleep race; a reconnect
forces a fresh claim. The default one-second fallback also finds delayed jobs,
scheduled retries and missed notifications. Set `CLAIM_MODE=poll IDLE_POLL_MS=100`
for the original polling baseline. With many workers, broadcast wakeups can still
cause contention; measure before scaling.

Upgrade an existing database (after the lease-token migration) with
`psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f spec/migrations/002-job-notifications.sql`.
The schema includes the trigger for fresh databases. Use a direct/session-pooled
PostgreSQL connection for LISTEN and reaper election, not a transaction pooler.

The embedded reaper remains the default for compatibility. To run a standalone
HA reaper group, set `REAPER_MODE=disabled` on all workers and run two or more
`npm run reaper` processes against the same database. One holds a session advisory
lock on the connection that performs recovery; the standby retries every
`REAPER_INTERVAL_SECONDS`. Failover is bounded by detection and the retry interval
under normal connectivity, not an unconditional real-time guarantee.

### Operational lab (local only)

```sh
docker compose -f infra/docker-compose.observability.yml up --build -d
```

API: http://127.0.0.1:3000, Prometheus: http://127.0.0.1:9090,
Grafana: http://127.0.0.1:3002 (admin / pgqueue-local).
Enqueue a job into the `reports` or `default` queue to see worker metrics.
The API exports database job counts and health at `/metrics`; worker/reaper
metrics are opt-in via `METRICS_PORT`, listening on loopback unless configured
otherwise. Keep metrics and example credentials private. The lab has two reapers
and one regular worker. It also runs the Playground on its own disposable
`pgqueue_demo` database. Stop any separately running Playground API/web processes
before starting the combined stack (ports 3001/5173).

Open http://127.0.0.1:5173, run the crash experiment, and open
[PGQueue | Playground crash recovery](http://127.0.0.1:3002/d/pgqueue-playground).
Prometheus scrapes the stable Playground API every second, even when a demo
worker is killed. The dashboard shows worker state, lease time, attempt count,
reaper events and verified recoveries. Counters persist until API restart;
session gauges clear on reset. The requeued state can be too brief to appear
in a scrape; the reaper event counter is the durable evidence during the API's lifetime.
See [Playground monitoring](playground/README.md#with-prometheus-and-grafana).

```sh
docker compose -f infra/docker-compose.observability.yml down -v
```

### Verification

- `npm run test:conformance`: includes notification transaction/rollback and
  leader SIGKILL failover tests.
- `node scripts/db-restart-test.mjs`: destructive restart experiment (ONLY a
  disposable database; requires explicit ALLOW_DB_RESTART_TEST, DATABASE_URL,
  DB_STOP_COMMAND, DB_START_COMMAND). CI runs this against its own Postgres service.
- `node bench/notify.mjs`: three paired local runs comparing 100 ms polling against
  notifications + 1 s fallback; measures actual empty claim counters, a single
  job wake-to-completion sample and 1,000-job drain throughput. Requires a built
  app and disposable DB. Results: `bench/results/notify-comparison.json`.

### Fresh paired benchmark (2027-01-01)

Three paired runs on a shared Linux test environment (Node 24, embedded PostgreSQL 19;
4 claim loops, batch size 4, 1,000 no-op jobs per drain). Medians of actual measurements:

| Metric | 100 ms polling | LISTEN + 1 s fallback |
| --- | ---: | ---: |
| Idle claim queries/sec | 35.13 | 3.19 |
| Single job enqueue-to-completion (observer polling) | 138 ms | 61 ms |
| Short drain throughput (jobs/sec) | 333 | 309 |

Idle claim statements fell by approximately **91%** in this setup. This compares
two complete configurations with different fallback intervals, not a controlled
equal-interval test of NOTIFY alone. The latency and drain samples are small,
noisy and not production capacity claims; no throughput improvement is asserted.
Raw run data: [notify-comparison.json](bench/results/notify-comparison.json).

![Paired polling versus LISTEN/NOTIFY benchmark results](docs/assets/notify-benchmark.png)

Neither a successfully renewed lease nor a notification proves a handler's
external effect is exactly-once. Handlers must be idempotent. Database availability,
connection limits, lock contention and table growth remain real trade-offs.

## License

[ISC](LICENSE).
