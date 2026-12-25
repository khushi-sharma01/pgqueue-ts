# Benchmarks

Three scenarios from [docs/plan.md](../docs/plan.md), run against a local Postgres,
a local API process and a local worker process. Results land in `results/` as raw
JSON per run, and `results/summary.md` is rebuilt from them.

## What runs

| Scenario | Script | What it does |
| --- | --- | --- |
| S1 enqueue ramp | `k6/s1-enqueue.js` | Open-loop `ramping-arrival-rate` on `POST /v1/jobs`, 100 to 4800 req/s. `lib/analyze-s1.mjs` buckets the raw points into 5 s windows so the report can name the rate where p99 crossed 250 ms. |
| S2 drain | `run.mjs` | Preloads 20,000 `noop` jobs, starts one worker process with 8 claim loops and claim batch 10, measures jobs/s until the queue is empty. |
| S3 CPU-bound | `run.mjs` | 500 `hash` jobs of 100,000 SHA-256 iterations, once through `worker_threads` and once inline on the event loop (`HASH_EXECUTION=inline`). |

CPU time and peak RSS come from `/proc`, not from the process under test.

## Reproducing

```bash
docker compose -f infra/docker-compose.yml up -d   # Postgres 16 on :5432
make schema                                       # if the database is not new
npm ci
make bench                                        # build + 3 runs per scenario + report
make report                                       # rebuild results/summary.md only
```

`make bench` needs `k6` on `PATH`, or `K6_BIN=/path/to/k6`. It runs everything
three times, in a fixed order, and each result file keeps its own numbers so the
report can show median, min and max instead of one lucky run.

Useful flags: `--scenario s1,s2` to run a subset, `--runs 1` for a smoke test,
`--fresh` to clear `results/` first.

## What the numbers mean, and what they do not

- The recorded runs were on **1 vCPU, 2 GB**, with Node 22 and Postgres 19 on the
  same machine, default durability (`fsync=on`, `synchronous_commit=on`). The API
  and the worker compete for that single core with Postgres itself.
- `results/environment.json` records the machine, the Postgres settings, the k6
  version and whether the tree had uncommitted changes when the numbers were taken.
- S1's `max rate with p99 < 250 ms` is read off 5 s buckets, so it is a resolution
  of about one bucket wide, not an exact cliff.
- S3 on one core cannot show the throughput win `worker_threads` gives you with
  spare cores: there is nothing to overlap with. What it does show is that the
  thread pool costs about 10 MB of RSS and, on this workload, throughput is the
  same either way. The reason to keep `worker_threads` is the event loop staying
  free for claims, heartbeats and acks, which does not show up in jobs/s at this
  job size.
- These are numbers for this workload on this setup. A 4-core box or a network
  hop to Postgres moves all of them.
