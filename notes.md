# Build notes

Running log of bugs, surprises and numbers, one entry per session.

## 2026-12-25

**Claim query returned the wrong column into `LIMIT`.** First run of the worker failed
with `invalid input syntax for type bigint: "laptop-1535-2"`. The claim statement takes
`($1 queues, $2 limit, $3 worker id, $4 lease)`, and I passed the worker id second. It
is the kind of bug that only shows up at runtime because every parameter is a different
type but none of them is checked until Postgres sees it. The fix is one line; the lesson
is to write the parameter list next to the SQL and read both together.

**`INSERT` without `state` violated the not-null constraint.** `spec/schema.sql` gives
`state` no default on purpose (it is part of the spec, not something I can change), so
the enqueue has to say `'queued'` explicitly. Worth knowing: any new insert path has to
do the same.

**`now()` is fine for `run_at`, `clock_timestamp()` is not optional for `job_runs`.**
The delayed-job test compares `run_at - created_at` against `delay_ms`, and both come
from the same transaction's `now()`, so the difference is exactly `delay_ms`. For the
run log the opposite is true: `now()` is frozen at transaction start, so a run that
takes 6 s would record the same start and finish.

**A k6 `--out json` stream is about 100 MB per S1 run.** 385,000 points for 50,000
requests. The analyser streams it line by line and the harness deletes the file after
bucketing; keeping the buckets and not the points is what makes the results directory
worth committing.

**The harness hung for two minutes on the first S1 run.** The `close` listener was
attached after `sampleWhile` had already returned, by which point k6 had exited and the
event had fired into nothing. Anything that waits on a child process needs its listener
attached before the waiting starts.

**Durability matters more than I expected, and it is easy to hide.** An early smoke run
had `fsync=off` and `synchronous_commit=off` for speed. Every number in `bench/results`
was taken with default durability, and `environment.json` records the settings so a
reader can check instead of trusting the README.

**Numbers from the first full bench (1 vCPU, 2 GB, Node 22, Postgres 19, same box):**

- S1: 1976 req/s holds p99 under 250 ms; the 4800 req/s stage tops out around 2000 and
  p99 goes to 410 ms. p50 stays under 1 ms until the last two stages.
- S2: 1670 jobs/s draining 20,000 `noop` jobs with 8 loops and claim batch 10, using
  1.6 s of CPU in total. The database is the limit, not the worker.
- S3: 106 jobs/s for both `worker_threads` and inline. On one core there is nothing to
  overlap, so the thread pool only costs RSS. It stays because the event loop has to be
  free for claims and heartbeats once job payloads get bigger.
