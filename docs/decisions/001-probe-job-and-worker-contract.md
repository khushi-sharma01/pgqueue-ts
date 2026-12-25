# 001 A `probe` job type and a written worker contract

**Context.** The correctness tests need to prove what happened to a job, not just count
completions: that a killed run never finished, that the re-run happened on a different
worker, and that two runs of one job never overlapped in time. The benchmark's `noop`
handler cannot do that without adding two writes per job to the hot path and changing
the thing it measures.

**Decision.** A `probe` job type that only the tests use: it inserts a row into
`job_runs` when it starts, sleeps, and stamps `finished_at` when it ends. A run that is
killed keeps `finished_at = NULL`, so the tests can read the history of a job out of the
database. The worker behaviour the tests depend on (environment variables, the
`<hostname>-<pid>-<loop>` worker id, the reaper) is written down in
`spec/worker-contract.md`, which is what makes the suite black-box.

**Trade-off.** A test-only job type in the production worker, and a second table that
grows with test volume. Both are cheap and both are excluded from the benchmarks.

**Alternatives.** Asserting on logs is fragile across restarts. Polling `jobs` alone
cannot show that a run was interrupted rather than retried.
