# 003 How the benchmarks are measured

**Context.** A queue benchmark is easy to fake: closed-loop load generators hide latency
under saturation, averages hide tails, and one run hides variance.

**Decision.** Enqueue is measured with k6's `ramping-arrival-rate` executor, which keeps
offering the target rate when the API slows down, and the raw points are bucketed into
5 s windows so the report can name the rate at which p99 crossed 250 ms instead of
quoting one aggregate for a ramp spanning four rates. Drain scenarios preload jobs
straight into the table so they measure claiming and acking, not HTTP. Every scenario
runs three times in a fixed order and the report shows median, min and max. CPU time and
peak RSS come from `/proc`, not from the process under test.

**Trade-off.** Three runs of a short ramp is not a soak test, and 5 s buckets set the
resolution of the breaking point. Runs on one vCPU also cannot separate API, worker and
Postgres cost, because they all share the core.

**Alternatives.** `autocannon` and friends are closed-loop by default and would have
made the API look better than it is. Long soaks would find leaks but do not fit a
20-hour build.
