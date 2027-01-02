# PGQueue Playground

<p align="center">
  <img src="../docs/assets/worker-crash-recovery.gif" alt="Worker crash and lease recovery in the real Playground" width="600" />
</p>

*Real experiment captures, condensed for playback. See the [main README](../README.md#worker-crash-playground) for individual screenshots and the recorded metrics timeline.*

A local fault-injection lab using the real queue implementation: React and Fastify
show a dedicated Node worker being killed, its lease expiring, the reaper
requeuing the job, and a second worker acknowledging it.

## With Prometheus and Grafana

From the repository root, stop any existing standalone Playground API and web
processes so ports 3001 and 5173 are free, then run:

```sh
docker compose -f infra/docker-compose.observability.yml up --build -d
```

- Playground: http://127.0.0.1:5173
- Raw metrics: http://127.0.0.1:3001/metrics
- Prometheus: http://127.0.0.1:9090 (try `up{job="playground"}`)
- Grafana: http://127.0.0.1:3002/d/pgqueue-playground (admin / pgqueue-local)

Run the crash experiment and watch the dedicated dashboard. Worker A drops to
zero, the lease counts down, the reaped counter grows, worker B claims attempt 2,
and the verified recovery counter grows when B completes. The orchestrator
exports these metrics independently of child workers, so killing A does not
destroy its observed crash evidence. Recovery duration measures crash to
reclaim, not crash to job completion. All counters are process-lifetime totals,
and resetting the demo clears session gauges, not historical counters. A brief
queued state may be missed by sampling; the actual reaper log event is counted.
The one-second scrape interval is for this short experiment, not a general
production recommendation.

The combined stack binds host ports to loopback and uses a dedicated database.
The API and web bind internally to the container network; do not expose them
publicly. To stop, use `docker compose -f infra/docker-compose.observability.yml down`
(add `-v` only to discard local lab data).

## Start locally without monitoring

From the repository root, with Node 22.21+ and Docker:

```sh
npm ci
npm run build
docker compose -f infra/docker-compose.playground.yml up -d --wait
npm ci --prefix playground/web
```

Terminal 1:

```sh
DEMO_MODE=true DEMO_DATABASE_URL=postgres://pgqueue:pgqueue@127.0.0.1:5433/pgqueue_demo npm run playground:api
```

Terminal 2:

```sh
npm --prefix playground/web run dev
```

Open http://127.0.0.1:5173 and click **Run crash experiment**. The automatic
mode waits until a real probe run exists before requesting SIGKILL.
Manual mode lets you click Crash Worker A while the first probe (12 seconds)
is still executing. A lease lasts 6 seconds and the reaper checks every 0.5 seconds.
Polls read the lease countdown from the database clock; the reaper event is
captured from the worker's structured logs, not inferred from a brief queued state.

For a frontend production build: `npm --prefix playground/web run build` then
`npm --prefix playground/web run preview` (still local, proxies the API).
Stop both Node processes, then:

```sh
docker compose -f infra/docker-compose.playground.yml down -v
```

## Isolation and limits

- A separate disposable PostgreSQL database named pgqueue_demo is mandatory.
  Do not point this at a production database. The regular Fastify API does not
  expose any demo endpoints.
- Host-published ports are bound to loopback. One session at a time, two-second creation
  cooldown, 120-second session lifetime, fixed probe payload and worker config.
- State-changing requests require a custom header and allowed browser origin;
  the random session ID is a local capability. No client-provided PID, command,
  queue, payload or worker settings. This is **not public-hosting authentication**.
- The orchestrator tracks only its own child handles and terminates them on cleanup.
  Demo workers exit when their IPC channel disconnects; normal workers are unchanged.
- Session metadata lives in memory. A restarted API discards previous sessions and
  removes leftover playground rows in the dedicated DB. A DB advisory lock prevents
  two playground servers from claiming this cleanup responsibility simultaneously.
- Do not publicly deploy this MVP as-is. Add authentication, TLS, distributed
  rate limits, resource quotas, sandboxing, and cross-session authorization first.

## What the demo proves

A SIGKILL ends the first attempt without cleanup, and heartbeats stop. The
reaper recovers the expired job; the replacement claims it under a new lease token.
The final report checks that the two recorded runs have different worker IDs,
the first remained unfinished, and the second completed. This is at-least-once
delivery, not exactly-once side effects.

The conformance suite includes the full experiment and lease-fencing regressions.
