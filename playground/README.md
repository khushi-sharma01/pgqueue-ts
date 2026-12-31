# PGQueue Playground

A local fault-injection lab using the real queue implementation: React and Fastify
show a dedicated Node worker being killed, its lease expiring, the reaper
requeuing the job, and a second worker acknowledging it.

## Start locally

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
- Only loopback hosts are bound. One session at a time, two-second creation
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
