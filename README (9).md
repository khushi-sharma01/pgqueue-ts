# pgqueue-ts

A job queue on Postgres and Node.js that stays correct when workers crash, with the contract and the tests that decide whether it does.

Work in progress. The schema, the worker contract and the conformance suite exist; the worker and the API are being built against them.

## What is here now

- `spec/schema.sql` - the jobs table, the states, leases and the dead-letter path
- `spec/worker-contract.md` - what a worker must do: environment variables, worker ids, the reaper, lease and heartbeat rules
- `spec/openapi.yaml` - the HTTP surface
- `spec/conformance/` - tests for crash recovery (SIGKILL mid-job), contention, delayed jobs, flaky handlers and idempotency
- `docs/plan.md` - the build plan and the criteria for calling it done

## Status

The conformance suite is written and runs in CI, but the worker and the API are still stubs, so it does not pass yet, and the CI job is marked `continue-on-error` until it does. Benchmarks will land in `bench/`.

## Checks

```bash
npm install
npm run lint
npm run typecheck
npm test
```

The conformance suite needs a Postgres database and the API running:

```bash
npm run test:conformance
```

TypeScript, Fastify, node-postgres, pino, Vitest and Docker Compose.
