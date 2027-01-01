import { createServer } from 'node:http';
import { Registry, Counter, Gauge, Histogram, collectDefaultMetrics } from 'prom-client';

export const registry = new Registry();
collectDefaultMetrics({ register: registry });
const registers = [registry];
export const claims = new Counter({
  name: 'pgqueue_claim_queries_total',
  help: 'Claim statements by outcome',
  labelNames: ['result'] as const,
  registers,
});
export const notifications = new Counter({
  name: 'pgqueue_listener_events_total',
  help: 'LISTEN lifecycle and wakeup events',
  labelNames: ['event'] as const,
  registers,
});
export const heartbeats = new Counter({
  name: 'pgqueue_heartbeat_queries_total',
  help: 'Periodic heartbeat statements',
  labelNames: ['result'] as const,
  registers,
});
export const jobs = new Counter({
  name: 'pgqueue_job_attempts_total',
  help: 'Job handling outcomes',
  labelNames: ['result'] as const,
  registers,
});
export const duration = new Histogram({
  name: 'pgqueue_job_duration_seconds',
  help: 'Handler and acknowledgement duration',
  registers,
  buckets: [0.01, 0.05, 0.1, 0.5, 1, 5, 15, 60],
});
export const executing = new Gauge({
  name: 'pgqueue_executing_jobs',
  help: 'Currently executing handlers',
  registers,
});
export const reaped = new Counter({
  name: 'pgqueue_reaped_jobs_total',
  help: 'Expired leases recovered by resulting state',
  labelNames: ['state'] as const,
  registers,
});
export const leader = new Gauge({
  name: 'pgqueue_reaper_leader',
  help: '1 if standalone reaper holds the database advisory lock',
  registers,
});
export const depth = new Gauge({
  name: 'pgqueue_jobs_by_state',
  help: 'Database jobs grouped by state, no per-job labels',
  labelNames: ['state'] as const,
  registers,
});
export const dbUp = new Gauge({
  name: 'pgqueue_database_up',
  help: 'Database query health during API metrics scrape',
  registers,
});

export async function startMetrics() {
  const port = Number(process.env.METRICS_PORT ?? 0);
  if (!port) return undefined;
  const server = createServer((req, res) => {
    if (req.url !== '/metrics') {
      res.writeHead(404).end();
      return;
    }
    void registry.metrics().then(
      (body) => res.writeHead(200, { 'Content-Type': registry.contentType }).end(body),
      () => res.writeHead(500).end(),
    );
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, process.env.METRICS_HOST ?? '127.0.0.1', () => {
      server.removeListener('error', reject);
      resolve();
    });
  });
  return server;
}
