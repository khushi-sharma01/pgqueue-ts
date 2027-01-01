import { afterAll, expect, it } from 'vitest';
import { sleep, pool, DATABASE_URL } from './helpers.js';
import { Playground } from '../../src/playground/orchestrator.js';
import { buildPlayground } from '../../src/playground/app.js';

afterAll(() => pool.end());

it('isolates the demo and verifies a real SIGKILL and recovered probe', async () => {
  const demo = new Playground(pool, DATABASE_URL);
  const app = buildPlayground(demo);
  const headers = { 'x-pgqueue-demo': '1' };
  const scrape = async () => {
    const response = await app.inject({ url: '/metrics' });
    expect(response.statusCode).toBe(200);
    expect(response.headers['content-type']).toContain('text/plain');
    return response.body;
  };
  try {
    expect(await scrape()).toContain('pgqueue_playground_worker_crashes_total 0');
    expect(await scrape()).toContain('pgqueue_playground_session_active 0');
    expect((await app.inject({ method: 'POST', url: '/v1/demo/sessions' })).statusCode).toBe(403);
    expect(
      (
        await app.inject({
          method: 'POST',
          url: '/v1/demo/sessions',
          headers: { ...headers, origin: 'https://untrusted.example' },
        })
      ).statusCode,
    ).toBe(403);
    const start = await app.inject({ method: 'POST', url: '/v1/demo/sessions', headers });
    expect(start.statusCode).toBe(201);
    const { id, jobId } = start.json();
    const url = '/v1/demo/sessions/' + id;
    expect(
      (await app.inject({ method: 'POST', url: '/v1/demo/sessions', headers })).statusCode,
    ).toBe(409);
    expect((await app.inject({ url: '/v1/demo/sessions/wrong-id' })).statusCode).toBe(404);
    let snapshot = await demo.snapshot(id);
    const deadline = Date.now() + 10000;
    while (!snapshot.canCrash && Date.now() < deadline) {
      await sleep(100);
      snapshot = await demo.snapshot(id);
    }
    expect(snapshot.canCrash).toBe(true);
    expect((await app.inject({ method: 'POST', url: url + '/crash', headers })).statusCode).toBe(
      200,
    );
    expect((await app.inject({ method: 'POST', url: url + '/crash', headers })).statusCode).toBe(
      409,
    );
    const recoveryDeadline = Date.now() + 30000;
    while (Date.now() < recoveryDeadline) {
      snapshot = await demo.snapshot(id);
      if (snapshot.recovered) break;
      await sleep(200);
    }
    expect(snapshot.recovered).toBe(true);
    expect(snapshot.job.attempts).toBe(2);
    expect(snapshot.runs).toHaveLength(2);
    expect(snapshot.runs[0]?.finished_at).toBeNull();
    expect(snapshot.runs[1]?.finished_at).not.toBeNull();
    expect(snapshot.events.some((e) => e.kind === 'reaped')).toBe(true);
    const metrics = await scrape();
    for (const name of ['experiments', 'worker_crashes', 'leases_reaped', 'recoveries']) {
      expect(metrics).toContain(`pgqueue_playground_${name}_total 1`);
    }
    expect(metrics).toContain('pgqueue_playground_job_state{state="completed"} 1');
    expect(metrics).toContain('pgqueue_playground_attempts 2');
    expect(metrics).toContain('pgqueue_playground_worker_running{worker="A"} 0');
    expect(metrics).toContain('pgqueue_playground_worker_running{worker="B"} 0');
    expect(metrics).not.toContain(id);
    expect(metrics).not.toContain(jobId);
    const duration = Number(
      metrics.match(/pgqueue_playground_last_recovery_seconds ([0-9.]+)/)?.[1],
    );
    expect(duration).toBeGreaterThan(0);
    await demo.snapshot(id);
    expect(await scrape()).toBe(metrics);
    expect((await app.inject({ method: 'DELETE', url, headers })).statusCode).toBe(204);
    const resetMetrics = await scrape();
    expect(resetMetrics).toContain('pgqueue_playground_session_active 0');
    expect(resetMetrics).toContain('pgqueue_playground_attempts 0');
    expect(resetMetrics).toContain('pgqueue_playground_job_state{state="completed"} 0');
    expect(resetMetrics).toContain('pgqueue_playground_recoveries_total 1');
    expect((await pool.query('SELECT id FROM jobs WHERE id = $1', [jobId])).rowCount).toBe(0);
    expect((await pool.query('SELECT id FROM job_runs WHERE job_id = $1', [jobId])).rowCount).toBe(
      0,
    );
  } finally {
    await app.close();
  }
}, 45000);
