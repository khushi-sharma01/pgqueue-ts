import { pool } from '../db/pool.js';
import { registry, depth, dbUp } from '../metrics/index.js';
import Fastify, { type FastifyError, type FastifyInstance } from 'fastify';
import { enqueueJob, getJob, getQueueStats, requeueJob, toJob } from '../db/queries.js';

export const JOB_TYPES = ['noop', 'hash', 'flaky', 'probe', 'sleep'] as const;

interface EnqueueBody {
  queue: string;
  type: string;
  payload: Record<string, unknown>;
  priority?: number;
  delay_ms?: number;
  max_attempts?: number;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const apiError = (code: string, message: string) => ({ error: { code, message } });

const notFound = () => apiError('not_found', 'job not found');

const enqueueSchema = {
  body: {
    type: 'object',
    required: ['queue', 'type', 'payload'],
    properties: {
      queue: { type: 'string', minLength: 1, maxLength: 100 },
      type: { type: 'string', enum: [...JOB_TYPES] },
      payload: { type: 'object' },
      priority: { type: 'integer', default: 0 },
      delay_ms: { type: 'integer', minimum: 0, default: 0 },
      max_attempts: { type: 'integer', minimum: 1, maximum: 20, default: 5 },
    },
  },
  headers: {
    type: 'object',
    properties: {
      'idempotency-key': { type: 'string', maxLength: 255 },
    },
  },
} as const;

export function buildApp(options: { logger?: boolean } = {}): FastifyInstance {
  const app = Fastify({
    // LOG_LEVEL=warn keeps the conformance run readable; scripts/run-conformance.mjs
    // sets it so the suite prints test results and not a line per request.
    logger:
      options.logger ??
      (process.env.NODE_ENV === 'test' ? false : { level: process.env.LOG_LEVEL ?? 'info' }),
  });

  // Every error leaves in the shape spec/openapi.yaml documents.
  app.setErrorHandler((error: FastifyError, request, reply) => {
    if (error.validation) {
      void reply.status(400).send(apiError('invalid_request', error.message ?? 'invalid request'));
      return;
    }
    if (error.statusCode && error.statusCode >= 400 && error.statusCode < 500) {
      void reply.status(error.statusCode).send(apiError('invalid_request', error.message));
      return;
    }
    request.log.error({ err: error }, 'request failed');
    void reply.status(500).send(apiError('internal_error', 'internal error'));
  });

  app.get('/healthz', async () => ({ status: 'ok' }));
  app.get('/metrics', async (_request, reply) => {
    try {
      const { rows } = await pool.query(
        'SELECT state, count(*)::int AS n FROM jobs GROUP BY state',
      );
      for (const state of ['queued', 'active', 'completed', 'dead']) {
        depth.set({ state }, rows.find((row) => row.state === state)?.n ?? 0);
      }
      dbUp.set(1);
    } catch {
      depth.reset();
      dbUp.set(0);
    }
    return reply.type(registry.contentType).send(await registry.metrics());
  });

  app.post('/v1/jobs', { schema: enqueueSchema }, async (request, reply) => {
    const body = request.body as EnqueueBody;
    const headerKey = request.headers['idempotency-key'];
    const idempotencyKey =
      typeof headerKey === 'string' && headerKey.trim() !== '' ? headerKey.trim() : null;

    const { job, created } = await enqueueJob({
      queue: body.queue,
      type: body.type,
      payload: body.payload,
      priority: body.priority ?? 0,
      delayMs: body.delay_ms ?? 0,
      maxAttempts: body.max_attempts ?? 5,
      idempotencyKey,
    });

    return reply.status(created ? 201 : 200).send(toJob(job));
  });

  app.get('/v1/jobs/:id', async (request, reply) => {
    const { id } = request.params as { id: string };
    if (!UUID.test(id)) return reply.status(404).send(notFound());
    const job = await getJob(id);
    if (!job) return reply.status(404).send(notFound());
    return reply.status(200).send(toJob(job));
  });

  app.get('/v1/queues/:name/stats', async (request, reply) => {
    const { name } = request.params as { name: string };
    return reply.status(200).send(await getQueueStats(name));
  });

  // Stretch: put a dead job back on the queue with a fresh set of attempts.
  app.post('/v1/jobs/:id/requeue', async (request, reply) => {
    const { id } = request.params as { id: string };
    if (!UUID.test(id)) return reply.status(404).send(notFound());
    const requeued = await requeueJob(id);
    if (requeued) return reply.status(200).send(toJob(requeued));

    const existing = await getJob(id);
    if (!existing) return reply.status(404).send(notFound());
    return reply
      .status(409)
      .send(apiError('not_dead', `job is ${existing.state}, only dead jobs can be requeued`));
  });

  return app;
}
