import Fastify from 'fastify';
import { Playground, DemoError } from './orchestrator.js';

export function buildPlayground(demo: Playground) {
  const app = Fastify({ logger: false, bodyLimit: 1024 });
  app.addHook('onRequest', async (request, reply) => {
    // No cross-origin browser writes, even on localhost. Vite proxies same-origin requests.
    const origin = request.headers.origin;
    if (
      origin &&
      !['http://127.0.0.1:5173', 'http://localhost:5173', 'http://127.0.0.1:3001'].includes(origin)
    ) {
      return reply.code(403).send({ error: 'Origin not allowed' });
    }
    if (request.method !== 'GET' && request.headers['x-pgqueue-demo'] !== '1') {
      return reply.code(403).send({ error: 'Demo header required' });
    }
  });
  app.setErrorHandler((error, request, reply) => {
    if (error instanceof DemoError)
      return reply.code(error.statusCode).send({ error: error.message });
    request.log.error(error);
    return reply.code(500).send({ error: 'Demo operation failed' });
  });
  app.addHook('onSend', async (_request, reply, payload) => {
    reply.header('Cache-Control', 'no-store');
    return payload;
  });
  app.get('/metrics', async (_request, reply) =>
    reply.type(demo.metrics.registry.contentType).send(await demo.metrics.registry.metrics()),
  );
  app.post('/v1/demo/sessions', async (_request, reply) =>
    reply.code(201).send(await demo.start()),
  );
  app.get<{ Params: { id: string } }>('/v1/demo/sessions/:id', async (request) =>
    demo.snapshot(request.params.id),
  );
  app.post<{ Params: { id: string } }>('/v1/demo/sessions/:id/crash', async (request) =>
    demo.crash(request.params.id),
  );
  app.delete<{ Params: { id: string } }>('/v1/demo/sessions/:id', async (request, reply) => {
    await demo.reset(request.params.id);
    return reply.code(204).send();
  });
  app.addHook('onClose', async () => demo.close());
  return app;
}
