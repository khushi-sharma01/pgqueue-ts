import { config } from '../config.js';
import { pool } from '../db/pool.js';
import { buildApp } from './app.js';

const app = buildApp();

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.on(signal, () => {
    void (async () => {
      await app.close();
      await pool.end().catch(() => undefined);
      process.exit(0);
    })();
  });
}

await app.listen({ port: config.port, host: '0.0.0.0' });
