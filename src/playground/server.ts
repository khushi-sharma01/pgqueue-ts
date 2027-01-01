import { createPool } from '../db/pool.js';
import { buildPlayground } from './app.js';
import { Playground } from './orchestrator.js';

const databaseUrl = process.env.DEMO_DATABASE_URL;
if (process.env.DEMO_MODE !== 'true' || !databaseUrl) {
  throw new Error(
    'Set DEMO_MODE=true and DEMO_DATABASE_URL pointing to a dedicated disposable demo database',
  );
}
const parsed = new URL(databaseUrl);
if (parsed.pathname !== '/pgqueue_demo')
  throw new Error('Demo database must be named pgqueue_demo');
const db = createPool(4, databaseUrl);
const lock = await db.connect();
const { rows } = await lock.query('SELECT pg_try_advisory_lock(81024001) AS acquired');
if (!rows[0]?.acquired) {
  lock.release();
  await db.end();
  throw new Error('Another playground owns the demo database');
}
const demo = new Playground(db, databaseUrl);
const app = buildPlayground(demo);
try {
  await db.query('SELECT lease_token FROM jobs LIMIT 0');
  // Dedicated disposable database: remove leftovers from a previous demo process.
  await db.query(
    "DELETE FROM job_runs WHERE job_id IN (SELECT id FROM jobs WHERE queue LIKE 'playground-%')",
  );
  await db.query("DELETE FROM jobs WHERE queue LIKE 'playground-%'");
  const host = process.env.DEMO_BIND_HOST ?? '127.0.0.1';
  await app.listen({ host, port: 3001 });
  console.log(`Playground API listening at http://${host}:3001`);
} catch (err) {
  await app.close();
  lock.release();
  await db.end();
  throw err;
}
let stopping = false;
for (const signal of ['SIGINT', 'SIGTERM'] as const)
  process.on(signal, () => {
    if (stopping) return;
    stopping = true;
    void app
      .close()
      .finally(() => {
        lock.release();
        return db.end();
      })
      .catch(console.error);
  });
