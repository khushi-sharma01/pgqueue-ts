import pg from 'pg';
import { config } from '../config.js';

export function createPool(max: number, connectionString = config.databaseUrl): pg.Pool {
  const created = new pg.Pool({ connectionString, max, connectionTimeoutMillis: 3000 });

  // Without this handler, an error on an idle connection (for example when
  // Postgres restarts) would crash the whole process.
  created.on('error', (err) => {
    console.error('idle pg client error', err.message);
  });

  return created;
}

export const pool = createPool(config.dbPoolMax);
