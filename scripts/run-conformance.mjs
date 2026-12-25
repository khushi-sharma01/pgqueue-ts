#!/usr/bin/env node
// Starts the API, waits for /healthz, runs the conformance suite, then stops the
// API again. The suite starts its own worker processes, so this is all a local
// run needs beyond a database with spec/schema.sql loaded.
import { spawn } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const API_URL = process.env.API_URL ?? 'http://localhost:3000';
const port = new URL(API_URL).port || '3000';

const api = spawn(process.execPath, ['dist/src/api/server.js'], {
  cwd: repo,
  env: { ...process.env, PORT: port, LOG_LEVEL: 'warn' },
  stdio: ['ignore', 'inherit', 'inherit'],
});

const stopApi = () => {
  if (!api.killed) api.kill('SIGTERM');
};
process.on('exit', stopApi);

async function waitForHealth(timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${API_URL}/healthz`);
      if (res.ok) return;
    } catch {
      // still starting
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`API did not answer ${API_URL}/healthz within ${timeoutMs}ms`);
}

await waitForHealth();

const vitest = spawn('npx', ['vitest', 'run', 'spec/conformance', ...process.argv.slice(2)], {
  cwd: repo,
  env: { ...process.env, API_URL },
  stdio: 'inherit',
});

const code = await new Promise((resolve) => vitest.on('close', resolve));
stopApi();
process.exit(code ?? 1);
