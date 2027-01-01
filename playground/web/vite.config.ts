import { defineConfig } from 'vite';
import { env } from 'node:process';
const api = env.PLAYGROUND_API_URL ?? 'http://127.0.0.1:3001';
export default defineConfig({
  server: {
    host: '127.0.0.1',
    port: 5173,
    strictPort: true,
    proxy: { '/v1/demo': api },
  },
  preview: {
    host: '127.0.0.1',
    port: 5173,
    strictPort: true,
    proxy: { '/v1/demo': api },
  },
});
