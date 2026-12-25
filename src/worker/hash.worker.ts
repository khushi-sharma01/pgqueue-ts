import { createHash } from 'node:crypto';
import { parentPort } from 'node:worker_threads';

// CPU-bound work lives off the event loop: the main thread stays free to claim,
// heartbeat and ack while these run.
parentPort?.on('message', (message: { id: number; n: number }) => {
  const hash = createHash('sha256');
  for (let i = 0; i < message.n; i += 1) {
    hash.update(`block-${i}`);
  }
  parentPort?.postMessage({ id: message.id, digest: hash.digest('hex') });
});
