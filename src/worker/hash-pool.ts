import { existsSync } from 'node:fs';
import { cpus } from 'node:os';
import { fileURLToPath } from 'node:url';
import { Worker } from 'node:worker_threads';

interface Pending {
  n: number;
  resolve: (digest: string) => void;
  reject: (err: Error) => void;
}

interface Slot {
  worker: Worker;
  pending?: Pending;
}

// A worker file that exists as .js when the project is built, and as .ts when it
// runs straight from source (tsx).
function hashWorkerUrl(): URL {
  const js = new URL('./hash.worker.js', import.meta.url);
  if (existsSync(fileURLToPath(js))) return js;
  return new URL('./hash.worker.ts', import.meta.url);
}

// Fixed-size pool of worker_threads for the `hash` job type. One job per thread
// at a time; extra jobs wait in order for a free thread.
export class HashPool {
  private readonly slots: Slot[] = [];
  private readonly waiting: Pending[] = [];
  private readonly size: number;

  constructor(size = Math.max(1, Math.min(4, cpus().length))) {
    this.size = size;
  }

  run(n: number): Promise<string> {
    return new Promise<string>((resolve, reject) => {
      const pending: Pending = { n, resolve, reject };
      const free = this.slots.find((slot) => slot.pending === undefined);
      if (free) {
        this.dispatch(free, pending);
      } else if (this.slots.length < this.size) {
        this.dispatch(this.createSlot(), pending);
      } else {
        this.waiting.push(pending);
      }
    });
  }

  async close(): Promise<void> {
    await Promise.all(this.slots.map((slot) => slot.worker.terminate()));
    this.slots.length = 0;
  }

  private createSlot(): Slot {
    const worker = new Worker(hashWorkerUrl());
    const slot: Slot = { worker };
    worker.on('message', (message: { digest: string }) => {
      const pending = slot.pending;
      slot.pending = undefined;
      pending?.resolve(message.digest);
      const next = this.waiting.shift();
      if (next) this.dispatch(slot, next);
    });
    worker.on('error', (err: Error) => {
      const pending = slot.pending;
      slot.pending = undefined;
      pending?.reject(err);
    });
    this.slots.push(slot);
    return slot;
  }

  private dispatch(slot: Slot, pending: Pending): void {
    slot.pending = pending;
    slot.worker.postMessage({ n: pending.n });
  }
}
