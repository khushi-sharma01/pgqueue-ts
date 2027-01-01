import pg from 'pg';

export const JOB_CHANNEL = 'pgqueue_jobs';

// Generation counter avoids the race between an empty claim and entering sleep.
// Each loop has its own waiter but shares one LISTEN connection per process.
export class Wakeup {
  private generation = 0;
  private waiters = new Set<() => void>();
  private client?: pg.Client;
  private stopped = false;
  private retry?: ReturnType<typeof setTimeout>;
  private pending?: Promise<void>;

  constructor(
    private readonly url: string,
    private readonly queues: readonly string[],
    private readonly onEvent: (
      event: 'notification' | 'connected' | 'disconnected',
    ) => void = () => {},
  ) {}
  version() {
    return this.generation;
  }
  signal() {
    this.generation++;
    for (const wake of this.waiters) wake();
  }
  wait(version: number, ms: number): Promise<void> {
    if (this.stopped || version !== this.generation) return Promise.resolve();
    return new Promise((resolve) => {
      const wake = () => {
        clearTimeout(timer);
        this.waiters.delete(wake);
        resolve();
      };
      const timer = setTimeout(wake, ms);
      this.waiters.add(wake);
    });
  }
  start() {
    if (!this.stopped && !this.client && !this.pending) {
      this.pending = this.connect().finally(() => {
        this.pending = undefined;
      });
    }
  }
  private scheduleReconnect() {
    clearTimeout(this.retry);
    if (this.stopped) return;
    this.retry = setTimeout(() => {
      if (this.pending) this.scheduleReconnect();
      else this.start();
    }, 500);
  }
  private async connect() {
    const client = new pg.Client({
      connectionString: this.url,
      connectionTimeoutMillis: 3000,
      keepAlive: true,
    });
    this.client = client;
    const disconnect = () => {
      if (this.client !== client) return;
      this.client = undefined;
      this.onEvent('disconnected');
      this.signal();
      void client.end().catch(() => undefined);
      this.scheduleReconnect();
    };
    client.on('error', disconnect);
    client.on('end', disconnect);
    client.on('notification', (message) => {
      if (
        message.channel === JOB_CHANNEL &&
        (!message.payload || this.queues.includes(message.payload))
      ) {
        this.onEvent('notification');
        this.signal();
      }
    });
    try {
      await client.connect();
      await client.query('LISTEN pgqueue_jobs');
      if (!this.stopped && this.client === client) {
        this.onEvent('connected');
        this.signal(); // inspect DB after LISTEN, including after reconnect
      }
    } catch {
      disconnect();
    }
  }
  async close() {
    this.stopped = true;
    clearTimeout(this.retry);
    this.signal();
    const client = this.client;
    this.client = undefined;
    if (client) await client.end().catch(() => undefined);
    await this.pending;
  }
}
