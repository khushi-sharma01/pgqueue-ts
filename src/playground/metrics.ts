import { Counter, Gauge, Registry } from 'prom-client';
import type { JobState } from '../db/queries.js';

export class PlaygroundMetrics {
  readonly registry = new Registry();
  private counter(name: string, help: string) {
    return new Counter({ name: 'pgqueue_playground_' + name, help, registers: [this.registry] });
  }
  private gauge<T extends string = never>(name: string, help: string, labelNames: T[] = []) {
    return new Gauge<T>({
      name: 'pgqueue_playground_' + name,
      help,
      labelNames,
      registers: [this.registry],
    });
  }
  readonly experiments = this.counter('experiments_total', 'Demo sessions started');
  readonly crashes = this.counter('worker_crashes_total', 'Demo worker A crashes');
  readonly reaped = this.counter('leases_reaped_total', 'Demo expired leases reaped');
  readonly recoveries = this.counter('recoveries_total', 'Verified successful crash recoveries');
  readonly attempts = this.gauge('attempts', 'Current session job attempts');
  readonly lease = this.gauge('lease_remaining_seconds', 'Current job lease time remaining');
  readonly active = this.gauge('session_active', 'Whether a demo session exists');
  readonly recovery = this.gauge(
    'last_recovery_seconds',
    'Last verified crash to reclaim duration',
  );
  readonly state = this.gauge('job_state', 'Current job state (one-hot)', ['state']);
  readonly worker = this.gauge('worker_running', 'Current demo child process running', ['worker']);

  constructor() {
    this.clearSession();
    this.recovery.set(0);
  }
  setState(state?: JobState) {
    for (const value of ['queued', 'active', 'completed', 'dead'])
      this.state.set({ state: value }, Number(state === value));
  }
  setWorkers(a: boolean, b: boolean) {
    this.worker.set({ worker: 'A' }, Number(a));
    this.worker.set({ worker: 'B' }, Number(b));
  }
  clearSession() {
    this.active.set(0);
    this.attempts.set(0);
    this.lease.set(0);
    this.setState();
    this.setWorkers(false, false);
  }
}
