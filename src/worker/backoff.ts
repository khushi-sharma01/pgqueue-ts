// Retry delay is min(cap, base * 2^(attempt - 1)) plus up to 20% jitter,
// with base 1 s and cap 1 h (docs/plan.md, behavior rules). `attempt` is the
// attempt number that just failed, so the first retry waits about 1 s.
export function retryDelaySeconds(attempt: number): number {
  const base = 1;
  const cap = 3600;
  const exponential = Math.min(cap, base * 2 ** Math.max(0, attempt - 1));
  const jitter = Math.random() * 0.2 * exponential;
  return Math.round((exponential + jitter) * 1000) / 1000;
}
