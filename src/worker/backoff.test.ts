import { describe, expect, it } from 'vitest';
import { retryDelaySeconds } from './backoff.js';

describe('retryDelaySeconds', () => {
  it('doubles from a 1 s base, with at most 20% jitter', () => {
    for (const [attempt, base] of [
      [1, 1],
      [2, 2],
      [3, 4],
      [4, 8],
    ] as const) {
      for (let run = 0; run < 50; run += 1) {
        const delay = retryDelaySeconds(attempt);
        expect(delay).toBeGreaterThanOrEqual(base);
        expect(delay).toBeLessThanOrEqual(base * 1.2);
      }
    }
  });

  it('caps the exponential part at one hour before jitter', () => {
    // The cap applies to base * 2^(attempt - 1); the jitter is added after it,
    // so the longest delay is 1 h + 20%.
    for (let run = 0; run < 20; run += 1) {
      const delay = retryDelaySeconds(40);
      expect(delay).toBeGreaterThanOrEqual(3600);
      expect(delay).toBeLessThanOrEqual(4320);
    }
  });
});
