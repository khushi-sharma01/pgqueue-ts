import http from 'k6/http';
import { check } from 'k6';

// S1 enqueue ramp. An arrival-rate executor keeps offering load at the target
// rate even when the API slows down, so the latency numbers do not suffer from
// coordinated omission the way a closed-loop VU test would.
//
// No thresholds here on purpose: this run is meant to find the breaking point,
// and a threshold would abort the run right where the interesting data starts.
// bench/lib/analyze-s1.mjs turns the raw points into rate-vs-latency buckets.

const TARGET = __ENV.TARGET;
const QUEUE = __ENV.QUEUE || 'bench-s1';

export const options = {
  scenarios: {
    enqueue_ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 100,
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 400,
      stages: [
        { target: 300, duration: '8s' },
        { target: 600, duration: '8s' },
        { target: 1200, duration: '8s' },
        { target: 2400, duration: '10s' },
        { target: 4800, duration: '10s' },
      ],
    },
  },
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const body = JSON.stringify({ queue: QUEUE, type: 'noop', payload: { i: __ITER } });
  const res = http.post(`${TARGET}/v1/jobs`, body, {
    headers: { 'Content-Type': 'application/json' },
  });
  check(res, { created: (r) => r.status === 201 });
}
