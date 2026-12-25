import { createReadStream } from 'node:fs';
import { createInterface } from 'node:readline';

// Turns k6's raw JSON metric stream into 5-second buckets of achieved rate and
// latency, so the report can say "this is the rate where p99 crossed 250 ms"
// instead of only quoting one aggregate for a ramp that spans four rates.
export async function analyzeS1(jsonPath, { bucketMs = 5000, targetP99 = 250 } = {}) {
  const durations = new Map();
  let startMs = null;

  const lines = createInterface({ input: createReadStream(jsonPath), crlfDelay: Infinity });
  for await (const line of lines) {
    if (!line) continue;
    let point;
    try {
      point = JSON.parse(line);
    } catch {
      continue;
    }
    if (point.type !== 'Point') continue;
    const time = Date.parse(point.data.time);
    if (startMs === null) startMs = time;
    if (point.metric !== 'http_req_duration') continue;
    const bucket = Math.floor((time - startMs) / bucketMs);
    const list = durations.get(bucket) ?? [];
    list.push(point.data.value);
    durations.set(bucket, list);
  }

  if (startMs === null) return { buckets: [], max_rate_p99_under_target: null, target_p99_ms: targetP99 };

  const buckets = [];
  for (const [index, list] of [...durations.entries()].sort((a, b) => a[0] - b[0])) {
    const sorted = [...list].sort((a, b) => a - b);
    const at = (p) => sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];
    buckets.push({
      window_start_s: (index * bucketMs) / 1000,
      requests: list.length,
      rate_per_s: Number((list.length / (bucketMs / 1000)).toFixed(1)),
      p50_ms: Number(at(50).toFixed(1)),
      p95_ms: Number(at(95).toFixed(1)),
      p99_ms: Number(at(99).toFixed(1)),
      max_ms: Number(sorted[sorted.length - 1].toFixed(1)),
    });
  }

  // The highest rate whose bucket still held p99 under the target.
  const passing = buckets.filter((bucket) => bucket.p99_ms < targetP99);
  const maxRate = passing.length > 0 ? Math.max(...passing.map((b) => b.rate_per_s)) : null;

  return {
    target_p99_ms: targetP99,
    buckets,
    max_rate_p99_under_target: maxRate,
    total_requests: buckets.reduce((sum, bucket) => sum + bucket.requests, 0),
  };
}
