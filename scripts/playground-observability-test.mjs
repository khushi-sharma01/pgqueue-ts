// Against a fresh, disposable observability compose stack.
import assert from 'node:assert/strict';
const api = 'http://127.0.0.1:5173/v1/demo/sessions';
const prom = 'http://127.0.0.1:9090/api/v1/query';
const grafana = 'http://127.0.0.1:3002';
const auth = { Authorization: 'Basic YWRtaW46cGdxdWV1ZS1sb2NhbA==' };
const headers = { 'x-pgqueue-demo': '1' };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, description, timeout = 60000) {
  const deadline = Date.now() + timeout;
  let last;
  while (Date.now() < deadline) {
    try {
      const result = await fn();
      if (result) return result;
    } catch (err) {
      last = err;
    }
    await sleep(250);
  }
  throw new Error('Timed out: ' + description, { cause: last });
}
async function json(url, opts) {
  const res = await fetch(url, opts);
  assert(res.ok, `${url}: ${res.status}`);
  return res.json();
}
async function query(expr, endpoint = prom, opts) {
  const body = await json(endpoint + '?query=' + encodeURIComponent(expr), opts);
  assert.equal(body.status, 'success');
  return Number(body.data.result[0]?.value[1]);
}
const prefix = 'pgqueue_playground_';
await waitFor(async () => (await query('up{job="playground"}')) === 1, 'Playground scrape');
await waitFor(async () => (await query(prefix + 'experiments_total')) === 0, 'initial metrics');
await waitFor(async () => {
  const dashboard = await json(grafana + '/api/dashboards/uid/pgqueue-playground', {
    headers: auth,
  });
  return dashboard.dashboard.panels.length >= 10;
}, 'Grafana dashboard provisioning');
await waitFor(async () => (await fetch('http://127.0.0.1:5173')).ok, 'React web');
const { id } = await json(api, { method: 'POST', headers });
const url = api + '/' + id;
try {
  await waitFor(async () => (await json(url)).canCrash, 'first attempt', 10000);
  await json(url + '/crash', { method: 'POST', headers });
  await waitFor(async () => (await json(url)).recovered, 'verified recovery', 35000);
  for (const name of ['experiments', 'worker_crashes', 'leases_reaped', 'recoveries']) {
    await waitFor(async () => (await query(prefix + name + '_total')) === 1, name);
  }
  assert.equal(await query(prefix + 'attempts'), 2);
  assert((await query(prefix + 'last_recovery_seconds')) > 0);
  const proxy = grafana + '/api/datasources/proxy/uid/pgqueue-prometheus/api/v1/query';
  assert.equal(await query(prefix + 'recoveries_total', proxy, { headers: auth }), 1);
  console.log(
    'Real crash, reaping, successful recovery, Prometheus scrape and Grafana datasource verified.',
  );
} finally {
  const res = await fetch(url, { method: 'DELETE', headers });
  assert.equal(res.status, 204);
}
await waitFor(async () => (await query(prefix + 'session_active')) === 0, 'reset');
assert.equal(await query(prefix + 'recoveries_total'), 1);
