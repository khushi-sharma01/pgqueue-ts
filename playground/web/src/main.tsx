import { useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import './style.css';

type State = 'queued' | 'active' | 'completed' | 'dead';
type Snapshot = {
  id: string;
  queue: string;
  jobId: string;
  job: { state: State; attempts: number; locked_by: string | null; remaining_ms: number | null };
  workers: { a: string; b: string };
  canCrash: boolean;
  recovered: boolean;
  recoveryMs: number | null;
  runs: { worker_id: string; started_at: string; finished_at: string | null }[];
  events: { at: string; kind: string; message: string }[];
};

const base = '/v1/demo/sessions';
async function api<T>(path = '', method = 'GET'): Promise<T> {
  const response = await fetch(base + path, {
    method,
    headers: { 'x-pgqueue-demo': '1' },
    cache: 'no-store',
  });
  if (!response.ok) {
    const data = await response.json().catch(() => ({}));
    throw new Error(data.error || `Request failed (${response.status})`);
  }
  return response.status === 204 ? (undefined as T) : response.json();
}

function App() {
  const [id, setId] = useState<string | null>(() => sessionStorage.getItem('pgqueue-demo'));
  const [snap, setSnap] = useState<Snapshot | null>(null);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const [auto, setAuto] = useState(false);
  const active = useRef<string | null>(id);
  const autoFired = useRef(false);
  useEffect(() => {
    if (!id) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      try {
        const value = await api<Snapshot>('/' + id);
        if (!cancelled && active.current === id) {
          setSnap(value);
          setError('');
        }
      } catch (err) {
        if (!cancelled) setError((err as Error).message);
      } finally {
        if (!cancelled) timer = setTimeout(poll, 400);
      }
    }
    void poll();
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [id]);

  async function start(automatic: boolean) {
    setBusy(true);
    setError('');
    setSnap(null);
    setAuto(automatic);
    autoFired.current = false;
    try {
      const value = await api<{ id: string }>('', 'POST');
      active.current = value.id;
      sessionStorage.setItem('pgqueue-demo', value.id);
      setId(value.id);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setBusy(false);
    }
  }

  async function crash() {
    if (!id || busy) return;
    setBusy(true);
    setError('');
    try {
      await api('/' + id + '/crash', 'POST');
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setBusy(false);
    }
  }

  useEffect(() => {
    if (auto && snap?.canCrash && !busy && !autoFired.current) {
      autoFired.current = true;
      void crash();
    }
    // Only fire once when the database confirms a running probe.
  }, [auto, snap?.canCrash, busy]);

  async function reset() {
    setBusy(true);
    setAuto(false);
    setError('');
    try {
      if (id) await api('/' + id, 'DELETE');
    } catch (err) {
      if (!(err as Error).message.includes('expired')) {
        setError((err as Error).message);
        setBusy(false);
        return;
      }
    }
    active.current = null;
    setId(null);
    setSnap(null);
    sessionStorage.removeItem('pgqueue-demo');
    setBusy(false);
  }

  const state = snap?.job.state;
  const remaining = snap?.job.remaining_ms;
  const finished = state === 'completed' || state === 'dead';
  return (
    <main>
      <header>
        <div className="brand">
          <span className="logo">PG</span>
          <div>
            <strong>PGQueue</strong>
            <small>Reliability lab</small>
          </div>
        </div>
        <span className="pill">
          <i /> LOCAL · REAL PROCESSES
        </span>
      </header>
      <section className="hero">
        <div className="eyebrow">FAILURE INJECTION / 01</div>
        <h1>
          Kill a worker.
          <br />
          Watch the job recover.
        </h1>
        <p>
          Explore lease-based recovery in a real PostgreSQL job queue. A dedicated Node.js worker is
          terminated mid-job, then another worker takes over after the lease expires.
        </p>
        <div className="actions">
          {!id ? (
            <>
              <button disabled={busy} onClick={() => void start(true)}>
                Run crash experiment <span>↗</span>
              </button>
              <button className="secondary" disabled={busy} onClick={() => void start(false)}>
                Start manual demo
              </button>
            </>
          ) : (
            <>
              <button
                className="danger"
                disabled={busy || !snap?.canCrash}
                onClick={() => void crash()}
              >
                Crash worker A
              </button>
              <button className="secondary" disabled={busy} onClick={() => void reset()}>
                Reset session
              </button>
            </>
          )}
        </div>
        {error && (
          <p className="error" role="alert">
            {error}
          </p>
        )}
      </section>
      <section className="stats" aria-label="Job states">
        {(['queued', 'active', 'completed', 'dead'] as State[]).map((s) => (
          <article key={s} className={'stat ' + (state === s ? 'selected' : '')}>
            <span>{s}</span>
            <b>{state === s ? 1 : 0}</b>
          </article>
        ))}
      </section>
      <div className="layout">
        <section className="panel">
          <div className="heading">
            <div>
              <h2>System topology</h2>
              <p>Live status from PostgreSQL and worker processes</p>
            </div>
            <span className="tag">{id ? 'SESSION ACTIVE' : 'STANDBY'}</span>
          </div>
          <div className="db">
            <span className="symbol">▤</span>
            <div>
              <strong>PostgreSQL</strong>
              <small>Job state · leases · run history</small>
            </div>
            <span className={'status ' + (state ?? '')}>{state ?? 'idle'}</span>
          </div>
          <div className="connector">
            <span />
            <span />
          </div>
          <div className="workers">
            {(['a', 'b'] as const).map((w) => (
              <article
                className={'worker ' + (snap?.workers[w] === 'crashed' ? 'crashed' : '')}
                key={w}
              >
                <div className="worker-top">
                  <span className="symbol">▣</span>
                  <span className={'status ' + (snap?.workers[w] ?? '')}>
                    {snap?.workers[w] ?? 'not-started'}
                  </span>
                </div>
                <h3>Worker {w.toUpperCase()}</h3>
                <small>{w === 'a' ? 'Initial claim' : 'Recovery worker'}</small>
                <p>{snap?.runs[w === 'a' ? 0 : 1]?.worker_id ?? 'No process claim yet'}</p>
              </article>
            ))}
          </div>
          <div className="lease">
            <div>
              <span className="muted">Current lease</span>
              <b>{remaining == null ? '—' : (remaining / 1000).toFixed(1) + 's'}</b>
            </div>
            <div>
              <span className="muted">Attempts</span>
              <b>{snap?.job.attempts ?? 0} / 3</b>
            </div>
            <div className="track">
              <span
                style={{ width: `${remaining == null ? 0 : Math.min(100, remaining / 60)}%` }}
              />
            </div>
          </div>
          <div className="result">
            {snap?.recovered ? (
              <>
                <strong>✓ Recovery verified</strong>
                <p>
                  Worker B completed the same job after {((snap.recoveryMs ?? 0) / 1000).toFixed(1)}
                  s to reclaim. The first run remains unfinished.
                </p>
              </>
            ) : finished ? (
              <>
                <strong>Experiment finished</strong>
                <p>
                  {state === 'completed'
                    ? 'Job completed; reset to run another crash experiment.'
                    : 'Job moved to dead state.'}
                </p>
              </>
            ) : (
              <>
                <strong>{id ? 'Experiment running' : 'Ready to begin'}</strong>
                <p>
                  {id
                    ? 'Job state, lease countdown and attempts are read from PostgreSQL.'
                    : 'Start an automatic experiment or manually crash Worker A while it runs.'}
                </p>
              </>
            )}
          </div>
          {snap && <p className="jobid">Job ID: {snap.jobId}</p>}
        </section>
        <section className="panel timeline">
          <div className="heading">
            <div>
              <h2>Event timeline</h2>
              <p>Observed events, not animated placeholders</p>
            </div>
            <span className="tag">{snap?.events.length ?? 0} EVENTS</span>
          </div>
          {snap?.events.length ? (
            <ol>
              {snap.events.map((event, i) => (
                <li key={event.kind + i}>
                  <span className={'dot ' + event.kind} />
                  <div>
                    <time>{new Date(event.at).toLocaleTimeString()}</time>
                    <p>{event.message}</p>
                  </div>
                </li>
              ))}
            </ol>
          ) : (
            <div className="empty">
              <span>◌</span>
              <p>Waiting for an experiment</p>
            </div>
          )}
          <div className="note">
            <strong>At-least-once delivery</strong>
            <p>
              A recovered job can run again. Lease fencing protects queue state; handlers must make
              external side effects idempotent.
            </p>
          </div>
        </section>
      </div>
      <footer>
        <span>TypeScript · Fastify · PostgreSQL · React</span>
        <a href="https://github.com/khushi-sharma01/pgqueue-ts" target="_blank" rel="noreferrer">
          Source on GitHub ↗
        </a>
      </footer>
    </main>
  );
}
createRoot(document.getElementById('root')!).render(<App />);
