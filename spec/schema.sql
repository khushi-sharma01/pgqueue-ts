CREATE TABLE jobs (
  id              uuid PRIMARY KEY,
  queue           text NOT NULL,
  type            text NOT NULL,
  payload         jsonb NOT NULL,
  state           text NOT NULL CHECK (state IN ('queued','active','completed','dead')),
  priority        int NOT NULL DEFAULT 0,
  attempts        int NOT NULL DEFAULT 0,
  max_attempts    int NOT NULL DEFAULT 5,
  run_at          timestamptz NOT NULL DEFAULT now(),
  locked_by       text,
  lease_token     uuid,
  locked_until    timestamptz,
  idempotency_key text,
  last_error      text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  finished_at     timestamptz
);

CREATE UNIQUE INDEX jobs_idem_idx ON jobs (queue, idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX jobs_claim_idx ON jobs (queue, priority DESC, run_at)
  WHERE state = 'queued';

CREATE INDEX jobs_lease_idx ON jobs (locked_until)
  WHERE state = 'active';

CREATE TABLE job_runs (
  id          bigserial PRIMARY KEY,
  job_id      uuid NOT NULL,
  worker_id   text NOT NULL,
  started_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
  finished_at timestamptz
);
CREATE INDEX job_runs_job_idx ON job_runs (job_id);

-- A wake-up hint, not durable delivery. Trigger fires in the enqueue/requeue
-- transaction; PostgreSQL delivers notifications only once it commits.
CREATE OR REPLACE FUNCTION pgqueue_notify_ready() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.state = 'queued' AND NEW.run_at <= clock_timestamp() THEN
    IF TG_OP = 'INSERT' THEN
      PERFORM pg_notify('pgqueue_jobs', CASE WHEN octet_length(NEW.queue) < 8000 THEN NEW.queue ELSE '' END);
    ELSIF OLD.state IS DISTINCT FROM NEW.state OR OLD.run_at IS DISTINCT FROM NEW.run_at THEN
      PERFORM pg_notify('pgqueue_jobs', CASE WHEN octet_length(NEW.queue) < 8000 THEN NEW.queue ELSE '' END);
    END IF;
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS pgqueue_notify_ready_trigger ON jobs;
CREATE TRIGGER pgqueue_notify_ready_trigger AFTER INSERT OR UPDATE OF state, run_at ON jobs
FOR EACH ROW EXECUTE FUNCTION pgqueue_notify_ready();
