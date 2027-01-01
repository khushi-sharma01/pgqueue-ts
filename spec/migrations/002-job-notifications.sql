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
