# 002 Claiming with SKIP LOCKED and a lease

**Context.** Many workers pull from one table. A claim has to be atomic, cheap, and
recoverable when the worker holding a job dies.

**Decision.** One statement per batch claims rows with `FOR UPDATE SKIP LOCKED`, sets
`state = 'active'`, a `locked_by` worker id and `locked_until = now() + lease`. The
claim loop heartbeats every `lease / 3`. Ack, fail and heartbeat are fenced on
`state = 'active' AND locked_by = $worker`. A reaper requeues expired leases, or marks
them `dead` when the attempts are gone.

**Trade-off.** At-least-once delivery: a worker that dies between doing the work and
acking causes a re-run, so handlers must be idempotent. A lease shorter than the job's
runtime would cause double processing, so the lease has to be generous relative to the
slowest handler, and long leases mean slower recovery. 30 s lease, 10 s heartbeat, 5 s
reaper scan is the compromise; the crash test pins recovery at roughly one lease.

**Alternatives.** Advisory locks tie up a connection per job and do not survive a
restart. Redis with Lua would be faster but moves the source of truth out of Postgres
and adds a second failure domain for a queue whose whole point is one durable table.
