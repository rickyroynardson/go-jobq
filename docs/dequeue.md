# Dequeue: reclaim expired jobs in the same query

**Decision:** Keep lease recovery in [`Dequeue`](../internal/repository/job.go). While [attempts remain](retries.md), a worker can claim either a queued job whose `run_at` has arrived or a running job whose lease has expired.

**Why:** The next worker can reclaim an abandoned job without waiting for a periodic sweep. We also avoid running and coordinating a background task across server replicas.

**When to revisit:** An [ordered index](benchmark.md#dequeue-plans) lets PostgreSQL find a ready job without sorting the backlog. Active leases can still force it to skip many rows. Measure workloads with long-running jobs and frequent lease expirations before introducing a separate lease reaper.

See [Dequeue SQL notes](dequeue-sql.md) for how the query works.
