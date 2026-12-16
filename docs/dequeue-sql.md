# Dequeue SQL notes

[Decision and trade-offs](dequeue.md) · [Go implementation](../internal/repository/job.go)

## How workers claim a job

1. `WITH candidate AS (...)` selects one eligible job ID. `ORDER BY run_at, created_at, id` picks the earliest scheduled job, breaking ties by creation time and then UUID.
2. `FOR UPDATE SKIP LOCKED` locks the selected row. If worker A has locked job 1, worker B can claim job 2 instead of waiting. This favors throughput over strict FIFO.
3. `UPDATE ... FROM candidate` marks the job `running` and sets its lease. `RETURNING` sends the updated row back in the same atomic statement.

A plain `SELECT` followed by `UPDATE` can let two workers select the same ID, even inside separate `READ COMMITTED` transactions. The row lock prevents that race.

## Details worth remembering

| Question | Answer |
| --- | --- |
| Why convert a nil queue list to `[]string{}`? | `cardinality('{}'::text[]) = 0` allows any queue. With SQL `NULL`, the filter evaluates to unknown, and `WHERE` only accepts true. |
| What if nothing is ready? | PostgreSQL successfully updates zero rows. `Scan()` returns `pgx.ErrNoRows`, which becomes an empty gRPC response. |
| Why `lease.Seconds()`? | `make_interval(secs => ...)` expects seconds. A raw Go duration counts nanoseconds. |
| Why partial indexes? | They keep completed jobs out of the queued and running indexes. Combining both indexes with `BitmapOr` can lose ordering and require a sort. |

## A lock is not a lease

The row lock ends at commit. The lease lasts while the worker processes the job. If A claims a job at 10:00 with a 60-second lease, B can reclaim it at 10:01 even if A is still working.

That means duplicate execution is possible. A future heartbeat could renew the lease, and a claim token could prevent stale acknowledgments. Consumers should still use a stable business key, such as `payment_id`, to prevent duplicate side effects.
