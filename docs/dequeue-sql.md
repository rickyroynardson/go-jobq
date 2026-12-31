# Dequeue SQL notes

[Decision and trade-offs](dequeue.md) · [Go implementation](../internal/repository/job.go)

## How workers claim a job

1. `candidate` selects one eligible job ID. `ORDER BY run_at, created_at, id` picks the earliest scheduled job, breaking ties by creation time and then UUID. An expired claim competes using its original `run_at`.
2. `FOR UPDATE SKIP LOCKED` locks the selected row. If worker A has locked job 1, worker B can claim job 2 instead of waiting. This favors throughput over strict FIFO.
3. `UPDATE ... FROM candidate` marks the job `running`, increments attempts, and assigns a new token and lease. `RETURNING` sends the updated row back in the same atomic statement.

The same statement also locks and fails up to 100 expired final attempts in the requested queues. The two updates target disjoint sets: cleanup requires `attempts = max_attempts`, while a claim requires `attempts < max_attempts`.

A plain `SELECT` followed by `UPDATE` can let two workers select the same ID, even inside separate `READ COMMITTED` transactions. The row lock prevents that race.

## Details worth remembering

| Question | Answer |
| --- | --- |
| Why convert a nil queue list to `[]string{}`? | `cardinality('{}'::text[]) = 0` allows any queue. With SQL `NULL`, the filter evaluates to unknown, and `WHERE` only accepts true. |
| What if nothing is ready? | The cleanup count is left joined to the claim, so the query still returns one row. A null job ID means the server records any cleanup and returns an empty gRPC response. |
| Why `lease.Seconds()`? | `make_interval(secs => ...)` expects seconds. A raw Go duration counts nanoseconds. |
| Why partial indexes? | They keep terminal jobs out of the claim path. The [plan comparison](benchmark.md#dequeue-plans) shows how index order affects `LIMIT 1`. |

## A lock is not a lease

The row lock ends at commit. The lease lasts while the worker processes the job. If A claims a job at 10:00 with a 60-second lease, B can reclaim it at 10:01 even if A is still working.

The [worker SDK](worker.md) renews leases with heartbeats. Ack, Nack and Heartbeat require the current token and a live lease. A stale worker can still have performed a business operation before losing its claim. Use a stable business key, such as `payment_id`, to prevent duplicate side effects.
