# Job retention

Cleanup is disabled by default. Set either period to permanently delete jobs in that state after the period elapses. For example, to keep successes for seven days and failures for thirty:

```sh
JOBQD_SUCCEEDED_RETENTION=168h JOBQD_FAILED_RETENTION=720h go run ./cmd/jobqd
```

Apply `just migrate-up` first. Use positive whole-second durations or integer seconds. Leave a setting unset to retain those jobs indefinitely. Use the same policy on every replica that runs cleanup: a shorter period on one replica can delete rows for all of them.

**Deletion releases the idempotency key.** Choose a period longer than the longest expected producer retry window. Retain failures long enough for investigation and [manual retry](dead-letters.md). Deleted jobs cannot be replayed.

PostgreSQL compares `updated_at` with its own clock, so time spent waiting or processing does not count toward retention. Queued and running jobs are excluded, even with expired leases. Cleanup runs immediately at startup and then once a minute. Each statement deletes up to 500 oldest eligible rows per state. A full batch triggers another pass after one second. Queries time out after five seconds.

`FOR UPDATE SKIP LOCKED` lets replicas work concurrently. If a manual retry locks a failed job first, cleanup skips it. If deletion wins, the retry returns `FailedPrecondition`. Nonempty batches log counts by state. PostgreSQL vacuum reclaims deleted row space for reuse.
