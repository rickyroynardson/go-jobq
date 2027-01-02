# Recovery after a crash or a lost database connection

Run `just chaos` with Docker running. The [integration test](../internal/server/chaos_integration_test.go) starts a disposable PostgreSQL database and a loopback gRPC server. It uses three-second leases and waits for PostgreSQL's clock to reach each deadline. It never edits the lease to trigger recovery.

## Worker dies after committing a receipt

1. A child process runs the Go worker SDK, claims the job and inserts a receipt. Its handler waits before returning, so the SDK cannot Ack yet.
2. The parent observes the committed receipt and kills the process. Heartbeats stop. The job stays `running` until a subsequent dequeue finds its lease expired.
3. A second delivery tries the same insert. The receipt table's primary key on `job_id` and `ON CONFLICT DO NOTHING` preserve one receipt. The new owner acknowledges the job.

**Two deliveries, one receipt.** The receipt insert itself is the business effect. For an external payment, use a stable operation ID with the payment provider. A local receipt written separately from a remote charge leaves another crash window. [Producer idempotency](producer.md#retrying-an-enqueue) only deduplicates submissions.

## PostgreSQL disconnects during Ack

The test holds a row lock and sends Ack over gRPC. Once `pg_locks` shows the blocked session, the test terminates that PostgreSQL backend. Ack fails with `Internal` before its update can commit. The server stays up and pgx serves later requests using a healthy connection.

This reproduces a pre-commit failure. A lost response **after** commit has a different outcome: a succeeded job remains complete. A transport error alone cannot tell a worker which outcome occurred.

## What both tests verify

The next claim uses the same job ID, attempt two and a fresh token. Its database timestamp is at or after the previous lease deadline. Ack with the old token returns `FailedPrecondition`; the current owner succeeds. Each job finishes with a cleared claim token and one receipt.

Expected logs include `job claim lost` for stale acknowledgments and a database error for the interrupted Ack. Both cases also run in the regular integration suite; `go test -short ./...` skips them.

## What if the queue server dies instead?

Run `just replicas` to [start two independent jobqd processes](../internal/server/replicas_integration_test.go) with separate connection pools and one disposable PostgreSQL database.

1. Open a [round-robin channel](../examples/README.md#multiple-replicas) and verify that empty polls reach both servers using `grpc.Peer`. Then pin concurrent submissions to each server so both receive the same 16 keys. PostgreSQL's unique index selects one insert per key. Exactly 16 of the 32 calls return an existing job.
2. Claim eight jobs through each server concurrently. Keep all 16 leases active. The test checks that every submitted job was claimed once.
3. Enqueue one more keyed job on A, then kill A. Probe the original round-robin channel until it reaches B. Simulate a lost response by resubmitting the keyed request through that channel. B returns the same ID and can claim and acknowledge that job.
4. Check that B cannot redeliver any live claims. Renew all 16 leases through B using the original tokens, then acknowledge them. PostgreSQL must contain exactly 17 successes with one attempt each and no outstanding leases.
5. Restart A at its original address. Verify the same channel reaches both replicas again.
6. Hold an uncommitted idempotency key in PostgreSQL. Wait until a matching enqueue on A blocks, then send `SIGTERM`. Observe [readiness](health.md) change to `NOT_SERVING` and verify B handles new polls. Roll back the blocking transaction and check that A commits exactly one job and exits before forced shutdown.

The worker holds the token and PostgreSQL stores the lease. Losing a server process leaves those claims valid. A worker that can reach another replica before expiry can keep processing. If it cannot, the [lease recovery rules](dequeue.md) still apply.

The test verifies routing after a disconnect. It does not interrupt an in-flight response or simulate PostgreSQL failover. Use the [benchmark](benchmark.md) to investigate throughput and account for the [connection budget](postgres-performance.md) across replicas.

## Database outage

Run `just outage` with Docker running. This [test](../internal/server/outage_integration_test.go) starts `jobqd`, enqueues a job with one allowed attempt, and disables new logins to its disposable database. A separate control connection terminates the server's existing sessions. Both steps matter: an existing connection could keep serving requests after new logins are blocked.

1. Verify readiness becomes `NOT_SERVING` while liveness stays `SERVING`.
2. Poll the server directly with the worker SDK. Observe three failed polls and the jittered `next_poll_in` delays. Direct routing exercises database errors even while the replica reports unready.
3. Restore database access. The same server regains readiness, and the same worker claims and acknowledges the job on its first attempt.

These polls failed before PostgreSQL could accept a claim. A lost response **after** a claim commits can still consume an attempt. Only startup pings are automatically retried by the server. Workers make fresh polls, and producers can use [idempotency keys](producer.md#retrying-an-enqueue) to resolve uncertain enqueue results.
