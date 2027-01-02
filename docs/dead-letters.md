# Inspect and retry failed jobs

Jobs in `failed` form the dead-letter queue. A final Nack moves a job there immediately. If the last worker crashes, [dequeue cleanup](retries.md) marks it failed after the lease expires.

Failures stay available indefinitely unless [failed-job retention](retention.md) is enabled.

The admin service is disabled by default. With [mutual TLS](security.md), both methods require the admin role. **Plaintext mode has no authentication** and shares the queue listener. For trusted local development, start PostgreSQL, apply migrations, and bind `jobqd` to loopback:

```sh
docker compose -f deploy/docker-compose.yml up -d
just migrate-up
JOBQD_ADMIN_ENABLED=true JOBQD_GRPC_ADDR=127.0.0.1:9090 go run ./cmd/jobqd
```

## Inspect

```sh
grpcurl -plaintext -d '{"queue":"email","pageSize":10}' \
  127.0.0.1:9090 jobq.v1.JobAdminService/ListFailedJobs
```

Omit `queue` to inspect all queues. Results are newest first, with job ID breaking timestamp ties. Page size defaults to 25 and is capped at 100. To continue, copy `nextAfter` into `after` on the next request. Keep the same queue filter. New failures can appear ahead of the cursor; refresh from the first page to see them.

Each entry includes its `failure` reference, queue, type, attempt counts, and up to 1,024 characters of the last worker error. The error can be missing or from a previous attempt if the final worker crashed. Keep secrets out of handler errors. Payloads, keys, and claim tokens are omitted.

## Retry one failure

Check for partial side effects and fix the cause before retrying. Copy the exact `failure` object from the listing, including its timestamp:

```sh
grpcurl -plaintext -d '{
  "failure": {
    "jobId": "6cd4a6fa-8849-493f-9e76-d396e34680e5",
    "failedAt": "2026-12-31T02:47:58.564587Z"
  }
}' 127.0.0.1:9090 jobq.v1.JobAdminService/RetryFailedJob
```

Success returns `{}`. The job is immediately eligible with zero attempts and a cleared last error. Its ID, payload, retry limit, idempotency key, and original enqueue trace context are preserved. There is no separate failure history.

A single conditional update matches the ID, failed state, and failure timestamp. A concurrent retry or stale reference returns `FailedPrecondition`. If the response is lost, refresh the listing before taking further action. Retrying an enqueue with its [idempotency key](producer.md#retrying-an-enqueue) alone never restarts a failed job.
