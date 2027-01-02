# Project goals for go-jobq

We're building a persistent job queue for background work. An application can schedule a job, such as sending a welcome email, and return to the caller without waiting for a worker to finish it.

## What the queue should do

- Store immediate and scheduled jobs so they survive service restarts.
- Let multiple workers pull from named queues without claiming the same job during an active lease.
- Recover work after a worker crashes and let workers acknowledge successful completion.
- Keep [active claims valid across server replicas](chaos.md#what-if-the-queue-server-dies-instead) sharing PostgreSQL.
- Route work to [ready replicas and drain in-flight RPCs](health.md) during shutdown.
- Authenticate clients and limit queue operations by role with optional [mutual TLS](security.md).
- Inspect and manually retry [dead-letter jobs](dead-letters.md) through the optional admin service.
- Bound storage with optional [retention periods](retention.md) for succeeded and failed jobs.

## Why this approach

- **Go and gRPC:** Go's contexts let us carry cancellation from a request to the database. Protobuf gives producers and workers a shared API without exposing the database schema.
- **PostgreSQL:** One database stores jobs and coordinates claims. `FOR UPDATE SKIP LOCKED` lets workers take the next available job instead of waiting for a locked row. We trade strict FIFO ordering for concurrency.
- **Leases:** Workers can process jobs without holding a database transaction open. [Dequeue reclaims expired jobs](dequeue.md), so we don't need a background sweep.

**Current scope:** `Enqueue`, `Dequeue` with [claim ownership](claim-ownership.md), [Heartbeat](claim-ownership.md#heartbeat), [Ack](acknowledgment.md), and [Nack with retries](retries.md). Workers must handle duplicate attempts safely.

The [Go producer SDK](producer.md) submits immediate or scheduled jobs with optional [idempotency keys](producer.md#retrying-an-enqueue). The [Go worker SDK](worker.md) handles polling, heartbeats, acknowledgments, and graceful shutdown.

See also: [Run the examples](../examples/README.md) · [OpenTelemetry](observability.md) · [Alerts](alerts.md) · [Queue benchmark](benchmark.md) · [Learning goals](learning-goals.md).
