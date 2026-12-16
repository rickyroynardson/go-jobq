# Learning goals for go-jobq

As we build [go-jobq](project-goals.md), we want to explain how it behaves when workers compete, crash, or retry.

| Topic | What we want to be able to do |
| --- | --- |
| Go and gRPC | Trace a request from protobuf to PostgreSQL and back. Explain where validation, SQL, cancellation, and error handling belong. |
| PostgreSQL concurrency | Reproduce a duplicate claim, then show how an atomic update with `FOR UPDATE SKIP LOCKED` prevents it and why strict FIFO can be lost. |
| Job lifecycle | Define valid state transitions and enforce them with database constraints. Explain when a row lock ends and why a lease is still needed. |
| Failure recovery | Simulate a crash and a slow worker. Show how lease renewal and claim tokens protect ownership, and where duplicate execution is still possible. |
| Delivery guarantees | Design retries and acknowledgments for at-least-once delivery. Demonstrate how an idempotency key prevents a duplicate business effect. |
| Performance | Benchmark dequeue with realistic job counts and inspect `EXPLAIN ANALYZE` before changing indexes or adding a lease reaper. |

For each topic, **predict what will happen, verify it with a test or experiment, and record the trade-off**.

Start with [how dequeue works](dequeue-sql.md) and [why we reclaim expired jobs during dequeue](dequeue.md).
