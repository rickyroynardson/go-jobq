# Health checks and graceful shutdown

`jobqd` exposes `grpc.health.v1.Health` on its existing gRPC listener. Use `Check` for a snapshot and `Watch` for changes. With [mutual TLS](security.md), probes need a trusted client certificate. For local plaintext development:

```sh
grpcurl -plaintext -d '{"service":"liveness"}' localhost:9090 grpc.health.v1.Health/Check
grpcurl -plaintext -d '{"service":"readiness"}' localhost:9090 grpc.health.v1.Health/Watch
```

| Service name | What `SERVING` means |
| --- | --- |
| `liveness` | The process is responding and has not started shutdown. |
| `readiness`, empty string, `jobq.v1.JobQueueService` | The last PostgreSQL pool ping succeeded and the process is accepting work. |
| `jobq.v1.JobAdminService` | Same readiness check, registered only when admin RPCs are enabled. |

Startup requires a successful database ping. Before opening the listener, `jobqd` allows 30 seconds for transient connection failures, including PostgreSQL recovery or exhausted connection slots. Each ping has a five-second deadline. Retry delays start at 250–500 ms, double and cap at five seconds. Random delays spread out reconnects across replicas. Invalid credentials and missing databases fail immediately. Set a startup probe budget that allows for this wait.

After startup, one probe per replica runs every five seconds with a two-second timeout. All clients share the result. A failed ping marks readiness `NOT_SERVING` until the next success. Liveness stays healthy during database outages so a shared outage needn't trigger a restart of every replica.

pgxpool opens replacement connections as needed. New connections default to a five-second connect timeout unless `DATABASE_URL` supplies `connect_timeout`. The startup retry budget only covers probing; the server keeps checking [runtime recovery](chaos.md#database-outage) for as long as it runs.

A slow pool checkout can also fail the probe. Check [pool waits](postgres-performance.md) when investigating readiness changes. A successful ping doesn't verify schema migrations or guarantee that a write will succeed.

## Routing and shutdown

[`client.NewConn`](../examples/README.md#multiple-replicas) watches `jobq.v1.JobQueueService` on each replica. Round-robin routing excludes unhealthy replicas and resumes when they recover. A direct client without health checking can still call an unready server. If all replicas are unavailable, calls may return `Unavailable`. Keep deadlines and use [idempotency keys](producer.md#retrying-an-enqueue) for ambiguous enqueue results.

On `SIGTERM` or Ctrl+C, `jobqd` publishes `NOT_SERVING`, ends health watches and starts gRPC graceful shutdown. Existing RPCs can finish. After `JOBQD_SHUTDOWN_TIMEOUT` (default `10s`), gRPC forcibly stops remaining calls. Allow additional time for cleanup and telemetry export when setting an orchestrator's termination grace period.

The server drains RPCs. Worker handlers can outlive the server because PostgreSQL holds their leases. They must reach another replica before lease expiry to renew or settle. See [the replica experiment](chaos.md#what-if-the-queue-server-dies-instead).
