# OpenTelemetry in jobqd

`jobqd` exports traces, metrics, and `slog` records via OTLP/gRPC when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Local logs still go to stderr. Set `OTEL_SDK_DISABLED=true` to disable export even with an endpoint configured.

## Local Prometheus, Tempo, Loki and Grafana

From the repository root, start the stack and apply migrations once PostgreSQL is ready:

```sh
docker compose -f deploy/docker-compose.yml --profile observability up -d
just migrate-up
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
OTEL_METRIC_EXPORT_INTERVAL=10000 \
go run ./cmd/jobqd
```

Open [Job queue overview](http://127.0.0.1:3000/d/jobq-overview/job-queue-overview) in Grafana. The local setup allows anonymous viewing on loopback. Use [Prometheus](http://127.0.0.1:9091) for ad hoc queries. Grafana loads its data sources and dashboards from `deploy/observability/grafana/` on startup.

See [queue alerts](alerts.md) for thresholds, troubleshooting and rule tests. With telemetry enabled, `jobqd.ready` exports the cached gRPC readiness decision as `1` or `0` without another database query.

If the monitoring stack was already running before adding Tempo or Loki, run `docker compose -f deploy/docker-compose.yml --profile observability restart --no-deps otel-collector grafana` after `up -d` to reload the mounted configuration.

Run the [examples](../examples/README.md) in separate terminals. Submit several batches about 15 seconds apart. Rates and percentiles use five-minute windows and need at least two samples. A single batch may finish before the first scrape. Failure series appear only after a failure occurs.

Prometheus scrapes the Collector every five seconds. The Collector also prints all signals to its debug log. Each `jobqd` has a unique `service.instance.id` by default. The dashboard sums per-instance rates and selects the freshest queue snapshot under 90 seconds old, assuming all replicas share one database. If overriding `service.instance.id` in `OTEL_RESOURCE_ATTRIBUTES`, keep it unique per replica.

Stop monitoring services while leaving PostgreSQL running:

```sh
docker compose -f deploy/docker-compose.yml --profile observability stop grafana prometheus otel-collector tempo loki
```

## Job lifecycle logs

`JOBQD_LOG_LEVEL` controls stderr and OTLP logs (default `info`). To see routine events locally, start `JOBQD_LOG_LEVEL=debug OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 go run ./cmd/jobqd` and run the [examples](../examples/README.md).

Open [Job logs](http://127.0.0.1:3000/d/jobq-logs/job-queue-logs). Paste the reminder's ID or its first few characters into **Job ID prefix**. At debug level, expect five records: enqueue, claim, retry, claim, acknowledgment. Expand a record for **Follow job** or **View spans**. On the trace dashboard, **Logs for selected trace** returns to the logs for that RPC. A sampled-out trace may have logs without a stored waterfall.

Loki indexes service and environment. IDs are structured metadata, so filter them after the stream selector in LogQL:

```logql
{service_name="jobqd"} | job_id="your-job-id"
```

| Level | Events |
| --- | --- |
| DEBUG | Enqueued, deduplicated, claimed, acknowledged |
| INFO | Shutdown includes cumulative [connection pool waits](postgres-performance.md) |
| WARN | Retry scheduled with `next_run_at`, or lost claim with `operation` |
| ERROR | Final Nack, unexpected repository or encoding failure |

Successful heartbeats and empty polls are silent. The final Nack log covers explicit worker failures; expired final attempts cleaned up in bulk during dequeue have no per-job log. Payloads, claim tokens, and worker error messages are excluded. Use non-sensitive queue and job type names.

## Try the debug exporter

With a [migrated PostgreSQL database](../examples/README.md) available, start the Collector from the repository root:

```sh
docker compose -f deploy/docker-compose.yml --profile observability up -d otel-collector
docker compose -f deploy/docker-compose.yml --profile observability logs -f otel-collector
```

In another terminal, start the server:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
OTEL_METRIC_EXPORT_INTERVAL=10000 \
go run ./cmd/jobqd
```

Look for the `jobqd.startup` span, the `jobqd.starts` counter, and the `jobqd: listening` log. The log and span share a trace ID. `OTEL_METRIC_EXPORT_INTERVAL` is in milliseconds; the SDK default is 60 seconds. Ctrl+C flushes pending telemetry after the server stops.

`OTEL_SERVICE_NAME` defaults to `jobqd`. The `deployment.environment.name` attribute comes from `APP_ENV`. The Collector prints detailed telemetry to its container logs for local debugging. Keep sensitive data out of telemetry and use TLS for remote endpoints.

Starting the Collector also starts Tempo and Loki. It forwards traces to `tempo:4317` and logs to `http://loki:3100/otlp` on the Compose network. Neither backend publishes a host port. Their volumes (`tempo_data`, `loki_data`) survive container restarts. This local Loki configuration has no automatic retention limit.

## Job metrics

Run the [examples](../examples/README.md) once on an idle server. After the reminder succeeds, expect three new enqueues, four claims, one retry, and three successes. Check the Collector after the next metric export. Instruments may be absent until their first measurement.

| Counter | Counts |
| --- | --- |
| `jobq.jobs.enqueued` | Newly created jobs, including scheduled jobs |
| `jobq.jobs.deduplicated` | Enqueue requests that returned an existing job |
| `jobq.jobs.claimed` | Attempts, including retries and crash recovery |
| `jobq.jobs.succeeded` | Successful Acks |
| `jobq.jobs.retried` | Retries scheduled by Nack |
| `jobq.jobs.failed` | Final Nacks and expired final attempts when cleaned up by dequeue |
| `jobq.heartbeats` | Successful lease renewals |
| `jobq.claims.lost` | Rejected ownership operations, grouped by `operation` (`ack`, `nack`, `heartbeat`) |

`jobq.queue.wait.duration` is a histogram in seconds. PostgreSQL measures each claim from the latest of creation, scheduled run time, and previous lease expiry. This excludes intentional delays and time owned by another worker.

Counters track transitions observed by each server process. They reset on restart and can miss a committed transition if the database response is lost. Use PostgreSQL for current queue depth. Job IDs, queue names, and job types are excluded from metric labels to bound the number of time series.

## Queue gauges

With telemetry enabled, each `jobqd` reads all queues in one PostgreSQL query at startup and every 15 seconds. The query has a five-second timeout. OpenTelemetry reads the cached snapshot independently of the refresh interval.

| Gauge | Value at refresh |
| --- | --- |
| `jobq.queue.depth` | All queued jobs, including scheduled jobs |
| `jobq.queue.ready` | Due jobs and expired leases with attempts remaining |
| `jobq.queue.scheduled` | Queued jobs with a future run time |
| `jobq.queue.running` | Jobs with active leases |
| `jobq.queue.expired` | All expired leases awaiting recovery or cleanup |
| `jobq.queue.failed` | Jobs currently in the failed state |
| `jobq.queue.oldest_ready.age` | Seconds since the oldest ready attempt became eligible, or zero if none |
| `jobq.queue.snapshot.age` | Seconds since the last successful refresh, measured at export |

These counts overlap. A reclaimable job contributes to both `expired` and `ready`. A final expired attempt contributes only to `expired` until dequeue marks it failed.

No gauges appear before the first successful query. Later failures preserve the previous snapshot, including the sampled oldest age. Check `snapshot.age` for stale data. Each replica runs its own aggregate query, so monitor query cost as the table grows.

To try this locally, run the example producer with the worker stopped. After the scheduled reminder becomes eligible, the next snapshot should show three more ready jobs. Start the worker and watch the count fall after the next refresh and export.

## Trace a job across retries

With the observability stack running and migrations applied, run these commands in separate terminals:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 go run ./cmd/jobqd
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 go run ./examples/worker
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 go run ./examples/producer
```

In [Grafana traces](http://127.0.0.1:3000/d/jobq-traces/job-queue-traces), inspect a `jobq.process` span. Match `jobq.job.id` to the reminder ID printed by the producer. Its two attempts have independent trace IDs and link to the same Enqueue server span. Use the linked trace ID in the dashboard's **Trace ID** field to inspect `jobq.publish` → gRPC Enqueue → PostgreSQL.

Each attempt contains `jobq.handle`, any heartbeat calls, and Ack or Nack. A handler error marks the attempt failed even when Nack succeeds. Dequeue runs before processing and stays in its own polling trace.

`jobqd` stores only the Enqueue span's W3C `traceparent` in `jobs.enqueue_traceparent`. Retries and lease recovery leave it unchanged. Baggage and `tracestate` are excluded. A missing or invalid value produces an unlinked attempt. Sampling is independent: a link can point to an unsampled or expired trace.

### Using the SDKs in another application

The caller owns the tracer provider, propagator, connection, and shutdown. Configure an OpenTelemetry tracer provider and W3C propagation, and instrument the caller's gRPC connection:

```go
otel.SetTextMapPropagator(propagation.TraceContext{})
conn, err := grpc.NewClient(addr,
    grpc.WithTransportCredentials(creds),
    grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
)
```

Pass the request context to `Enqueue` and use the handler context for downstream work. Without client instrumentation, RPCs can start independent traces. See the [example setup](../examples/internal/tracing/tracing.go).

## Follow a request into PostgreSQL

Run `go run ./examples/producer` against a development `jobqd` with telemetry enabled. Open [RPC traces](http://127.0.0.1:3000/d/jobq-traces/job-queue-traces) from the overview. Allow about a minute for batching and indexing. Select the trace ID of an `Enqueue` row, or paste the ID into **Trace ID** and press Enter. The waterfall should show `pool.acquire` and `INSERT` beneath the RPC.

The table searches up to 100 matching traces in the selected time range. Each RPC starts a separate trace unless a client supplies trace context. The job ID and trace ID are distinct; an enqueue and a later worker claim are separate traces.

`otelgrpc` measures server RPC duration and status. `otelpgx` measures pool acquisition and database calls from the client's perspective, including network time. A slow acquisition suggests pool contention. A slow query span warrants checking PostgreSQL. Queries starting with a CTE appear as `WITH`; use the parent RPC to distinguish Dequeue from Heartbeat.

Database spans omit SQL, parameters, connection details, and exception messages that could echo job data. This also suppresses their error status. Check the RPC status, database error metrics, and server logs for failures.

Empty polls generate traces too. For busy deployments, `OTEL_TRACES_SAMPLER=parentbased_traceidratio` with `OTEL_TRACES_SAMPLER_ARG=0.1` samples about 10% of root traces while preserving upstream sampling decisions. Metrics still cover all requests.
