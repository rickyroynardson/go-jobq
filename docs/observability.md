# OpenTelemetry in jobqd

`jobqd` exports traces, metrics, and `slog` records via OTLP/gRPC when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Local logs still go to stderr. Set `OTEL_SDK_DISABLED=true` to disable export even with an endpoint configured.

## Job lifecycle logs

`JOBQD_LOG_LEVEL` controls stderr and OTLP logs (default `info`). To see routine events locally, start `JOBQD_LOG_LEVEL=debug APP_ENV=development go run ./cmd/jobqd` and run the [examples](../examples/README.md). Follow one `job_id` across RPCs. Each exported record also carries the trace and span IDs of its own RPC.

| Level | Events |
| --- | --- |
| DEBUG | Enqueued, claimed, acknowledged |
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

Stop just the Collector with `docker compose -f deploy/docker-compose.yml --profile observability stop otel-collector`.

## Job metrics

Run the [examples](../examples/README.md) once on an idle server. After the reminder succeeds, expect three new enqueues, four claims, one retry, and three successes. Check the Collector after the next metric export. Instruments may be absent until their first measurement.

| Counter | Counts |
| --- | --- |
| `jobq.jobs.enqueued` | Accepted jobs, including scheduled jobs |
| `jobq.jobs.claimed` | Attempts, including retries and crash recovery |
| `jobq.jobs.succeeded` | Successful Acks |
| `jobq.jobs.retried` | Retries scheduled by Nack |
| `jobq.jobs.failed` | Final Nacks and expired final attempts when cleaned up by dequeue |
| `jobq.heartbeats` | Successful lease renewals |
| `jobq.claims.lost` | Rejected ownership operations, grouped by `operation` (`ack`, `nack`, `heartbeat`) |

`jobq.queue.wait.duration` is a histogram in seconds. PostgreSQL measures each claim from the latest of creation, scheduled run time, and previous lease expiry. This excludes intentional delays and time owned by another worker.

Counters track transitions observed by each server process. They reset on restart and can miss a committed transition if the database response is lost. Use PostgreSQL for current queue depth. Job IDs, queue names, and job types are excluded from metric labels to bound the number of time series.

## Follow a request into PostgreSQL

Restart `jobqd` with telemetry enabled and run `go run ./examples/producer` against a development database. In the Collector output, find `jobq.v1.JobQueueService/Enqueue` and an `INSERT` span with the same trace ID. The query's parent ID matches the RPC's span ID.

`otelgrpc` measures server RPC duration and status. `otelpgx` measures pool acquisition and database calls from the client's perspective, including network time. A slow acquisition suggests pool contention. A slow query span warrants checking PostgreSQL. Queries starting with a CTE appear as `WITH`; use the parent RPC to distinguish Dequeue from Heartbeat.

Database spans omit SQL, parameters, connection details, and exception messages that could echo job data. This also suppresses their error status. Check the RPC status, database error metrics, and server logs for failures.

Empty polls generate traces too. For busy deployments, `OTEL_TRACES_SAMPLER=parentbased_traceidratio` with `OTEL_TRACES_SAMPLER_ARG=0.1` samples about 10% of root traces while preserving upstream sampling decisions. Metrics still cover all requests.
