# OpenTelemetry in jobqd

`jobqd` exports traces, metrics, and `slog` records via OTLP/gRPC when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Local logs still go to stderr. Set `OTEL_SDK_DISABLED=true` to disable export even with an endpoint configured.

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
