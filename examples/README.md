# Run the job queue locally

From the repository root, use three terminals. You'll need Go, Docker Compose, `just`, and Goose. These examples use plaintext gRPC and simulate work without contacting external services.

**1. Start PostgreSQL and jobqd** with the local defaults:

```sh
docker compose -f deploy/docker-compose.yml up -d
just migrate-up
go run ./cmd/jobqd
```

Wait for PostgreSQL to accept connections before running migrations. If you use a custom `DATABASE_URL`, export it in this terminal so both Goose and jobqd see it.

**2. Start the [worker](worker/main.go):**

```sh
go run ./examples/worker
```

**3. Submit jobs with the [producer](producer/main.go):**

```sh
go run ./examples/producer
```

Match IDs in the producer and worker logs. The producer exits after submitting three jobs to `demo`:

| Type | What to look for |
| --- | --- |
| `welcome` | The worker reads `user_id` from the payload and succeeds immediately. |
| `report` | Five seconds of work finish in one attempt because the SDK renews the three-second lease. |
| `reminder` | Scheduled two seconds ahead. The first attempt deliberately fails; the same ID returns on attempt two after a five-second backoff. |

Both examples accept `-addr host:port` (default `localhost:9090`). Use a dedicated development queue server: the worker processes any jobs on `demo`. Each producer run creates three new jobs.

For [linked traces in Grafana](../docs/observability.md#trace-a-job-across-retries), start the observability profile and export `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317` in **all three terminals** before starting the commands. The example clients read the process environment directly.

Press Ctrl+C in the worker terminal to drain active jobs, then stop `jobqd`. If you started PostgreSQL for this demo, run `docker compose -f deploy/docker-compose.yml down` to stop it and retain its volume.
