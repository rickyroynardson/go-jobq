# Postgres connection url used by goose. Override with e.g. `just pg-url=... migrate-up`
pg_url := env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable")
migrations_dir := "migrations"

default:
    @just --list

# Issue seven-day demo certificates in a new .jobq-certs directory (OpenSSL 3)
demo-certs:
    bash examples/mtls.sh

# Create a new migration: just migrate-create add_jobs_table
[group('goose')]
migrate-create name:
    goose -dir {{ migrations_dir }} create {{ name }} sql

# Apply all pending migrations
[group('goose')]
migrate-up:
    goose -dir {{ migrations_dir }} postgres "{{ pg_url }}" up

# Apply migrations one at a time
[group('goose')]
migrate-up-by-one:
    goose -dir {{ migrations_dir }} postgres "{{ pg_url }}" up-by-one

# Rollback the last migration
[group('goose')]
migrate-down:
    goose -dir {{ migrations_dir }} postgres "{{ pg_url }}" down

# Rollback all migrations
[group('goose')]
migrate-reset:
    goose -dir {{ migrations_dir }} postgres "{{ pg_url }}" reset

# Re-run the last migration (down then up)
[group('goose')]
migrate-redo:
    goose -dir {{ migrations_dir }} postgres "{{ pg_url }}" redo

# Show migration status
[group('goose')]
migrate-status:
    goose -dir {{ migrations_dir }} postgres "{{ pg_url }}" status

# Show goose version
[group('goose')]
migrate-version:
    goose -dir {{ migrations_dir }} postgres "{{ pg_url }}" version

# Regenerate Go code from protobuf definitions into proto/gen/
[group('proto')]
proto-gen:
    buf generate

# Lint the protobuf definitions
[group('proto')]
proto-lint:
    buf lint

# Format the protobuf definitions in place
[group('proto')]
proto-fmt:
    buf format -w

# Check the protobuf definitions for breaking changes against main
[group('proto')]
proto-breaking:
    buf breaking --against '.git#branch=main'

# Run isolated k6 enqueue and drain phases against disposable PostgreSQL
benchmark jobs="10000" vus="8":
    bash benchmarks/run.sh {{quote(jobs)}} {{quote(vus)}}

# Run EXPLAIN ANALYZE in disposable PostgreSQL
explain-dequeue:
    JOBQ_EXPLAIN=1 go test -v -count=1 -run '^TestDequeuePlan$' ./internal/server

# Kill a worker and disconnect a blocked Ack in disposable PostgreSQL
chaos:
    go test -race -v -count=1 -timeout=90s -run '^TestChaosRecovery$' ./internal/server

# Disconnect jobqd from a disposable database and verify worker recovery
outage:
    go test -race -v -count=1 -timeout=120s -run '^TestDatabaseOutage$' ./internal/server

# Race two jobqd processes and kill one while claims are active
replicas:
    go test -race -v -count=1 -timeout=120s -run '^TestReplicaRecovery$' ./internal/server

# Validate the monitoring configuration and simulate alert transitions
test-alerts:
    docker run --rm -v "$PWD/deploy/observability:/rules:ro" -w /rules --entrypoint /bin/promtool prom/prometheus:v3.15.1 check config prometheus.yaml
    docker run --rm -v "$PWD/deploy/observability:/rules:ro" -w /rules --entrypoint /bin/promtool prom/prometheus:v3.15.1 test rules alerts.test.yaml
