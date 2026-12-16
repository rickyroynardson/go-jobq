# Acknowledging a job

After processing a job, call `Ack` with `job_id` and the `claim_token` from that delivery. PostgreSQL checks the token, running state, and lease deadline in one update. Success marks the job `succeeded` and clears both claim fields.

Malformed IDs return `InvalidArgument`. An expired, replaced, missing, or already completed claim returns `FailedPrecondition`. If an Ack response is lost, a retry cannot tell whether the first call succeeded. Keep business effects idempotent.

With Docker running, the [claim lifecycle test](../internal/server/claim_integration_test.go) starts a temporary PostgreSQL 19 container, applies Goose migrations, and removes the container after the test.

```sh
go test -race ./internal/server -run TestClaimLifecycle -count=1 -v
```

Use `go test -short ./...` to run unit tests without Docker.
