# Go producer SDK

Create one producer from the generated gRPC client and reuse it across goroutines. The caller owns the connection and sets request deadlines.

```go
// conn is an existing *grpc.ClientConn to jobqd.
p := producer.New(jobqv1.NewJobQueueServiceClient(conn))
ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
defer cancel()

job, err := p.Enqueue(ctx, producer.Job{
    Queue:       "demo",
    Type:        "reminder",
    Payload:     map[string]any{"user_id": "u1"},
    RunAt:       time.Now().Add(time.Hour),
    MaxAttempts: 4,
})
if err != nil {
    return err
}
log.Printf("queued job %s", job.Id)
```

Import `github.com/rickyroynardson/go-jobq/producer` and alias `github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1` as `jobqv1`. The [worker example](worker.md) handles `reminder` jobs on `demo`.

Only `Type` is required. Omit `RunAt` for immediate delivery, `Queue` for the default queue, and `MaxAttempts` for the server's [retry policy](retries.md).

Payloads must encode as JSON objects. Go structs use their JSON field tags. Protobuf `Struct` stores numbers as doubles; send large integer IDs as strings to preserve precision.

## Retrying an enqueue

The SDK makes one RPC per call. If the response is lost, retry with the same `IdempotencyKey` and a fresh request deadline:

```go
job, err := p.Enqueue(ctx, producer.Job{
    Queue:          "email",
    Type:           "send_receipt",
    IdempotencyKey: "order:123",
    Payload:        map[string]any{"order_id": "123"},
})
```

- An empty key creates a new job on every call. A supplied key is case-sensitive, up to 255 characters, and cannot contain NUL or consist only of whitespace.
- Keys are scoped to the effective queue and job type. Omitting the queue selects `default`. Include a tenant identifier in the key if tenants share a queue and type.
- The first insert wins. Replays return the job's current state, even after success or failure. They never overwrite the payload, retry policy, schedule, or trace context. Use a new key for a new operation.
- The key lasts until the job row is deleted. Check [retention settings](retention.md) before relying on long retry windows. Workers must still tolerate repeated delivery of that job.

Apply `just migrate-up` and update all servers before relying on keys. Older servers ignore the new protobuf field. PostgreSQL 19's `ON CONFLICT DO SELECT` returns the winning row without rewriting it. A partial unique index covers only keyed jobs. The gRPC response exposes `deduplicated`; the Go SDK keeps returning the stored job.
