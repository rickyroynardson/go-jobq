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

The SDK makes one `Enqueue` call. A lost response can leave a successfully stored job behind. Retrying may create a duplicate, so use a stable business identifier for idempotent processing.
