# Go worker SDK

Register handlers by job type with `Handle`, then call `Run` once. `Concurrency` limits active jobs across all handlers. Each handler can run concurrently.

```go
package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "syscall"

    jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
    "github.com/rickyroynardson/go-jobq/worker"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"
)

func main() {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()
    conn, err := grpc.NewClient("localhost:9090", grpc.WithTransportCredentials(insecure.NewCredentials()))
    if err != nil {
        log.Fatal(err)
    }
    defer conn.Close()

    cfg := worker.Config{Queues: []string{"demo"}, Concurrency: 4}
    w := worker.New(jobqv1.NewJobQueueServiceClient(conn), cfg)
    if err := w.Handle("welcome", welcome); err != nil {
        log.Fatal(err)
    }
    if err := w.Handle("reminder", reminder); err != nil {
        log.Fatal(err)
    }
    if err := w.Run(ctx); err != nil {
        log.Print(err)
    }
}

func welcome(ctx context.Context, job *jobqv1.Job) error {
    log.Printf("welcome: %s", job.Id)
    return ctx.Err()
}

func reminder(ctx context.Context, job *jobqv1.Job) error {
    log.Printf("reminder: %s", job.Id)
    return ctx.Err()
}
```

The example uses plaintext for local development. The caller owns the connection.

**Queues control which jobs are claimed.** Handlers match `job.Type` exactly after dequeue. Register every type that can appear in the selected queues: an unknown type triggers Nack and consumes an attempt. An empty queue list polls all queues.

Register at least one handler before starting. Duplicate names, nil handlers, and changes while running are rejected. For a single handler that accepts every type, use `worker.Run(ctx, client, cfg, handler)` directly.

- Return `nil` to Ack or an error to [Nack](retries.md). Keep secrets out of errors; the server stores their text. A panic sends a generic failure.
- Workers request a 60-second lease by default and renew every third of the lease. Any heartbeat failure cancels the handler and skips Ack/Nack. Pass the handler context to downstream calls and make effects idempotent.
- Cancel the `Run` context to stop polling. Active jobs continue renewing during the grace period (default 30 seconds). After that, handlers receive cancellation. `Run` waits for them to exit.
- Empty polls pause for `PollInterval` (default one second). After a failed `Dequeue`, each goroutine independently backs off with jitter. Default delays are 1–2, 2–4, 4–8, 8–16, then 15–30 seconds. A configured interval above 30 seconds stays fixed. Cancellation interrupts the wait.
- Any successful poll, including an empty one, resets backoff. This controls [outage traffic](chaos.md#database-outage) separately from the job's retry budget. A failed settlement is logged once and polling resumes after `PollInterval`. The server can redeliver unacknowledged jobs.
