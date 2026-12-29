# Go worker SDK

`worker.Run` polls `jobqd` using the generated gRPC client. Each worker claims one job at a time, so `Concurrency` bounds the number of active jobs. A single handler can dispatch on `job.Type`.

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
    err = worker.Run(ctx, jobqv1.NewJobQueueServiceClient(conn), cfg,
        func(ctx context.Context, job *jobqv1.Job) error {
            log.Printf("processing %s (attempt %d)", job.Id, job.Attempts)
            return ctx.Err()
        })
    if err != nil {
        log.Print(err)
    }
}
```

The example uses plaintext for local development. The caller owns the connection.

- Return `nil` to Ack or an error to [Nack](retries.md). Keep secrets out of errors; the server stores their text. A panic sends a generic failure.
- Workers request a 60-second lease by default and renew every third of the lease. Any heartbeat failure cancels the handler and skips Ack/Nack. Pass the handler context to downstream calls and make effects idempotent.
- Cancel the `Run` context to stop polling. Active jobs continue renewing during the grace period (default 30 seconds). After that, handlers receive cancellation. `Run` waits for them to exit.
- Empty polls and RPC errors pause polling for `PollInterval` (default one second). Failed acknowledgments are logged; the server can redeliver unacknowledged jobs.
