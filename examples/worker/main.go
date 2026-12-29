// Command worker processes the demo queue until interrupted.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
	"github.com/rickyroynardson/go-jobq/worker"
)

func main() {
	addr := flag.String("addr", "localhost:9090", "jobqd gRPC address")
	flag.Parse()
	if err := run(*addr); err != nil {
		log.Fatal(err)
	}
}

func run(addr string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	w := worker.New(jobqv1.NewJobQueueServiceClient(conn), worker.Config{
		Queues:      []string{"demo"},
		Concurrency: 2,
		Lease:       3 * time.Second,
	})
	if err := w.Handle("welcome", welcome); err != nil {
		return err
	}
	if err := w.Handle("reminder", reminder); err != nil {
		return err
	}
	if err := w.Handle("report", report); err != nil {
		return err
	}
	log.Printf("polling demo on %s; press Ctrl+C to stop", addr)
	return w.Run(ctx)
}

func welcome(ctx context.Context, job *jobqv1.Job) error {
	userID := job.GetPayload().GetFields()["user_id"].GetStringValue()
	log.Printf("welcome id=%s user=%s", job.Id, userID)
	return ctx.Err()
}

func reminder(ctx context.Context, job *jobqv1.Job) error {
	// Returning an error triggers Nack. The server schedules the retry.
	if job.Attempts == 1 {
		log.Printf("reminder id=%s attempt=1 simulated failure", job.Id)
		return errors.New("simulated delivery failure")
	}
	log.Printf("reminder id=%s attempt=%d delivered", job.Id, job.Attempts)
	return ctx.Err()
}

func report(ctx context.Context, job *jobqv1.Job) error {
	// Simulate work longer than the lease. The SDK renews it automatically.
	log.Printf("report id=%s started", job.Id)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		log.Printf("report id=%s attempt=%d completed", job.Id, job.Attempts)
		return nil
	}
}
