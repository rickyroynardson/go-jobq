// Command producer submits three jobs to the example worker.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/rickyroynardson/go-jobq/producer"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func main() {
	addr := flag.String("addr", "localhost:9090", "jobqd gRPC address")
	flag.Parse()
	if err := run(*addr); err != nil {
		log.Fatal(err)
	}
}

func run(addr string) error {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	p := producer.New(jobqv1.NewJobQueueServiceClient(conn))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	payload := struct {
		UserID string `json:"user_id"`
	}{UserID: "u1"}
	jobs := []producer.Job{
		{Queue: "demo", Type: "welcome", Payload: payload},
		{Queue: "demo", Type: "report", Payload: payload},
		{Queue: "demo", Type: "reminder", Payload: payload, RunAt: time.Now().Add(2 * time.Second), MaxAttempts: 2},
	}
	for _, input := range jobs {
		job, err := p.Enqueue(ctx, input)
		if err != nil {
			return fmt.Errorf("enqueue %s: %w", input.Type, err)
		}
		log.Printf("queued %s id=%s run_at=%s", job.Type, job.Id, job.RunAt.AsTime().Format(time.RFC3339))
	}
	return nil
}
