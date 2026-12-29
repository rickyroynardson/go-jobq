package server

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
	"github.com/rickyroynardson/go-jobq/worker"
)

func TestWorkerGRPC(t *testing.T) {
	pool := newTestPool(t)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	jobqv1.RegisterJobQueueServiceServer(srv, New(repository.NewJobRepository(pool), time.Minute))
	go srv.Serve(lis)
	defer srv.Stop()

	renewed := make(chan struct{}, 1)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			err := invoke(ctx, method, req, reply, cc, opts...)
			if method == jobqv1.JobQueueService_Heartbeat_FullMethodName && err == nil {
				select {
				case renewed <- struct{}{}:
				default:
				}
			}
			return err
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := jobqv1.NewJobQueueServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for _, typ := range []string{"success", "failure"} {
		if _, err := client.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: typ, MaxAttempts: 1}); err != nil {
			t.Fatal(err)
		}
	}
	processed := 0
	err = worker.Run(ctx, client, worker.Config{Lease: 3 * time.Second}, func(jobCtx context.Context, job *jobqv1.Job) error {
		processed++
		if processed == 2 {
			cancel()
		}
		if job.Type == "failure" {
			return errors.New("test failure")
		}
		select {
		case <-renewed:
			return nil
		case <-jobCtx.Done():
			return jobCtx.Err()
		}
	})
	if err != nil || processed != 2 {
		t.Fatalf("processed %d jobs: %v", processed, err)
	}
	var completed int
	err = pool.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE attempts = 1 AND
		((type = 'success' AND state = 'succeeded') OR
		 (type = 'failure' AND state = 'failed' AND last_error = 'test failure'))`).Scan(&completed)
	if err != nil || completed != 2 {
		t.Fatalf("expected one Ack and one Nack, got %d completed: %v", completed, err)
	}
}
