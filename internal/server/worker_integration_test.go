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
	"github.com/rickyroynardson/go-jobq/producer"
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
	p := producer.New(client)
	for _, typ := range []string{"success", "failure"} {
		job, err := p.Enqueue(ctx, producer.Job{
			Type: typ, Queue: "demo", MaxAttempts: 1,
			Payload: map[string]any{"user_id": "u1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if job.Id == "" || job.MaxAttempts != 1 || job.State != jobqv1.JobState_JOB_STATE_QUEUED {
			t.Fatalf("unexpected stored job: %v", job)
		}
	}
	w := worker.New(client, worker.Config{Queues: []string{"demo"}, Lease: 3 * time.Second})
	processed := 0
	finish := func() {
		processed++
		if processed == 2 {
			cancel()
		}
	}
	if err := w.Handle("failure", func(context.Context, *jobqv1.Job) error {
		finish()
		return errors.New("test failure")
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Handle("success", func(jobCtx context.Context, job *jobqv1.Job) error {
		defer finish()
		if job.GetPayload().GetFields()["user_id"].GetStringValue() != "u1" {
			return errors.New("unexpected payload")
		}
		select {
		case <-renewed:
			return nil
		case <-jobCtx.Done():
			return jobCtx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	err = w.Run(ctx)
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
