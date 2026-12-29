package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/rickyroynardson/go-jobq/internal/observability"
	"github.com/rickyroynardson/go-jobq/internal/repository"
	"github.com/rickyroynardson/go-jobq/producer"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
	"github.com/rickyroynardson/go-jobq/worker"
)

func TestWorkerGRPC(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := trace.NewTracerProvider(trace.WithSpanProcessor(recorder), trace.WithSampler(trace.AlwaysSample()))
	t.Cleanup(func() { tp.Shutdown(context.Background()) })
	pool := newTestPoolWithTracer(t, observability.PostgresTracer(tp))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithTracerProvider(tp))))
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
			Payload: map[string]any{"user_id": "private-user-id"},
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
		if job.GetPayload().GetFields()["user_id"].GetStringValue() != "private-user-id" {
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

	// Force a PostgreSQL error that would normally echo the parameter.
	if _, err := pool.Exec(t.Context(), "SELECT $1::text::int", "private-user-id"); err == nil {
		t.Fatal("expected invalid integer")
	}
	srv.GracefulStop()
	checkJobSpans(t, recorder.Ended())
}

func checkJobSpans(t *testing.T, spans []trace.ReadOnlySpan) {
	t.Helper()
	want := map[string]string{"Enqueue": "INSERT", "Dequeue": "WITH", "Heartbeat": "WITH", "Ack": "UPDATE", "Nack": "UPDATE"}
	for _, span := range spans {
		data := fmt.Sprint(span.Name(), span.Attributes(), span.Events(), span.Status())
		for _, sensitive := range []string{"private-user-id", "test failure", "db.query.text", "INSERT INTO jobs"} {
			if strings.Contains(data, sensitive) {
				t.Errorf("span %q exposed %q", span.Name(), sensitive)
			}
		}
		for method, operation := range want {
			if !strings.HasSuffix(span.Name(), "/"+method) {
				continue
			}
			for _, child := range spans {
				if child.Parent().SpanID() == span.SpanContext().SpanID() &&
					child.SpanContext().TraceID() == span.SpanContext().TraceID() && child.Name() == operation {
					delete(want, method)
					break
				}
			}
		}
	}
	if len(want) != 0 {
		t.Errorf("missing RPC and query span pairs: %v", want)
	}
}
