package server

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
	"github.com/rickyroynardson/go-jobq/worker"
)

func TestDatabaseOutage(t *testing.T) {
	pool := newTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	cfg := pool.Config().ConnConfig
	db, err := url.Parse(cfg.ConnString())
	if err != nil {
		t.Fatal(err)
	}
	query := db.Query()
	query.Set("application_name", "outage-test-jobqd")
	db.RawQuery = query.Encode()
	r := startReplica(t, ctx, buildJobqd(t, ctx), db.String(), "127.0.0.1:0")
	conn, err := grpc.NewClient(r.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	queue := jobqv1.NewJobQueueServiceClient(conn)
	health := healthpb.NewHealthClient(conn)
	watch, err := health.Watch(ctx, &healthpb.HealthCheckRequest{Service: "readiness"})
	if err != nil {
		t.Fatal(err)
	}
	expect := func(want healthpb.HealthCheckResponse_ServingStatus) {
		t.Helper()
		got, err := watch.Recv()
		if err != nil || got.Status != want {
			t.Fatalf("readiness: %v, %v; want %v", got, err, want)
		}
	}
	expect(healthpb.HealthCheckResponse_SERVING)
	job, err := queue.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "outage", MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}

	// PostgreSQL only allows disabling connections from a different database.
	// Keep control traffic separate from the replica's connections.
	alter := "ALTER DATABASE " + pgx.Identifier{cfg.Database}.Sanitize() + " ALLOW_CONNECTIONS "
	admin := cfg.Copy()
	admin.Database = "template1"
	control, err := pgx.ConnectConfig(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close(ctx)
	if _, err := control.Exec(ctx, alter+"false"); err != nil {
		t.Fatal(err)
	}
	var dropped bool
	err = control.QueryRow(ctx, `SELECT COALESCE(bool_and(pg_terminate_backend(pid, 2000)), false)
		FROM pg_stat_activity WHERE application_name = 'outage-test-jobqd'`).Scan(&dropped)
	if err != nil || !dropped {
		t.Fatalf("disconnect server: %v", err)
	}
	expect(healthpb.HealthCheckResponse_NOT_SERVING)
	live, err := health.Check(ctx, &healthpb.HealthCheckRequest{Service: "liveness"})
	if err != nil || live.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("liveness during outage: %v, %v", live, err)
	}

	// Observe failed polls, then restore access without restarting either process.
	run, stop := context.WithCancel(ctx)
	defer stop()
	observed := &outageClient{JobQueueServiceClient: queue, failed: make(chan struct{}, 3)}
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(run, observed, worker.Config{PollInterval: time.Second}, func(_ context.Context, got *jobqv1.Job) error {
			defer stop()
			if got.Id != job.Job.Id || got.Attempts != 1 {
				t.Errorf("unexpected delivery: %s attempt %d", got.Id, got.Attempts)
			}
			return nil
		})
	}()
	for range 3 {
		select {
		case <-observed.failed:
		case <-done:
			t.Fatal("worker stopped before recovery")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if _, err := control.Exec(ctx, alter+"true"); err != nil {
		t.Fatal(err)
	}
	expect(healthpb.HealthCheckResponse_SERVING)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var ok bool
	err = pool.QueryRow(ctx, `SELECT state = 'succeeded' AND attempts = 1 FROM jobs WHERE id = $1`, job.Job.Id).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("expected one successful attempt after recovery: %v", err)
	}
}

type outageClient struct {
	jobqv1.JobQueueServiceClient
	failed chan struct{}
}

func (c *outageClient) Dequeue(ctx context.Context, req *jobqv1.DequeueRequest, opts ...grpc.CallOption) (*jobqv1.DequeueResponse, error) {
	resp, err := c.JobQueueServiceClient.Dequeue(ctx, req, opts...)
	if err != nil {
		select {
		case c.failed <- struct{}{}:
		default:
		}
	}
	return resp, err
}
