package server

import (
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	"github.com/rickyroynardson/go-jobq/internal/store"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return newTestPoolWithTracer(t, nil)
}

func newTestPoolWithTracer(t *testing.T, tracer pgx.QueryTracer) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL integration test in short mode")
	}
	ctx := t.Context()
	container, err := postgres.Run(ctx, "postgres:19-alpine", postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	url, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := store.NewPool(ctx, url, tracer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("../../migrations"))
	if err != nil {
		t.Fatalf("load migrations: %v", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}

func TestClaimLifecycle(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t)
	s := New(repository.NewJobRepository(pool), time.Minute)
	const queue = "test"
	enqueued, err := s.Enqueue(ctx, &jobqv1.EnqueueRequest{Queue: queue, Type: "test"})
	if err != nil {
		t.Fatal(err)
	}
	id := enqueued.Job.Id

	// All workers compete for one job. Only one should receive a claim.
	const workers = 8
	req := &jobqv1.DequeueRequest{Queues: []string{queue}}
	results := make(chan *jobqv1.DequeueResponse, workers)
	for range workers {
		go func() {
			resp, err := s.Dequeue(ctx, req)
			if err != nil {
				t.Error(err)
			}
			results <- resp
		}()
	}
	var claims []*jobqv1.DequeueResponse
	for range workers {
		if resp := <-results; resp.GetJob() != nil {
			claims = append(claims, resp)
		}
	}
	if len(claims) != 1 {
		t.Fatalf("got %d claims, want 1", len(claims))
	}
	first := claims[0]
	if first.Job.Id != id || first.ClaimToken == "" || !first.LeaseExpiresAt.IsValid() {
		t.Fatalf("invalid first claim: %v", first)
	}
	ack := func(token string, want codes.Code) {
		t.Helper()
		_, err := s.Ack(ctx, &jobqv1.AckRequest{JobId: id, ClaimToken: token})
		if status.Code(err) != want {
			t.Fatalf("Ack: got %v, want %v", err, want)
		}
	}
	ack("9ec1730d-b011-44ae-a2db-bd20f6ec1ec8", codes.FailedPrecondition)

	// Expire the lease deterministically, without waiting on a timer.
	if _, err := pool.Exec(ctx, "UPDATE jobs SET lease_expires_at = now() WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
	ack(first.ClaimToken, codes.FailedPrecondition)
	second, err := s.Dequeue(ctx, req)
	if err != nil || second.GetJob().GetId() != id || second.ClaimToken == first.ClaimToken {
		t.Fatalf("expected a fresh claim for the same job: %v, %v", second, err)
	}
	ack(first.ClaimToken, codes.FailedPrecondition)
	ack(second.ClaimToken, codes.OK)
	ack(second.ClaimToken, codes.FailedPrecondition)

	var completed bool
	err = pool.QueryRow(ctx, `SELECT state = 'succeeded' AND claim_token IS NULL
		AND lease_expires_at IS NULL FROM jobs WHERE id = $1`, id).Scan(&completed)
	if err != nil || !completed {
		t.Fatalf("expected completed job with cleared claim: %v", err)
	}
}
