package server

import (
	"context"
	"testing"
	"time"

	"github.com/rickyroynardson/go-jobq/internal/dto"
	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestRetention(t *testing.T) {
	pool := newTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	repo := repository.NewJobRepository(pool)
	s := New(repo, time.Minute)
	_, err := pool.Exec(ctx, `
		INSERT INTO jobs (type, state, updated_at, idempotency_key) VALUES
			('locked', 'succeeded', now() - interval '5 days', NULL),
			('receipt', 'succeeded', now() - interval '4 days', 'order-1'),
			('older', 'succeeded', now() - interval '3 days', NULL),
			('failed', 'failed', now() - interval '4 days', NULL),
			('review', 'failed', now() - interval '2 days', NULL),
			('waiting', 'queued', now() - interval '5 days', NULL);
		INSERT INTO jobs (type, state, created_at, updated_at) VALUES
			('recent', 'succeeded', now() - interval '5 days', now());
		INSERT INTO jobs (type, state, updated_at, claim_token, lease_expires_at) VALUES
			('running', 'running', now() - interval '5 days', gen_random_uuid(), now() - interval '1 day')`)
	if err != nil {
		t.Fatal(err)
	}
	prune := func(keep dto.Retention, limit int, want dto.PrunedJobs) {
		t.Helper()
		got, err := repo.PruneJobs(ctx, keep, limit)
		if err != nil || got != want {
			t.Fatalf("prune: got %+v, want %+v: %v", got, want, err)
		}
	}
	prune(dto.Retention{}, 10, dto.PrunedJobs{})
	req := &jobqv1.EnqueueRequest{Type: "receipt", IdempotencyKey: "order-1"}
	before, err := s.Enqueue(ctx, req)
	if err != nil || !before.Deduplicated {
		t.Fatalf("expected retained key: %v, %v", before, err)
	}

	// Another replica holds the oldest row. Cleanup must skip it and
	// remove the next oldest eligible job without waiting.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT id FROM jobs WHERE type = 'locked' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	keep := dto.Retention{Succeeded: 24 * time.Hour}
	prune(keep, 1, dto.PrunedJobs{Succeeded: 1})
	after, err := s.Enqueue(ctx, req)
	if err != nil || after.Deduplicated || after.Job.Id == before.Job.Id {
		t.Fatalf("expected released key: %v, %v", after, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	keep.Failed = 72 * time.Hour
	prune(keep, 1, dto.PrunedJobs{Succeeded: 1, Failed: 1})
	prune(keep, 10, dto.PrunedJobs{Succeeded: 1})
	prune(keep, 10, dto.PrunedJobs{})
	var remaining string
	if err := pool.QueryRow(ctx, `SELECT string_agg(type, ',' ORDER BY type) FROM jobs`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != "receipt,recent,review,running,waiting" {
		t.Fatalf("unexpected remaining jobs: %s", remaining)
	}
}
