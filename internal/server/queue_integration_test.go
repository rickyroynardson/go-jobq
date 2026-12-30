package server

import (
	"testing"

	"github.com/rickyroynardson/go-jobq/internal/dto"
	"github.com/rickyroynardson/go-jobq/internal/repository"
)

func TestQueueStats(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t)
	repo := repository.NewJobRepository(pool)
	if got, err := repo.QueueStats(ctx); err != nil || got != (dto.QueueStats{}) {
		t.Fatalf("empty queue: %+v, %v", got, err)
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO jobs (type, queue, state, attempts, created_at, run_at, lease_expires_at, claim_token)
		VALUES
		('new', 'a', 'queued', 0, now(), now() - interval '1 day', NULL, NULL),
		('retry', 'b', 'queued', 1, now() - interval '1 day', now() - interval '1 minute', NULL, NULL),
		('scheduled', 'b', 'queued', 0, now(), now() + interval '1 hour', NULL, NULL),
		('active', 'a', 'running', 1, now(), now(), now() + interval '1 hour', gen_random_uuid()),
		('reclaim', 'a', 'running', 2, now() - interval '1 day', now() - interval '1 day', now() - interval '2 minutes', gen_random_uuid()),
		('exhausted', 'b', 'running', 3, now() - interval '1 day', now() - interval '1 day', now() - interval '1 hour', gen_random_uuid()),
		('failed', 'b', 'failed', 3, now(), now(), NULL, NULL),
		('done', 'a', 'succeeded', 1, now(), now(), NULL, NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := repo.QueueStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.OldestReadySeconds < 120 || got.OldestReadySeconds >= 180 {
		t.Fatalf("expected oldest eligible job to be the reclaimable lease: %+v", got)
	}
	want := dto.QueueStats{Depth: 3, Ready: 3, Scheduled: 1, Running: 1, Expired: 2, Failed: 1, OldestReadySeconds: got.OldestReadySeconds}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
