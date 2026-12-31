package server

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestRetries(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t)
	s := New(repository.NewJobRepository(pool), time.Minute)

	enqueue := func(t *testing.T, limit int32) string {
		t.Helper()
		resp, err := s.Enqueue(ctx, &jobqv1.EnqueueRequest{Queue: t.Name(), Type: "test", MaxAttempts: limit})
		if err != nil || resp.Job.Attempts != 0 {
			t.Fatalf("enqueue: %v, %v", resp, err)
		}
		return resp.Job.Id
	}
	dequeue := func(t *testing.T) *jobqv1.DequeueResponse {
		t.Helper()
		resp, err := s.Dequeue(ctx, &jobqv1.DequeueRequest{Queues: []string{t.Name()}})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	assertFailed := func(t *testing.T, id string) {
		t.Helper()
		if dequeue(t).Job != nil {
			t.Fatal("exhausted job was redelivered")
		}
		var failed bool
		err := pool.QueryRow(ctx, `SELECT state = 'failed' AND attempts = max_attempts
			AND claim_token IS NULL AND lease_expires_at IS NULL FROM jobs WHERE id = $1`, id).Scan(&failed)
		if err != nil || !failed {
			t.Fatalf("expected failed job with cleared claim: %v", err)
		}
	}

	t.Run("backoff", func(t *testing.T) {
		id := enqueue(t, 9)
		req := &jobqv1.NackRequest{JobId: id, ErrorMessage: "timeout"}
		for i, delay := range []int{5, 10, 20, 40, 80, 160, 300, 300, 0} {
			claim := dequeue(t)
			if claim.Job.GetAttempts() != int32(i+1) || claim.Job.MaxAttempts != 9 {
				t.Fatalf("attempt %d: %v", i+1, claim.Job)
			}
			if i > 0 && claim.Job.LastError != req.ErrorMessage {
				t.Fatalf("last_error = %q", claim.Job.LastError)
			}
			req.ClaimToken = claim.ClaimToken
			resp, err := s.Nack(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			if delay == 0 {
				if resp.State != jobqv1.JobState_JOB_STATE_FAILED || resp.NextRunAt != nil {
					t.Fatalf("final nack: %v", resp)
				}
				assertFailed(t, id)
				break
			}
			var updated, runAt time.Time
			err = pool.QueryRow(ctx, "SELECT updated_at, run_at FROM jobs WHERE id = $1", id).Scan(&updated, &runAt)
			if err != nil || resp.State != jobqv1.JobState_JOB_STATE_QUEUED || !resp.NextRunAt.AsTime().Equal(runAt) ||
				runAt.Sub(updated) != time.Duration(delay)*time.Second {
				t.Fatalf("expected %ds retry, got %v: %v", delay, resp, err)
			}
			if dequeue(t).Job != nil {
				t.Fatal("retry delivered too early")
			}
			if _, err := pool.Exec(ctx, "UPDATE jobs SET run_at = now() WHERE id = $1", id); err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("crash", func(t *testing.T) {
		id := enqueue(t, 0)
		req := &jobqv1.NackRequest{JobId: id}
		for attempt := int32(1); attempt <= 3; attempt++ {
			claim := dequeue(t)
			if claim.Job.GetAttempts() != attempt || claim.Job.MaxAttempts != 3 {
				t.Fatalf("attempt %d: %v", attempt, claim.Job)
			}
			if attempt > 1 {
				if _, err := s.Nack(ctx, req); status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("stale nack: %v", err)
				}
			}
			req.ClaimToken = claim.ClaimToken
			if _, err := pool.Exec(ctx, "UPDATE jobs SET lease_expires_at = now() WHERE id = $1", id); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Nack(ctx, req); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("expired nack: %v", err)
			}
		}
		assertFailed(t, id)
	})

	t.Run("claim order across queued and expired jobs", func(t *testing.T) {
		// The earliest job has an active lease. The next two tie on
		// run_at and created_at, so UUID order decides which goes first.
		_, err := pool.Exec(ctx, `
			INSERT INTO jobs(id, queue, type, run_at, state, attempts, claim_token, lease_expires_at) VALUES
			('00000000-0000-4000-8000-000000000003', $1, 'active', now() - interval '2 days',
				'running', 1, gen_random_uuid(), now() + interval '1 hour'),
			('00000000-0000-4000-8000-000000000002', $1, 'ready', now() - interval '1 day',
				'queued', 0, NULL, NULL),
			('00000000-0000-4000-8000-000000000001', $1, 'expired', now() - interval '1 day',
				'running', 1, gen_random_uuid(), now() - interval '1 hour'),
			('00000000-0000-4000-8000-000000000004', $1, 'future', now() + interval '1 day',
				'queued', 0, NULL, NULL)`, t.Name())
		if err != nil {
			t.Fatal(err)
		}
		if job := dequeue(t).Job; job.GetType() != "expired" || job.Attempts != 2 {
			t.Fatalf("expected expired lease recovery, got %v", job)
		}
		if job := dequeue(t).Job; job.GetType() != "ready" || job.Attempts != 1 {
			t.Fatalf("expected queued job, got %v", job)
		}
		if job := dequeue(t).Job; job != nil {
			t.Fatalf("unexpected claim: %v", job)
		}
	})

	t.Run("competing ack and nack", func(t *testing.T) {
		id := enqueue(t, 1)
		token := dequeue(t).ClaimToken
		done := make(chan error, 1)
		go func() {
			_, err := s.Ack(ctx, &jobqv1.AckRequest{JobId: id, ClaimToken: token})
			done <- err
		}()
		_, nackErr := s.Nack(ctx, &jobqv1.NackRequest{JobId: id, ClaimToken: token})
		ackErr := <-done
		if !(ackErr == nil && status.Code(nackErr) == codes.FailedPrecondition ||
			nackErr == nil && status.Code(ackErr) == codes.FailedPrecondition) {
			t.Fatalf("expected exactly one winner: ack=%v nack=%v", ackErr, nackErr)
		}
	})
}
