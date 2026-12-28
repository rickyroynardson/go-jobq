package server

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestHeartbeatLifecycle(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t)
	s := New(repository.NewJobRepository(pool), time.Minute)
	claim := func() *jobqv1.DequeueResponse {
		t.Helper()
		resp, err := s.Dequeue(ctx, &jobqv1.DequeueRequest{LeaseSeconds: 30})
		if err != nil || resp.GetJob() == nil {
			t.Fatalf("dequeue: %v, %v", resp, err)
		}
		return resp
	}
	reject := func(req *jobqv1.HeartbeatRequest) {
		t.Helper()
		if _, err := s.Heartbeat(ctx, req); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("expected lost claim, got %v", err)
		}
	}

	if _, err := s.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "test"}); err != nil {
		t.Fatal(err)
	}
	first := claim()
	id := first.Job.Id
	req := &jobqv1.HeartbeatRequest{JobId: id, ClaimToken: first.ClaimToken}
	renewed, err := s.Heartbeat(ctx, req)
	if err != nil || !renewed.LeaseExpiresAt.AsTime().After(first.LeaseExpiresAt.AsTime()) {
		t.Fatalf("expected extended deadline: %v, %v", renewed, err)
	}
	req.LeaseSeconds = 1
	shorter, err := s.Heartbeat(ctx, req)
	if err != nil || !shorter.LeaseExpiresAt.AsTime().Equal(renewed.LeaseExpiresAt.AsTime()) {
		t.Fatalf("shorter heartbeat changed deadline: %v, %v", shorter, err)
	}
	var unchanged bool
	err = pool.QueryRow(ctx, `SELECT claim_token = $2 AND attempts = 1 AND lease_expires_at = $3
		FROM jobs WHERE id = $1`, id, first.ClaimToken, renewed.LeaseExpiresAt.AsTime()).Scan(&unchanged)
	if err != nil || !unchanged {
		t.Fatalf("unexpected stored claim after renewal: %v", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE jobs SET lease_expires_at = now() WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
	reject(req) // Expired, but not yet reclaimed.
	second := claim()
	reject(req) // Another worker now owns the job.
	req = &jobqv1.HeartbeatRequest{JobId: id, ClaimToken: second.ClaimToken}
	if _, err := s.Nack(ctx, &jobqv1.NackRequest{JobId: id, ClaimToken: second.ClaimToken}); err != nil {
		t.Fatal(err)
	}
	reject(req)
}

func TestHeartbeatConcurrentAck(t *testing.T) {
	ctx := t.Context()
	s := New(repository.NewJobRepository(newTestPool(t)), time.Minute)
	if _, err := s.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "test"}); err != nil {
		t.Fatal(err)
	}
	claim, err := s.Dequeue(ctx, &jobqv1.DequeueRequest{})
	if err != nil || claim.GetJob() == nil {
		t.Fatalf("dequeue: %v, %v", claim, err)
	}
	req := &jobqv1.HeartbeatRequest{JobId: claim.Job.Id, ClaimToken: claim.ClaimToken}
	done := make(chan error, 1)
	go func() {
		_, err := s.Heartbeat(ctx, req)
		done <- err
	}()
	_, ackErr := s.Ack(ctx, &jobqv1.AckRequest{JobId: req.JobId, ClaimToken: req.ClaimToken})
	heartbeatErr := <-done
	// A heartbeat can succeed before Ack, but cannot resurrect a completed claim.
	if ackErr != nil || (heartbeatErr != nil && status.Code(heartbeatErr) != codes.FailedPrecondition) {
		t.Fatalf("ack=%v heartbeat=%v", ackErr, heartbeatErr)
	}
	if _, err := s.Heartbeat(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("heartbeat after ack: %v", err)
	}
}
