package server

import (
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestEnqueueIdempotency(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t)
	s := New(repository.NewJobRepository(pool), time.Minute)
	const key = "order:123"
	req := &jobqv1.EnqueueRequest{Type: "charge", IdempotencyKey: key, MaxAttempts: 2}

	// Multiple callers can race before any of them receives a response.
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make([]*jobqv1.EnqueueResponse, 16)
	for i := range results {
		wg.Go(func() {
			<-start
			resp, err := s.Enqueue(ctx, req)
			if err != nil {
				t.Error(err)
			}
			results[i] = resp
		})
	}
	close(start)
	wg.Wait()
	if t.Failed() {
		return
	}
	first := results[0].Job
	created := 0
	for _, result := range results {
		if !result.Deduplicated {
			created++
		}
		if !proto.Equal(first, result.Job) {
			t.Fatalf("conflicting enqueue results: %v, %v", first, result.Job)
		}
	}
	if created != 1 {
		t.Fatalf("created %d jobs, want 1", created)
	}

	enqueue := func(req *jobqv1.EnqueueRequest) *jobqv1.EnqueueResponse {
		t.Helper()
		resp, err := s.Enqueue(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	// Explicit default queue collides with the omitted queue. First write wins.
	changed := &jobqv1.EnqueueRequest{
		Queue: "default", Type: "charge", IdempotencyKey: key, MaxAttempts: 9,
		RunAt:   timestamppb.New(time.Now().Add(time.Hour)),
		Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"changed": structpb.NewBoolValue(true)}},
	}
	if got := enqueue(changed); !got.Deduplicated || !proto.Equal(got.Job, first) {
		t.Fatalf("duplicate changed original: %v", got)
	}
	claim, err := s.Dequeue(ctx, &jobqv1.DequeueRequest{})
	if err != nil || claim.GetJob().GetId() != first.Id {
		t.Fatalf("claim: %v, %v", claim, err)
	}
	if got := enqueue(req); !got.Deduplicated || !proto.Equal(got.Job, claim.Job) {
		t.Fatalf("duplicate changed active job: %v", got)
	}
	if _, err := s.Ack(ctx, &jobqv1.AckRequest{JobId: first.Id, ClaimToken: claim.ClaimToken}); err != nil {
		t.Fatal(err)
	}
	if got := enqueue(req); !got.Deduplicated || got.Job.Id != first.Id || got.Job.State != jobqv1.JobState_JOB_STATE_SUCCEEDED {
		t.Fatalf("duplicate after completion: %v", got)
	}
	if empty, err := s.Dequeue(ctx, &jobqv1.DequeueRequest{}); err != nil || empty.Job != nil {
		t.Fatalf("unexpected extra delivery: %v, %v", empty, err)
	}

	ids := map[string]bool{first.Id: true}
	for _, input := range []*jobqv1.EnqueueRequest{
		{Queue: "other", Type: "charge", IdempotencyKey: key},
		{Type: "refund", IdempotencyKey: key},
		{Type: "charge", IdempotencyKey: "order:124"},
		{Type: "charge"}, {Type: "charge"},
	} {
		got := enqueue(input)
		if got.Deduplicated || ids[got.Job.Id] {
			t.Fatalf("unexpected deduplication: %v", got)
		}
		ids[got.Job.Id] = true
	}
}
