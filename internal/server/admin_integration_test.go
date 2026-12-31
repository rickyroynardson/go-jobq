package server

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestFailedJobs(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t)
	repo := repository.NewJobRepository(pool)
	admin := NewAdmin(repo)
	s := New(repo, time.Minute)

	// Equal timestamps force pagination to use the UUID tie-breaker.
	_, err := pool.Exec(ctx, `INSERT INTO jobs(queue, type, state, attempts, last_error)
		SELECT 'email', 'receipt', 'failed', 3, repeat('x', 1100) FROM generate_series(1, 26)`)
	if err != nil {
		t.Fatal(err)
	}
	list := func(req *jobqv1.ListFailedJobsRequest) *jobqv1.ListFailedJobsResponse {
		t.Helper()
		resp, err := admin.ListFailedJobs(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	first := list(&jobqv1.ListFailedJobsRequest{})
	if len(first.Jobs) != 25 || first.NextAfter == nil || first.Jobs[0].LastError != strings.Repeat("x", 1024) {
		t.Fatal("expected a default page with an error preview and cursor")
	}
	second := list(&jobqv1.ListFailedJobsRequest{After: first.NextAfter})
	if len(second.Jobs) != 1 || second.NextAfter != nil || second.Jobs[0].Failure.JobId >= first.NextAfter.JobId {
		t.Fatal("incorrect second page")
	}

	input := &jobqv1.EnqueueRequest{Queue: "payments", Type: "charge", MaxAttempts: 1, IdempotencyKey: "order:123"}
	original, err := s.Enqueue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	filter := &jobqv1.ListFailedJobsRequest{Queue: input.Queue, PageSize: 1}
	fail := func() *jobqv1.FailureRef {
		t.Helper()
		if len(list(filter).Jobs) != 0 {
			t.Fatal("unexpected failed job before claim")
		}
		claim, err := s.Dequeue(ctx, &jobqv1.DequeueRequest{Queues: []string{input.Queue}})
		if err != nil || claim.GetJob().GetId() != original.Job.Id || claim.Job.Attempts != 1 || claim.Job.LastError != "" {
			t.Fatalf("claim: %v, %v", claim, err)
		}
		_, err = s.Nack(ctx, &jobqv1.NackRequest{JobId: claim.Job.Id, ClaimToken: claim.ClaimToken, ErrorMessage: "declined"})
		if err != nil {
			t.Fatal(err)
		}
		page := list(filter)
		if len(page.Jobs) != 1 || page.NextAfter != nil || page.Jobs[0].LastError != "declined" ||
			page.Jobs[0].Failure.JobId != original.Job.Id || page.Jobs[0].MaxAttempts != 1 {
			t.Fatalf("unexpected failure: %v", page)
		}
		return page.Jobs[0].Failure
	}
	req := &jobqv1.RetryFailedJobRequest{Failure: fail()}
	results := make(chan error, 8)
	for range cap(results) {
		go func() {
			_, err := admin.RetryFailedJob(ctx, req)
			results <- err
		}()
	}
	winners := 0
	for range cap(results) {
		switch err := <-results; status.Code(err) {
		case codes.OK:
			winners++
		case codes.FailedPrecondition:
		default:
			t.Error(err)
		}
	}
	if winners != 1 {
		t.Fatalf("got %d successful retries", winners)
	}
	replay, err := s.Enqueue(ctx, input)
	if err != nil || !replay.Deduplicated || replay.Job.Id != original.Job.Id ||
		replay.Job.Attempts != 0 || replay.Job.State != jobqv1.JobState_JOB_STATE_QUEUED {
		t.Fatalf("unexpected replay: %v, %v", replay, err)
	}
	next := fail()
	if _, err := admin.RetryFailedJob(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale retry: %v", err)
	}
	if _, err := admin.RetryFailedJob(ctx, &jobqv1.RetryFailedJobRequest{Failure: next}); err != nil {
		t.Fatal(err)
	}
}
