package producer

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

type fakeClient struct {
	jobqv1.JobQueueServiceClient
	calls int
	req   *jobqv1.EnqueueRequest
	resp  *jobqv1.EnqueueResponse
	err   error
}

func (f *fakeClient) Enqueue(ctx context.Context, req *jobqv1.EnqueueRequest, _ ...grpc.CallOption) (*jobqv1.EnqueueResponse, error) {
	f.calls++
	f.req = req
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return f.resp, f.err
}

func TestEnqueue(t *testing.T) {
	stored := &jobqv1.Job{Id: "job-1"}
	client := &fakeClient{resp: &jobqv1.EnqueueResponse{Job: stored}}
	p := New(client)
	got, err := p.Enqueue(t.Context(), Job{Type: "welcome"})
	if err != nil || got != stored {
		t.Fatalf("got %v, %v", got, err)
	}
	req := client.req
	if req.Type != "welcome" || req.Queue != "" || req.Payload != nil || req.RunAt != nil || req.MaxAttempts != 0 {
		t.Fatalf("unexpected defaults: %v", req)
	}

	when := time.Now().Add(time.Hour)
	payload := struct {
		UserID string `json:"user_id"`
	}{UserID: "u1"}
	_, err = p.Enqueue(t.Context(), Job{Type: "reminder", Queue: "email", Payload: payload, RunAt: when, MaxAttempts: 4, IdempotencyKey: "reminder:u1"})
	if err != nil {
		t.Fatal(err)
	}
	req = client.req
	if req.Type != "reminder" || req.Queue != "email" || req.MaxAttempts != 4 || req.IdempotencyKey != "reminder:u1" ||
		!req.RunAt.AsTime().Equal(when) || req.Payload.GetFields()["user_id"].GetStringValue() != "u1" {
		t.Fatalf("unexpected request: %v", req)
	}
}

func TestInvalidJobsNeverSent(t *testing.T) {
	client := &fakeClient{}
	p := New(client)
	for _, job := range []Job{
		{Type: " "}, {Type: "test", Queue: "\x00"}, {Type: "test", MaxAttempts: -1},
		{Type: "test", RunAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Type: "test", Payload: []int{1}}, {Type: "test", Payload: make(chan int)},
		{Type: "test", IdempotencyKey: " \t"}, {Type: "test", IdempotencyKey: "bad\x00key"},
		{Type: "test", IdempotencyKey: strings.Repeat("a", 256)},
	} {
		if _, err := p.Enqueue(t.Context(), job); err == nil {
			t.Errorf("accepted invalid job: %+v", job)
		}
	}
	if client.calls != 0 {
		t.Fatalf("sent %d invalid requests", client.calls)
	}
}

func TestEnqueueErrors(t *testing.T) {
	client := &fakeClient{err: status.Error(codes.Unavailable, "unavailable")}
	p := New(client)
	job := Job{Type: "test"}
	if _, err := p.Enqueue(t.Context(), job); status.Code(err) != codes.Unavailable || client.calls != 1 {
		t.Fatalf("expected one failed attempt, got %d calls: %v", client.calls, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Enqueue(ctx, job); status.Code(err) != codes.Canceled {
		t.Fatalf("expected cancellation, got %v", err)
	}
	client.err = nil
	if _, err := p.Enqueue(t.Context(), job); err == nil {
		t.Fatal("accepted empty response")
	}
}
