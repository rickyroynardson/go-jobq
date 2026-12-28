package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/rickyroynardson/go-jobq/internal/dto"
	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

type fakeJobs struct {
	err   error
	lease time.Duration
}

func (f *fakeJobs) Enqueue(context.Context, dto.EnqueueParams) (dto.Job, error) {
	return dto.Job{}, f.err
}

func (f *fakeJobs) Dequeue(_ context.Context, _ []string, lease time.Duration) (dto.Claim, error) {
	f.lease = lease
	return dto.Claim{}, f.err
}

func (f *fakeJobs) Ack(context.Context, dto.ClaimParams) error {
	return f.err
}

func (f *fakeJobs) Nack(context.Context, dto.NackParams) (dto.NackResult, error) {
	return dto.NackResult{}, f.err
}

func (f *fakeJobs) Heartbeat(_ context.Context, _ dto.ClaimParams, lease time.Duration) (time.Time, error) {
	f.lease = lease
	return time.Unix(100, 0).Add(lease), f.err
}

func TestHeartbeat(t *testing.T) {
	const id = "9ec1730d-b011-44ae-a2db-bd20f6ec1ec8"
	jobs := &fakeJobs{}
	s := New(jobs, 45*time.Second)
	for seconds, want := range map[int32]time.Duration{0: 45 * time.Second, 10: 10 * time.Second} {
		resp, err := s.Heartbeat(t.Context(), &jobqv1.HeartbeatRequest{JobId: id, ClaimToken: id, LeaseSeconds: seconds})
		if err != nil || jobs.lease != want || !resp.LeaseExpiresAt.AsTime().Equal(time.Unix(100, 0).Add(want)) {
			t.Fatalf("lease_seconds=%d: got %v, %v", seconds, resp, err)
		}
	}
}

func TestHeartbeatRejectsInvalidRequests(t *testing.T) {
	const id = "9ec1730d-b011-44ae-a2db-bd20f6ec1ec8"
	s := New(nil, time.Minute)
	for field, req := range map[string]*jobqv1.HeartbeatRequest{
		"request":       nil,
		"job_id":        {JobId: "bad", ClaimToken: id},
		"claim_token":   {JobId: id, ClaimToken: "bad"},
		"lease_seconds": {JobId: id, ClaimToken: id, LeaseSeconds: -1},
	} {
		_, err := s.Heartbeat(t.Context(), req)
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(status.Convert(err).Message(), field) {
			t.Errorf("%s: expected field-specific InvalidArgument, got %v", field, err)
		}
	}
}

func TestNackRejectsInvalidRequests(t *testing.T) {
	const id = "9ec1730d-b011-44ae-a2db-bd20f6ec1ec8"
	s := New(nil, time.Minute)
	for field, req := range map[string]*jobqv1.NackRequest{
		"request":       nil,
		"job_id":        {JobId: "bad", ClaimToken: id},
		"claim_token":   {JobId: id},
		"error_message": {JobId: id, ClaimToken: id, ErrorMessage: "bad\x00message"},
	} {
		_, err := s.Nack(t.Context(), req)
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(status.Convert(err).Message(), field) {
			t.Errorf("%s: expected field-specific InvalidArgument, got %v", field, err)
		}
	}
}

func TestAckRejectsInvalidRequests(t *testing.T) {
	const id = "9ec1730d-b011-44ae-a2db-bd20f6ec1ec8"
	s := New(nil, time.Minute)
	for field, req := range map[string]*jobqv1.AckRequest{
		"request":     nil,
		"job_id":      {JobId: "invalid", ClaimToken: id},
		"claim_token": {JobId: id, ClaimToken: "invalid"},
	} {
		_, err := s.Ack(t.Context(), req)
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(status.Convert(err).Message(), field) {
			t.Errorf("%s: expected field-specific InvalidArgument, got %v", field, err)
		}
	}
}

func TestEnqueueRejectsInvalidRequests(t *testing.T) {
	s := New(nil, time.Minute) // Invalid requests must never reach the repository.
	for field, req := range map[string]*jobqv1.EnqueueRequest{
		"request":      nil,
		"type":         {Type: " \t"},
		"max_attempts": {Type: "test", MaxAttempts: -1},
		"queue":        {Type: "test", Queue: "bad\x00name"},
		"run_at":       {Type: "test", RunAt: &timestamppb.Timestamp{Nanos: -1}},
		"payload":      {Type: "test", Payload: &structpb.Struct{Fields: map[string]*structpb.Value{"bad": {}}}},
	} {
		_, err := s.Enqueue(t.Context(), req)
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(status.Convert(err).Message(), field) {
			t.Errorf("%s: expected field-specific InvalidArgument, got %v", field, err)
		}
	}
}

func TestDequeueRejectsInvalidRequests(t *testing.T) {
	s := New(nil, time.Minute)
	for field, req := range map[string]*jobqv1.DequeueRequest{
		"request":       nil,
		"queues[1]":     {Queues: []string{"email", " "}},
		"lease_seconds": {LeaseSeconds: -1},
	} {
		_, err := s.Dequeue(t.Context(), req)
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(status.Convert(err).Message(), field) {
			t.Errorf("%s: expected field-specific InvalidArgument, got %v", field, err)
		}
	}
}

func TestDequeueEmpty(t *testing.T) {
	jobs := &fakeJobs{err: repository.ErrNoJob}
	s := New(jobs, 45*time.Second)
	for seconds, want := range map[int32]time.Duration{0: 45 * time.Second, 3: 3 * time.Second} {
		resp, err := s.Dequeue(t.Context(), &jobqv1.DequeueRequest{LeaseSeconds: seconds})
		if err != nil || resp == nil || resp.Job != nil || resp.ClaimToken != "" || resp.LeaseExpiresAt != nil {
			t.Fatalf("expected empty response, got %v, %v", resp, err)
		}
		if jobs.lease != want {
			t.Errorf("lease_seconds=%d: got %v, want %v", seconds, jobs.lease, want)
		}
	}
}

func TestEnqueueErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{errors.New("query failed"), codes.Internal},
		{context.Canceled, codes.Canceled},
		{context.DeadlineExceeded, codes.DeadlineExceeded},
	} {
		s := New(&fakeJobs{err: fmt.Errorf("private detail: %w", tc.err)}, time.Minute)
		_, err := s.Enqueue(t.Context(), &jobqv1.EnqueueRequest{Type: "test"})
		if status.Code(err) != tc.code || strings.Contains(err.Error(), "private detail") {
			t.Errorf("expected sanitized %v, got %v", tc.code, err)
		}
	}
}
