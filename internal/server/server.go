package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/rickyroynardson/go-jobq/internal/dto"
	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

// JobRepository defines the job operations used by the gRPC handlers.
type JobRepository interface {
	Enqueue(ctx context.Context, p dto.EnqueueParams) (dto.EnqueueResult, error)
	Dequeue(ctx context.Context, queues []string, lease time.Duration) (dto.DequeueResult, error)
	Ack(ctx context.Context, p dto.ClaimParams) error
	Nack(ctx context.Context, p dto.NackParams) (dto.NackResult, error)
	Heartbeat(ctx context.Context, claim dto.ClaimParams, lease time.Duration) (time.Time, error)
}

type Server struct {
	jobqv1.UnimplementedJobQueueServiceServer

	jobs         JobRepository
	defaultLease time.Duration
	metrics      jobMetrics
}

func New(jobs JobRepository, defaultLease time.Duration) *Server {
	return &Server{jobs: jobs, defaultLease: defaultLease, metrics: newJobMetrics(otel.Meter("jobqd"))}
}

// Enqueue returns the new job or the current job for a reused idempotency key.
func (s *Server) Enqueue(ctx context.Context, req *jobqv1.EnqueueRequest) (*jobqv1.EnqueueResponse, error) {
	params, err := parseEnqueue(req)
	if err != nil {
		return nil, err
	}

	// Persist only the enqueue span identity, never baggage or tracestate.
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	params.EnqueueTraceparent = carrier.Get("traceparent")
	result, err := s.jobs.Enqueue(ctx, params)
	if err != nil {
		return nil, rpcError(ctx, "enqueue", err)
	}

	job := result.Job
	if result.Deduplicated {
		s.metrics.deduplicated.Add(ctx, 1)
		slog.DebugContext(ctx, "job enqueue deduplicated", "job_id", job.ID, "queue", job.Queue, "job_type", job.Type)
	} else {
		s.metrics.enqueued.Add(ctx, 1)
		slog.DebugContext(ctx, "job enqueued", "job_id", job.ID, "queue", job.Queue,
			"job_type", job.Type, "run_at", job.RunAt, "max_attempts", job.MaxAttempts)
	}
	pb, err := toProtoJob(job)
	if err != nil {
		return nil, rpcError(ctx, "encode job", err)
	}
	return &jobqv1.EnqueueResponse{Job: pb, Deduplicated: result.Deduplicated}, nil
}

// Dequeue claims the next ready job, if any. A nil job in the response
// means nothing was ready.
func (s *Server) Dequeue(ctx context.Context, req *jobqv1.DequeueRequest) (*jobqv1.DequeueResponse, error) {
	params, err := parseDequeue(req)
	if err != nil {
		return nil, err
	}

	lease := dto.LeaseDuration(params.LeaseSeconds, s.defaultLease)
	result, err := s.jobs.Dequeue(ctx, params.Queues, lease)
	if err != nil {
		return nil, rpcError(ctx, "dequeue", err)
	}
	if result.ExpiredFinalAttempts > 0 {
		s.metrics.failed.Add(ctx, result.ExpiredFinalAttempts)
	}
	claim := result.Claim
	if claim == nil {
		return &jobqv1.DequeueResponse{}, nil
	}

	s.metrics.claimed.Add(ctx, 1)
	s.metrics.wait.Record(ctx, claim.Job.UpdatedAt.Sub(claim.ReadyAt).Seconds())
	slog.DebugContext(ctx, "job claimed", "job_id", claim.Job.ID, "queue", claim.Job.Queue,
		"job_type", claim.Job.Type, "attempt", claim.Job.Attempts, "max_attempts", claim.Job.MaxAttempts,
		"lease_expires_at", claim.LeaseExpiresAt)
	pb, err := toProtoJob(claim.Job)
	if err != nil {
		return nil, rpcError(ctx, "encode job", err)
	}
	return &jobqv1.DequeueResponse{
		EnqueueTraceparent: claim.EnqueueTraceparent,
		Job:                pb,
		ClaimToken:         claim.Token,
		LeaseExpiresAt:     timestamppb.New(claim.LeaseExpiresAt),
	}, nil
}

func (s *Server) Ack(ctx context.Context, req *jobqv1.AckRequest) (*jobqv1.AckResponse, error) {
	params, err := parseAck(req)
	if err != nil {
		return nil, err
	}
	err = s.jobs.Ack(ctx, params)
	if err != nil {
		return nil, s.claimError(ctx, "ack", params.JobID, err)
	}
	s.metrics.succeeded.Add(ctx, 1)
	slog.DebugContext(ctx, "job acknowledged", "job_id", params.JobID)
	return &jobqv1.AckResponse{}, nil
}

func (s *Server) Nack(ctx context.Context, req *jobqv1.NackRequest) (*jobqv1.NackResponse, error) {
	params, err := parseNack(req)
	if err != nil {
		return nil, err
	}
	result, err := s.jobs.Nack(ctx, params)
	if err != nil {
		return nil, s.claimError(ctx, "nack", params.JobID, err)
	}
	resp := &jobqv1.NackResponse{State: toProtoState(result.State)}
	if result.NextRunAt != nil {
		s.metrics.retried.Add(ctx, 1)
		resp.NextRunAt = timestamppb.New(*result.NextRunAt)
		slog.WarnContext(ctx, "job retry scheduled", "job_id", params.JobID,
			"attempt", result.Attempts, "max_attempts", result.MaxAttempts, "next_run_at", *result.NextRunAt)
	} else if result.State == "failed" {
		s.metrics.failed.Add(ctx, 1)
		slog.ErrorContext(ctx, "job attempts exhausted", "job_id", params.JobID,
			"attempt", result.Attempts, "max_attempts", result.MaxAttempts)
	}
	return resp, nil
}

func (s *Server) Heartbeat(ctx context.Context, req *jobqv1.HeartbeatRequest) (*jobqv1.HeartbeatResponse, error) {
	params, err := parseHeartbeat(req)
	if err != nil {
		return nil, err
	}
	lease := dto.LeaseDuration(params.LeaseSeconds, s.defaultLease)
	deadline, err := s.jobs.Heartbeat(ctx, params.ClaimParams, lease)
	if err != nil {
		return nil, s.claimError(ctx, "heartbeat", params.JobID, err)
	}
	s.metrics.renewed.Add(ctx, 1)
	return &jobqv1.HeartbeatResponse{LeaseExpiresAt: timestamppb.New(deadline)}, nil
}

func (s *Server) claimError(ctx context.Context, op, jobID string, err error) error {
	if errors.Is(err, repository.ErrClaimLost) {
		s.metrics.lost.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", op)))
		slog.WarnContext(ctx, "job claim lost", "job_id", jobID, "operation", op)
		return status.Error(codes.FailedPrecondition, "claim is no longer active")
	}
	return rpcError(ctx, op, err)
}

func rpcError(ctx context.Context, op string, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if errors.Is(err, context.Canceled) {
		return status.FromContextError(context.Canceled).Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(context.DeadlineExceeded).Err()
	}
	// Database error messages may contain job data.
	var sqlErr interface{ SQLState() string }
	if errors.As(err, &sqlErr) {
		slog.ErrorContext(ctx, "job request failed", "operation", op, "sqlstate", sqlErr.SQLState())
	} else {
		slog.ErrorContext(ctx, "job request failed", "operation", op, "error_type", fmt.Sprintf("%T", err))
	}
	return status.Error(codes.Internal, op+" failed")
}

func toProtoJob(j dto.Job) (*jobqv1.Job, error) {
	payload := &structpb.Struct{}
	if err := payload.UnmarshalJSON(j.Payload); err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}

	return &jobqv1.Job{
		Id:          j.ID,
		Queue:       j.Queue,
		Type:        j.Type,
		Payload:     payload,
		State:       toProtoState(j.State),
		RunAt:       timestamppb.New(j.RunAt),
		CreatedAt:   timestamppb.New(j.CreatedAt),
		UpdatedAt:   timestamppb.New(j.UpdatedAt),
		Attempts:    j.Attempts,
		MaxAttempts: j.MaxAttempts,
		LastError:   j.LastError,
	}, nil
}

func toProtoState(state string) jobqv1.JobState {
	switch state {
	case "queued":
		return jobqv1.JobState_JOB_STATE_QUEUED
	case "running":
		return jobqv1.JobState_JOB_STATE_RUNNING
	case "succeeded":
		return jobqv1.JobState_JOB_STATE_SUCCEEDED
	case "failed":
		return jobqv1.JobState_JOB_STATE_FAILED
	default:
		return jobqv1.JobState_JOB_STATE_UNSPECIFIED
	}
}
