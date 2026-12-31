package server

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/rickyroynardson/go-jobq/internal/dto"
	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

type FailedJobRepository interface {
	ListFailedJobs(context.Context, dto.ListFailedParams) (dto.FailedPage, error)
	RetryFailedJob(context.Context, dto.FailureRef) error
}

type Admin struct {
	jobqv1.UnimplementedJobAdminServiceServer
	jobs FailedJobRepository
}

func NewAdmin(jobs FailedJobRepository) *Admin {
	return &Admin{jobs: jobs}
}

func parseFailure(ref *jobqv1.FailureRef) (dto.FailureRef, error) {
	if ref == nil || !ref.FailedAt.IsValid() || ref.FailedAt.Nanos%1000 != 0 {
		return dto.FailureRef{}, status.Error(codes.InvalidArgument, "a failure with a valid microsecond failed_at is required")
	}
	p := dto.FailureRef{JobID: ref.JobId, FailedAt: ref.FailedAt.AsTime()}
	if err := p.Validate(); err != nil {
		return dto.FailureRef{}, validationError(err)
	}
	return p, nil
}

func protoFailure(ref dto.FailureRef) *jobqv1.FailureRef {
	return &jobqv1.FailureRef{JobId: ref.JobID, FailedAt: timestamppb.New(ref.FailedAt)}
}

func (a *Admin) ListFailedJobs(ctx context.Context, req *jobqv1.ListFailedJobsRequest) (*jobqv1.ListFailedJobsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	p := dto.ListFailedParams{Queue: req.Queue, PageSize: req.PageSize}
	if req.After != nil {
		after, err := parseFailure(req.After)
		if err != nil {
			return nil, err
		}
		p.After = &after
	}
	if err := p.Validate(); err != nil {
		return nil, validationError(err)
	}
	page, err := a.jobs.ListFailedJobs(ctx, p)
	if err != nil {
		return nil, rpcError(ctx, "list failed jobs", err)
	}
	resp := &jobqv1.ListFailedJobsResponse{}
	for _, job := range page.Jobs {
		resp.Jobs = append(resp.Jobs, &jobqv1.FailedJob{
			Failure: protoFailure(job.Failure), Queue: job.Queue, Type: job.Type,
			Attempts: job.Attempts, MaxAttempts: job.MaxAttempts, LastError: job.LastError,
		})
	}
	if page.NextAfter != nil {
		resp.NextAfter = protoFailure(*page.NextAfter)
	}
	return resp, nil
}

func (a *Admin) RetryFailedJob(ctx context.Context, req *jobqv1.RetryFailedJobRequest) (*jobqv1.RetryFailedJobResponse, error) {
	ref, err := parseFailure(req.GetFailure())
	if err != nil {
		return nil, err
	}
	err = a.jobs.RetryFailedJob(ctx, ref)
	if errors.Is(err, repository.ErrFailureChanged) {
		return nil, status.Error(codes.FailedPrecondition, "job is missing or no longer has this failure")
	}
	if err != nil {
		return nil, rpcError(ctx, "retry failed job", err)
	}
	slog.InfoContext(ctx, "failed job requeued", "job_id", ref.JobID, "failed_at", ref.FailedAt)
	return &jobqv1.RetryFailedJobResponse{}, nil
}
