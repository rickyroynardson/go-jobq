package server

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/internal/dto"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func validationError(err error) error {
	var fieldErr dto.ValidationError
	if errors.As(err, &fieldErr) {
		return status.Error(codes.InvalidArgument, fieldErr.Error())
	}
	return status.Error(codes.Internal, "request validation failed")
}

func parseEnqueue(req *jobqv1.EnqueueRequest) (dto.EnqueueParams, error) {
	if req == nil {
		return dto.EnqueueParams{}, status.Error(codes.InvalidArgument, "request is required")
	}

	params := dto.EnqueueParams{
		Queue: req.Queue, Type: req.Type, MaxAttempts: req.MaxAttempts, IdempotencyKey: req.IdempotencyKey,
	}
	if req.RunAt != nil {
		if err := req.RunAt.CheckValid(); err != nil {
			return dto.EnqueueParams{}, status.Errorf(codes.InvalidArgument, "run_at: %v", err)
		}
		at := req.RunAt.AsTime()
		params.RunAt = &at
	}
	if req.Payload != nil {
		payload, err := req.Payload.MarshalJSON()
		if err != nil {
			return dto.EnqueueParams{}, status.Errorf(codes.InvalidArgument, "payload: %v", err)
		}
		params.Payload = payload
	}
	if err := params.Validate(); err != nil {
		return dto.EnqueueParams{}, validationError(err)
	}
	return params, nil
}

func parseDequeue(req *jobqv1.DequeueRequest) (dto.DequeueParams, error) {
	if req == nil {
		return dto.DequeueParams{}, status.Error(codes.InvalidArgument, "request is required")
	}
	params := dto.DequeueParams{Queues: req.Queues, LeaseSeconds: req.LeaseSeconds}
	if err := params.Validate(); err != nil {
		return dto.DequeueParams{}, validationError(err)
	}
	return params, nil
}

func parseAck(req *jobqv1.AckRequest) (dto.ClaimParams, error) {
	if req == nil {
		return dto.ClaimParams{}, status.Error(codes.InvalidArgument, "request is required")
	}
	params := dto.ClaimParams{JobID: req.JobId, ClaimToken: req.ClaimToken}
	if err := params.Validate(); err != nil {
		return dto.ClaimParams{}, validationError(err)
	}
	return params, nil
}

func parseHeartbeat(req *jobqv1.HeartbeatRequest) (dto.HeartbeatParams, error) {
	if req == nil {
		return dto.HeartbeatParams{}, status.Error(codes.InvalidArgument, "request is required")
	}
	params := dto.HeartbeatParams{
		ClaimParams:  dto.ClaimParams{JobID: req.JobId, ClaimToken: req.ClaimToken},
		LeaseSeconds: req.LeaseSeconds,
	}
	if err := params.Validate(); err != nil {
		return dto.HeartbeatParams{}, validationError(err)
	}
	return params, nil
}

func parseNack(req *jobqv1.NackRequest) (dto.NackParams, error) {
	if req == nil {
		return dto.NackParams{}, status.Error(codes.InvalidArgument, "request is required")
	}
	params := dto.NackParams{
		ClaimParams:  dto.ClaimParams{JobID: req.JobId, ClaimToken: req.ClaimToken},
		ErrorMessage: req.ErrorMessage,
	}
	if err := params.Validate(); err != nil {
		return dto.NackParams{}, validationError(err)
	}
	return params, nil
}
