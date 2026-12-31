package producer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/rickyroynardson/go-jobq/internal/dto"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

// Job describes work to enqueue. Only Type is required.
type Job struct {
	IdempotencyKey string // Optional. Reuse within a queue and type to retry the same submission.
	Type           string
	Queue          string    // Empty selects the server's default queue.
	Payload        any       // A JSON object, such as a struct or map. Nil means {}.
	RunAt          time.Time // Zero means immediately, using the server's clock.
	MaxAttempts    int32     // Includes the initial delivery. Zero uses the server default.
}

type Producer struct {
	client jobqv1.JobQueueServiceClient
}

// New creates a producer that can be shared across goroutines.
func New(client jobqv1.JobQueueServiceClient) *Producer {
	return &Producer{client: client}
}

// Enqueue submits a job once and returns the stored job. If the response is
// lost, the server may have accepted the job even though Enqueue returned an error.
func (p *Producer) Enqueue(ctx context.Context, job Job) (_ *jobqv1.Job, err error) {
	ctx, span := otel.Tracer("github.com/rickyroynardson/go-jobq/producer").Start(ctx, "jobq.publish",
		trace.WithSpanKind(trace.SpanKindProducer))
	defer func() {
		if err != nil {
			span.SetStatus(codes.Error, "enqueue failed")
		}
		span.End()
	}()
	if p.client == nil {
		return nil, errors.New("producer: client is required")
	}
	params := dto.EnqueueParams{
		Type: job.Type, Queue: job.Queue, MaxAttempts: job.MaxAttempts, IdempotencyKey: job.IdempotencyKey,
	}
	if err := params.Validate(); err != nil {
		return nil, fmt.Errorf("producer: %w", err)
	}
	req := &jobqv1.EnqueueRequest{
		Type: job.Type, Queue: job.Queue, MaxAttempts: job.MaxAttempts, IdempotencyKey: job.IdempotencyKey,
	}
	if !job.RunAt.IsZero() {
		req.RunAt = timestamppb.New(job.RunAt)
		if err := req.RunAt.CheckValid(); err != nil {
			return nil, fmt.Errorf("producer: run_at: %w", err)
		}
	}
	if job.Payload != nil {
		data, err := json.Marshal(job.Payload)
		if err != nil {
			return nil, fmt.Errorf("producer: marshal payload: %w", err)
		}
		req.Payload = &structpb.Struct{}
		if err := req.Payload.UnmarshalJSON(data); err != nil {
			return nil, fmt.Errorf("producer: payload must be a JSON object: %w", err)
		}
	}
	resp, err := p.client.Enqueue(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.GetJob() == nil {
		return nil, errors.New("producer: missing job in enqueue response")
	}
	span.SetAttributes(attribute.String("jobq.job.id", resp.Job.Id), attribute.Bool("jobq.deduplicated", resp.Deduplicated))
	return resp.Job, nil
}
