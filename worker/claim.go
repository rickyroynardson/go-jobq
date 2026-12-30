package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

const traceScope = "github.com/rickyroynardson/go-jobq/worker"

func startAttempt(ctx context.Context, claim *jobqv1.DequeueResponse) (context.Context, trace.Span) {
	opts := []trace.SpanStartOption{
		trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("jobq.job.id", claim.Job.Id),
			attribute.Int64("jobq.job.attempt", int64(claim.Job.Attempts))),
	}
	// Extract in isolation: an invalid header must not link the polling context.
	if parent := claim.EnqueueTraceparent; parent != "" {
		origin := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": parent})
		if sc := trace.SpanContextFromContext(origin); sc.IsValid() {
			opts = append(opts, trace.WithLinks(trace.Link{SpanContext: sc}))
		}
	}
	return otel.Tracer(traceScope).Start(ctx, "jobq.process", opts...)
}

func process(ctx context.Context, client jobqv1.JobQueueServiceClient, claim *jobqv1.DequeueResponse, lease time.Duration, start time.Time, handle Handler) (processErr error) {
	id, token := claim.Job.Id, claim.ClaimToken
	if id == "" || token == "" || !claim.LeaseExpiresAt.IsValid() {
		return errors.New("worker: incomplete claim")
	}
	if ctx.Err() != nil || time.Since(start) >= lease {
		return errors.New("worker: claim no longer usable")
	}

	ctx, span := startAttempt(ctx, claim)
	defer func() {
		if processErr != nil {
			span.SetStatus(codes.Error, "attempt interrupted or settlement failed")
		}
		span.End()
	}()
	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- invoke(jobCtx, handle, claim.Job) }()

	// Measure from the RPC start, so network latency consumes part of the
	// lease and we don't have to compare the worker and database clocks.
	heartbeat := &jobqv1.HeartbeatRequest{JobId: id, ClaimToken: token, LeaseSeconds: int32(lease / time.Second)}
	timer := time.NewTimer(time.Until(start.Add(lease / 3)))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			<-result
			return ctx.Err()
		case err := <-result:
			if ctx.Err() != nil || time.Since(start) >= lease {
				return errors.New("worker: claim ended before completion")
			}
			rpc, stop := context.WithTimeout(ctx, min(lease-time.Since(start), 10*time.Second))
			defer stop()
			if err == nil {
				_, err = client.Ack(rpc, &jobqv1.AckRequest{JobId: id, ClaimToken: token})
				return err
			}
			span.SetStatus(codes.Error, "handler failed")
			_, err = client.Nack(rpc, &jobqv1.NackRequest{
				JobId: id, ClaimToken: token, ErrorMessage: strings.ReplaceAll(err.Error(), "\x00", ""),
			})
			return err
		case <-timer.C:
			next := time.Now()
			rpc, stop := context.WithTimeout(ctx, min(lease-time.Since(start), 10*time.Second))
			resp, err := client.Heartbeat(rpc, heartbeat)
			stop()
			if err == nil && !resp.GetLeaseExpiresAt().IsValid() {
				err = errors.New("missing renewal deadline")
			}
			if err != nil {
				cancel()
				<-result
				return fmt.Errorf("worker: heartbeat: %w", err)
			}
			start = next
			timer.Reset(time.Until(start.Add(lease / 3)))
		}
	}
}

func invoke(ctx context.Context, handle Handler, job *jobqv1.Job) (err error) {
	ctx, span := otel.Tracer(traceScope).Start(ctx, "jobq.handle")
	defer func() {
		if recover() != nil {
			slog.ErrorContext(ctx, "worker handler panicked", "job_id", job.Id)
			err = errors.New("handler panicked")
		}
		if err != nil {
			span.SetStatus(codes.Error, "handler failed")
		}
		span.End()
	}()
	return handle(ctx, job)
}
