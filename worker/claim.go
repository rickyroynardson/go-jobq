package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func process(ctx context.Context, client jobqv1.JobQueueServiceClient, claim *jobqv1.DequeueResponse, lease time.Duration, start time.Time, handle Handler) error {
	id, token := claim.Job.Id, claim.ClaimToken
	if id == "" || token == "" || !claim.LeaseExpiresAt.IsValid() {
		return errors.New("worker: incomplete claim")
	}
	if ctx.Err() != nil || time.Since(start) >= lease {
		return errors.New("worker: claim no longer usable")
	}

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
	defer func() {
		if recover() != nil {
			slog.ErrorContext(ctx, "worker handler panicked", "job_id", job.Id)
			err = errors.New("handler panicked")
		}
	}()
	return handle(ctx, job)
}
