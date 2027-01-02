package worker

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rickyroynardson/go-jobq/internal/backoff"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

// Handler returns nil to acknowledge a job or an error to request a retry.
// Error messages are stored by jobqd. Handlers must respect cancellation
// and tolerate redelivery, including after a lost Ack response.
type Handler func(context.Context, *jobqv1.Job) error

// Config's zero value runs one worker across all queues.
type Config struct {
	Queues          []string
	Concurrency     int           // Default 1.
	PollInterval    time.Duration // Empty poll delay and minimum error backoff. Default 1s.
	Lease           time.Duration // Whole seconds. Default 1m.
	ShutdownTimeout time.Duration // Grace period for active jobs. Default 30s.
}

func (c *Config) defaults() error {
	if c.Concurrency == 0 {
		c.Concurrency = 1
	}
	if c.PollInterval == 0 {
		c.PollInterval = time.Second
	}
	if c.Lease == 0 {
		c.Lease = time.Minute
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = 30 * time.Second
	}
	if c.Concurrency < 1 || c.PollInterval < 0 || c.ShutdownTimeout < 0 {
		return errors.New("worker: concurrency and intervals must be positive")
	}
	if c.Lease < time.Second || c.Lease%time.Second != 0 || c.Lease/time.Second > math.MaxInt32 {
		return errors.New("worker: lease must fit in positive int32 seconds")
	}
	for _, q := range c.Queues {
		if strings.TrimSpace(q) == "" || strings.ContainsRune(q, 0) {
			return errors.New("worker: invalid queue name")
		}
	}
	return nil
}

// Run polls until ctx is canceled. It stops polling immediately, then gives
// active handlers ShutdownTimeout to finish before canceling and joining them.
// The caller owns the client connection. RPC failures are logged and retried
// through subsequent polling; Run returns configuration errors to the caller.
func Run(ctx context.Context, client jobqv1.JobQueueServiceClient, cfg Config, handle Handler) error {
	if client == nil || handle == nil {
		return errors.New("worker: client and handler are required")
	}
	if err := cfg.defaults(); err != nil {
		return err
	}
	req := &jobqv1.DequeueRequest{
		Queues:       slices.Clone(cfg.Queues),
		LeaseSeconds: int32(cfg.Lease / time.Second),
	}
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	var workers sync.WaitGroup
	for range cfg.Concurrency {
		workers.Go(func() {
			failures := backoff.New(cfg.PollInterval, 30*time.Second)
			for ctx.Err() == nil {
				start := time.Now()
				poll, stop := context.WithTimeout(ctx, min(10*time.Second, cfg.Lease/2))
				resp, err := client.Dequeue(poll, req)
				stop()
				delay := cfg.PollInterval
				if err != nil {
					delay = failures.Next()
				} else {
					failures.Reset()
				}
				if err == nil && resp.GetJob() != nil {
					err = process(work, client, resp, cfg.Lease, start, handle)
					if err == nil {
						continue
					}
				}
				if err != nil && (ctx.Err() == nil || resp.GetJob() != nil) {
					slog.ErrorContext(ctx, "worker operation failed", "job_id", resp.GetJob().GetId(), "err", err, "next_poll_in", delay)
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		})
	}
	<-ctx.Done()
	timer := time.AfterFunc(cfg.ShutdownTimeout, cancel)
	defer timer.Stop()
	workers.Wait()
	return nil
}
