package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

const cleanupBatch = 500

func startCleanup(ctx context.Context, keep dto.Retention, prune func(context.Context, dto.Retention, int) (dto.PrunedJobs, error)) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	slog.Info("job cleanup enabled", "succeeded_retention", keep.Succeeded, "failed_retention", keep.Failed)
	go func() {
		defer close(done)
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			query, stop := context.WithTimeout(ctx, 5*time.Second)
			deleted, err := prune(query, keep, cleanupBatch)
			stop()
			delay := time.Minute
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("job cleanup failed", "retry_in", delay)
				}
			} else if deleted.Succeeded+deleted.Failed > 0 {
				slog.Info("jobs deleted", "succeeded", deleted.Succeeded, "failed", deleted.Failed)
				// Drain a backlog without keeping a connection continuously busy.
				if deleted.Succeeded == cleanupBatch || deleted.Failed == cleanupBatch {
					delay = time.Second
				}
			}
			timer.Reset(delay)
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
