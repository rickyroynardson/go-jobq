package observability

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

type queueSnapshot struct {
	dto.QueueStats
	collected time.Time
}

// StartQueueStats registers gauges for the meter's lifetime. Stop the refresh
// loop before closing the pool; the final export can still read the snapshot.
func StartQueueStats(ctx context.Context, meter metric.Meter, fetch func(context.Context) (dto.QueueStats, error)) (stop func(), err error) {
	var latest atomic.Pointer[queueSnapshot]
	if err := registerQueueGauges(meter, &latest); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for ctx.Err() == nil {
			query, cancelQuery := context.WithTimeout(ctx, 5*time.Second)
			stats, err := fetch(query)
			cancelQuery()
			if err == nil {
				latest.Store(&queueSnapshot{stats, time.Now()})
			} else if ctx.Err() == nil {
				slog.WarnContext(ctx, "queue stats refresh failed")
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}, nil
}

func registerQueueGauges(meter metric.Meter, latest *atomic.Pointer[queueSnapshot]) error {
	var instruments []metric.Observable
	var errs []error
	count := func(name, description string) metric.Int64ObservableGauge {
		g, err := meter.Int64ObservableGauge("jobq.queue."+name, metric.WithDescription(description))
		if err != nil {
			errs = append(errs, err)
		}
		instruments = append(instruments, g)
		return g
	}
	depth := count("depth", "Queued jobs including scheduled jobs")
	ready := count("ready", "Eligible jobs including reclaimable leases")
	scheduled := count("scheduled", "Queued jobs with a future run time")
	running := count("running", "Jobs with active leases")
	expired := count("expired", "Expired leases awaiting recovery or cleanup")
	failed := count("failed", "Jobs in the failed state")
	if err := errors.Join(errs...); err != nil {
		return err
	}
	oldest, err := meter.Float64ObservableGauge("jobq.queue.oldest_ready.age", metric.WithUnit("s"),
		metric.WithDescription("Age of the oldest eligible attempt at collection"))
	if err != nil {
		return err
	}
	age, err := meter.Float64ObservableGauge("jobq.queue.snapshot.age", metric.WithUnit("s"),
		metric.WithDescription("Time since the last successful queue stats refresh"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		s := latest.Load()
		if s == nil {
			return nil // No successful query yet; zero would imply an empty queue.
		}
		o.ObserveInt64(depth, s.Depth)
		o.ObserveInt64(ready, s.Ready)
		o.ObserveInt64(scheduled, s.Scheduled)
		o.ObserveInt64(running, s.Running)
		o.ObserveInt64(expired, s.Expired)
		o.ObserveInt64(failed, s.Failed)
		o.ObserveFloat64(oldest, s.OldestReadySeconds)
		o.ObserveFloat64(age, time.Since(s.collected).Seconds())
		return nil
	}, append(instruments, oldest, age)...)
	return err
}
