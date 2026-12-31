package server

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

type jobMetrics struct {
	enqueued, claimed, succeeded, retried, failed metric.Int64Counter
	renewed, lost, deduplicated                   metric.Int64Counter
	wait                                          metric.Float64Histogram
}

func newJobMetrics(meter metric.Meter) jobMetrics {
	counter := func(name, description string) metric.Int64Counter {
		c, err := meter.Int64Counter(name, metric.WithDescription(description))
		if err != nil {
			otel.Handle(err)
			return noop.Int64Counter{}
		}
		return c
	}
	wait, err := meter.Float64Histogram("jobq.queue.wait.duration",
		metric.WithDescription("Time from attempt eligibility to claim"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.01, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 300))
	if err != nil {
		otel.Handle(err)
		wait = noop.Float64Histogram{}
	}
	return jobMetrics{
		enqueued:     counter("jobq.jobs.enqueued", "Jobs created for delivery"),
		deduplicated: counter("jobq.jobs.deduplicated", "Enqueue requests that reused an existing job"),
		claimed:      counter("jobq.jobs.claimed", "Attempts claimed, including redeliveries"),
		succeeded:    counter("jobq.jobs.succeeded", "Jobs acknowledged"),
		retried:      counter("jobq.jobs.retried", "Retries scheduled by Nack"),
		failed:       counter("jobq.jobs.failed", "Jobs exhausted by Nack or final lease expiry"),
		renewed:      counter("jobq.heartbeats", "Successful lease renewals"),
		lost:         counter("jobq.claims.lost", "Operations rejected for inactive claims"),
		wait:         wait,
	}
}
