package server

import (
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestJobMetrics(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t)
	reader := metric.NewManualReader()
	provider := metric.NewMeterProvider(metric.WithReader(reader))
	defer provider.Shutdown(ctx)
	s := New(repository.NewJobRepository(pool), time.Minute)
	s.metrics = newJobMetrics(provider.Meter("test"))
	enqueue := func(limit int32) {
		t.Helper()
		if _, err := s.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "test", MaxAttempts: limit}); err != nil {
			t.Fatal(err)
		}
	}
	poll := func() *jobqv1.DequeueResponse {
		t.Helper()
		resp, err := s.Dequeue(ctx, &jobqv1.DequeueRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	update := func(query string) {
		t.Helper()
		if _, err := pool.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}

	for i := range 2 {
		resp, err := s.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "test", MaxAttempts: 2, IdempotencyKey: "same"})
		if err != nil || resp.Deduplicated != (i == 1) {
			t.Fatalf("enqueue %d: %v, %v", i, resp, err)
		}
	}
	// Simulate scheduled delivery and retry without sleeping.
	update(`UPDATE jobs SET created_at = now() - interval '1 day', run_at = now()`)
	first := poll()
	nack := &jobqv1.NackRequest{JobId: first.Job.Id, ClaimToken: first.ClaimToken}
	if _, err := s.Nack(ctx, nack); err != nil {
		t.Fatal(err)
	}
	update(`UPDATE jobs SET run_at = now()`)
	second := poll()
	if _, err := s.Nack(ctx, nack); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale nack: %v", err)
	}
	nack.ClaimToken = second.ClaimToken
	if _, err := s.Nack(ctx, nack); err != nil {
		t.Fatal(err)
	}

	// Clean up two expired final attempts on an empty poll, exactly once.
	for range 2 {
		enqueue(1)
		if poll().Job == nil {
			t.Fatal("missing claim")
		}
	}
	update(`UPDATE jobs SET lease_expires_at = now() WHERE state = 'running'`)
	if poll().Job != nil || poll().Job != nil {
		t.Fatal("unexpected redelivery")
	}

	enqueue(2)
	poll()
	update(`UPDATE jobs SET created_at = now() - interval '1 day', run_at = now() - interval '1 hour',
		lease_expires_at = now() - interval '2 seconds' WHERE state = 'running'`)
	recovered := poll()
	if _, err := s.Heartbeat(ctx, &jobqv1.HeartbeatRequest{JobId: recovered.Job.Id, ClaimToken: recovered.ClaimToken}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(ctx, &jobqv1.AckRequest{JobId: recovered.Job.Id, ClaimToken: recovered.ClaimToken}); err != nil {
		t.Fatal(err)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{
		"jobq.jobs.enqueued": 4, "jobq.jobs.deduplicated": 1, "jobq.jobs.claimed": 6, "jobq.jobs.retried": 1,
		"jobq.jobs.failed": 3, "jobq.jobs.succeeded": 1, "jobq.heartbeats": 1, "jobq.claims.lost": 1,
	}
	var gotWait bool
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "jobq.queue.wait.duration" {
				points := m.Data.(metricdata.Histogram[float64]).DataPoints
				gotWait = m.Unit == "s" && len(points) == 1 && points[0].Count == 6 &&
					points[0].Sum >= 2 && points[0].Sum < 3600
				continue
			}
			points := m.Data.(metricdata.Sum[int64]).DataPoints
			if len(points) != 1 || points[0].Value != want[m.Name] {
				t.Errorf("%s: got %v, want %d", m.Name, points, want[m.Name])
			} else if m.Name == "jobq.claims.lost" {
				op, ok := points[0].Attributes.Value("operation")
				if !ok || op.AsString() != "nack" || points[0].Attributes.Len() != 1 {
					t.Errorf("unexpected claim attributes: %v", points[0].Attributes)
				}
			} else if points[0].Attributes.Len() != 0 {
				t.Errorf("unexpected attributes on %s", m.Name)
			}
			delete(want, m.Name)
		}
	}
	if len(want) != 0 || !gotWait {
		t.Fatalf("missing counters: %v, correct queue wait: %v", want, gotWait)
	}
}
