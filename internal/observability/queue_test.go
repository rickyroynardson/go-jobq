package observability

import (
	"context"
	"errors"
	"maps"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

func TestQueueSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := metric.NewManualReader()
		provider := metric.NewMeterProvider(metric.WithReader(reader))
		defer provider.Shutdown(t.Context())
		collect := func() map[string]float64 {
			t.Helper()
			var data metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &data); err != nil {
				t.Fatal(err)
			}
			got := map[string]float64{}
			for _, scope := range data.ScopeMetrics {
				for _, m := range scope.Metrics {
					switch g := m.Data.(type) {
					case metricdata.Gauge[int64]:
						got[m.Name] = float64(g.DataPoints[0].Value)
					case metricdata.Gauge[float64]:
						got[m.Name] = g.DataPoints[0].Value
					}
				}
			}
			return got
		}

		var calls atomic.Int32
		stop, err := StartQueueStats(t.Context(), provider.Meter("test"), func(ctx context.Context) (dto.QueueStats, error) {
			switch calls.Add(1) {
			case 1:
				return dto.QueueStats{}, errors.New("unavailable")
			case 2:
				return dto.QueueStats{Depth: 9, Ready: 7, Scheduled: 3, Running: 4, Expired: 2, Failed: 1, OldestReadySeconds: 6.5}, nil
			case 4:
				return dto.QueueStats{}, nil
			default:
				<-ctx.Done()
				return dto.QueueStats{}, ctx.Err()
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		synctest.Wait()
		if got := collect(); calls.Load() != 1 || len(got) != 0 {
			t.Fatalf("before first success: calls=%d gauges=%v", calls.Load(), got)
		}
		time.Sleep(15 * time.Second)
		synctest.Wait()
		want := map[string]float64{
			"jobq.queue.depth": 9, "jobq.queue.ready": 7, "jobq.queue.scheduled": 3,
			"jobq.queue.running": 4, "jobq.queue.expired": 2, "jobq.queue.failed": 1,
			"jobq.queue.oldest_ready.age": 6.5, "jobq.queue.snapshot.age": 0,
		}
		if got := collect(); !maps.Equal(got, want) {
			t.Fatalf("first snapshot: %v", got)
		}
		time.Sleep(21 * time.Second) // Third refresh has timed out.
		synctest.Wait()
		want["jobq.queue.snapshot.age"] = 21
		if got := collect(); calls.Load() != 3 || !maps.Equal(got, want) {
			t.Fatalf("stale snapshot: calls=%d gauges=%v", calls.Load(), got)
		}
		time.Sleep(9 * time.Second)
		synctest.Wait()
		for name := range want {
			want[name] = 0
		}
		if got := collect(); !maps.Equal(got, want) {
			t.Fatalf("recovered empty queue: %v", got)
		}
		time.Sleep(15 * time.Second)
		synctest.Wait()
		start := time.Now()
		stop()
		time.Sleep(time.Minute)
		if calls.Load() != 5 || time.Since(start) != time.Minute {
			t.Fatal("stop did not cancel the in-flight query and halt polling immediately")
		}
	})
}
