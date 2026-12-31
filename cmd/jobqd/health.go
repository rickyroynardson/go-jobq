package main

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

type readiness struct {
	*health.Server
	services []string
	draining context.Context
	drain    context.CancelFunc
}

func newReadiness(admin bool) *readiness {
	ctx, cancel := context.WithCancel(context.Background())
	h := &readiness{
		Server:   health.NewServer(),
		services: []string{"", "readiness", jobqv1.JobQueueService_ServiceDesc.ServiceName},
		draining: ctx,
		drain:    cancel,
	}
	if admin {
		h.services = append(h.services, jobqv1.JobAdminService_ServiceDesc.ServiceName)
	}
	h.SetServingStatus("liveness", healthpb.HealthCheckResponse_SERVING)
	// store.NewPool already pinged PostgreSQL before we opened the listener.
	h.setReady(true)
	return h
}

func (h *readiness) setReady(ready bool) {
	status := healthpb.HealthCheckResponse_NOT_SERVING
	if ready {
		status = healthpb.HealthCheckResponse_SERVING
	}
	for _, service := range h.services {
		h.SetServingStatus(service, status)
	}
}

// Export the same cached decision as Health/Check without another pool ping.
func (h *readiness) registerMetric(meter metric.Meter) error {
	_, err := meter.Int64ObservableGauge("jobqd.ready",
		metric.WithDescription("Whether this replica is ready to serve queue RPCs"),
		metric.WithInt64Callback(func(ctx context.Context, observer metric.Int64Observer) error {
			res, err := h.Check(ctx, &healthpb.HealthCheckRequest{Service: "readiness"})
			if err != nil {
				return err
			}
			var ready int64
			if res.Status == healthpb.HealthCheckResponse_SERVING {
				ready = 1
			}
			observer.Observe(ready)
			return nil
		}))
	return err
}

// Share one bounded probe across all clients, including streaming watchers.
func (h *readiness) monitor(ctx context.Context, ping func(context.Context) error) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				probe, stop := context.WithTimeout(ctx, 2*time.Second)
				err := ping(probe)
				stop()
				if ctx.Err() == nil {
					h.setReady(err == nil)
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func (h *readiness) Shutdown() {
	h.Server.Shutdown()
	h.drain()
}

// The standard health server keeps Watch open after Shutdown. End each
// subscription after its final status so GracefulStop can drain unary RPCs.
func (h *readiness) Watch(req *healthpb.HealthCheckRequest, stream healthpb.Health_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(h.draining, cancel)
	defer stop()
	w := &healthWatch{Health_WatchServer: stream, ctx: ctx}
	err := h.Server.Watch(req, w)
	if h.draining.Err() != nil && stream.Context().Err() == nil {
		if w.last != healthpb.HealthCheckResponse_NOT_SERVING {
			return stream.Send(&healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_NOT_SERVING})
		}
		return nil
	}
	return err
}

type healthWatch struct {
	healthpb.Health_WatchServer
	ctx  context.Context
	last healthpb.HealthCheckResponse_ServingStatus
}

func (w *healthWatch) Context() context.Context { return w.ctx }

func (w *healthWatch) Send(resp *healthpb.HealthCheckResponse) error {
	w.last = resp.Status
	return w.Health_WatchServer.Send(resp)
}
