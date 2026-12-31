package main

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/client"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestReadinessMetric(t *testing.T) {
	ctx := t.Context()
	reader := metric.NewManualReader()
	provider := metric.NewMeterProvider(metric.WithReader(reader))
	defer provider.Shutdown(ctx)
	h := newReadiness(false)
	if err := h.registerMetric(provider.Meter("test")); err != nil {
		t.Fatal(err)
	}
	check := func(want int64) {
		t.Helper()
		var data metricdata.ResourceMetrics
		if err := reader.Collect(ctx, &data); err != nil {
			t.Fatal(err)
		}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "jobqd.ready" {
					points := m.Data.(metricdata.Gauge[int64]).DataPoints
					if len(points) != 1 || points[0].Value != want {
						t.Fatalf("readiness points %v, want %d", points, want)
					}
					return
				}
			}
		}
		t.Fatal("missing jobqd.ready")
	}
	check(1)
	h.setReady(false)
	check(0)
	h.setReady(true)
	check(1)
	h.Shutdown()
	check(0)
}

func TestReadinessProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newReadiness(true)
		ctx := t.Context()
		check := func(service string, want healthpb.HealthCheckResponse_ServingStatus) {
			t.Helper()
			res, err := h.Check(ctx, &healthpb.HealthCheckRequest{Service: service})
			if err != nil || res.Status != want {
				t.Fatalf("%q: %v, %v; want %v", service, res, err, want)
			}
		}
		calls := 0
		stop := h.monitor(ctx, func(ctx context.Context) error {
			calls++
			if calls == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		})
		defer stop()
		check("", healthpb.HealthCheckResponse_SERVING)
		time.Sleep(8 * time.Second)
		check("liveness", healthpb.HealthCheckResponse_SERVING)
		for _, name := range []string{"", "readiness", jobqv1.JobQueueService_ServiceDesc.ServiceName, jobqv1.JobAdminService_ServiceDesc.ServiceName} {
			check(name, healthpb.HealthCheckResponse_NOT_SERVING)
		}
		time.Sleep(3 * time.Second)
		check("readiness", healthpb.HealthCheckResponse_SERVING)
		h.Shutdown()
		time.Sleep(5 * time.Second)
		check("", healthpb.HealthCheckResponse_NOT_SERVING)
		check("liveness", healthpb.HealthCheckResponse_NOT_SERVING)
	})
}

func TestHealthRoutingAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	defer srv.Stop()
	h := newReadiness(false)
	healthpb.RegisterHealthServer(srv, h)
	go srv.Serve(lis)
	opts := grpc.WithTransportCredentials(insecure.NewCredentials())
	addr := lis.Addr().String()
	direct, err := grpc.NewClient(addr, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	probes := healthpb.NewHealthClient(direct)
	if _, err := probes.Check(ctx, &healthpb.HealthCheckRequest{Service: jobqv1.JobAdminService_ServiceDesc.ServiceName}); status.Code(err) != codes.NotFound {
		t.Fatalf("disabled admin check: %v", err)
	}
	watch, err := probes.Watch(ctx, &healthpb.HealthCheckRequest{Service: "readiness"})
	if err != nil {
		t.Fatal(err)
	}
	expect := func(want healthpb.HealthCheckResponse_ServingStatus) {
		t.Helper()
		res, err := watch.Recv()
		if err != nil || res.Status != want {
			t.Fatalf("watch: %v, %v; want %v", res, err, want)
		}
	}
	expect(healthpb.HealthCheckResponse_SERVING)
	conn, err := client.NewConn([]string{addr}, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Connect()
	await := func(want connectivity.State) {
		t.Helper()
		for state := conn.GetState(); state != want; state = conn.GetState() {
			if !conn.WaitForStateChange(ctx, state) {
				t.Fatalf("channel stayed %s, want %s", state, want)
			}
		}
	}
	await(connectivity.Ready)
	h.setReady(false)
	expect(healthpb.HealthCheckResponse_NOT_SERVING)
	await(connectivity.TransientFailure)
	h.setReady(true)
	expect(healthpb.HealthCheckResponse_SERVING)
	await(connectivity.Ready)
	h.Shutdown()
	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()
	expect(healthpb.HealthCheckResponse_NOT_SERVING)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("health watches blocked graceful shutdown")
	}
}
