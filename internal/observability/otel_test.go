package observability

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	logs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	traces "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
)

// Capture the actual OTLP requests in memory without a Docker dependency.
func TestExportOnShutdown(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	received := make(chan any, 16)
	srv := grpc.NewServer(grpc.UnaryInterceptor(func(_ context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		received <- req
		switch req.(type) {
		case *traces.ExportTraceServiceRequest:
			return &traces.ExportTraceServiceResponse{}, nil
		case *metrics.ExportMetricsServiceRequest:
			return &metrics.ExportMetricsServiceResponse{}, nil
		default:
			return &logs.ExportLogsServiceResponse{}, nil
		}
	}))
	traces.RegisterTraceServiceServer(srv, &traces.UnimplementedTraceServiceServer{})
	metrics.RegisterMetricsServiceServer(srv, &metrics.UnimplementedMetricsServiceServer{})
	logs.RegisterLogsServiceServer(srv, &logs.UnimplementedLogsServiceServer{})
	go srv.Serve(lis)
	defer srv.Stop()

	endpoint := "http://" + lis.Addr().String()
	for _, signal := range []string{"", "TRACES_", "METRICS_", "LOGS_"} {
		t.Setenv("OTEL_EXPORTER_OTLP_"+signal+"ENDPOINT", endpoint)
	}
	t.Setenv("OTEL_SERVICE_NAME", "jobqd-test")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	t.Setenv("OTEL_METRIC_EXPORT_INTERVAL", "60000")
	tel, err := New(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := tel.traces.Tracer("test").Start(t.Context(), "startup")
	id := span.SpanContext().TraceID()
	logger := slog.New(levelHandler{tel.logHandler(), slog.LevelInfo}).With("component", "test")
	if logger.Enabled(ctx, slog.LevelDebug) {
		t.Error("debug logs enabled at info level")
	}
	logger.InfoContext(ctx, "listening")
	counter, err := tel.metrics.Meter("test").Int64Counter("starts")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(ctx, 1)
	span.End()

	shutdown, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := tel.Shutdown(shutdown); err != nil {
		t.Fatal(err)
	}
	var gotTrace, gotLog, gotMetric, gotName bool
	for len(received) > 0 {
		switch req := (<-received).(type) {
		case *traces.ExportTraceServiceRequest:
			r := req.ResourceSpans[0]
			for _, attr := range r.Resource.Attributes {
				if attr.Key == "service.name" && attr.Value.GetStringValue() == "jobqd-test" {
					gotName = true
				}
			}
			s := r.ScopeSpans[0].Spans[0]
			gotTrace = s.Name == "startup" && bytes.Equal(s.TraceId, id[:])
		case *logs.ExportLogsServiceRequest:
			record := req.ResourceLogs[0].ScopeLogs[0].LogRecords[0]
			gotLog = record.Body.GetStringValue() == "listening" && bytes.Equal(record.TraceId, id[:])
		case *metrics.ExportMetricsServiceRequest:
			m := req.ResourceMetrics[0].ScopeMetrics[0].Metrics[0]
			gotMetric = m.Name == "starts" && m.GetSum().DataPoints[0].GetAsInt() == 1
		}
	}
	if !gotTrace || !gotMetric || !gotLog || !gotName {
		t.Fatalf("trace=%v metric=%v correlated log=%v service name=%v", gotTrace, gotMetric, gotLog, gotName)
	}
}
