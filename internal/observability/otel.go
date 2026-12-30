package observability

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

type Telemetry struct {
	traces  *trace.TracerProvider
	metrics *metric.MeterProvider
	logs    *sdklog.LoggerProvider
}

// New uses standard OTLP environment settings. Exporters connect asynchronously.
func New(ctx context.Context, env string) (*Telemetry, error) {
	res, err := resource.New(ctx,
		resource.WithTelemetrySDK(),
		resource.WithAttributes(attribute.String("service.name", "jobqd"),
			attribute.String("service.instance.id", uuid.NewString()),
			attribute.String("deployment.environment.name", env)),
		resource.WithFromEnv(),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry resource: %w", err)
	}
	spans, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("trace exporter: %w", err)
	}
	metrics, err := otlpmetricgrpc.New(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("metric exporter: %w", err), spans.Shutdown(ctx))
	}
	logs, err := otlploggrpc.New(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("log exporter: %w", err), metrics.Shutdown(ctx), spans.Shutdown(ctx))
	}
	return &Telemetry{
		traces:  trace.NewTracerProvider(trace.WithResource(res), trace.WithBatcher(spans)),
		metrics: metric.NewMeterProvider(metric.WithResource(res), metric.WithReader(metric.NewPeriodicReader(metrics))),
		logs:    sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(logs))),
	}, nil
}

// Install sets process-wide providers once, before the server starts.
func (t *Telemetry) Install(local *slog.Logger, level slog.Level) {
	// Export failures must never feed back into the log exporter.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		local.Error("telemetry export failed", "err", err)
	}))
	otel.SetTracerProvider(t.traces)
	otel.SetMeterProvider(t.metrics)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	slog.SetDefault(slog.New(slog.NewMultiHandler(local.Handler(), levelHandler{t.logHandler(), level})))
}

// The OTel bridge has no slog.HandlerOptions. Apply the same threshold as stderr.
type levelHandler struct {
	slog.Handler
	min slog.Level
}

func (h levelHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.min && h.Handler.Enabled(ctx, level)
}

func (h levelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return levelHandler{h.Handler.WithAttrs(attrs), h.min}
}

func (h levelHandler) WithGroup(name string) slog.Handler {
	return levelHandler{h.Handler.WithGroup(name), h.min}
}

func (t *Telemetry) logHandler() slog.Handler {
	return otelslog.NewHandler("jobqd", otelslog.WithLoggerProvider(t.logs))
}

// Shutdown gives all three pipelines the same opportunity to flush before
// the deadline, even if one exporter is unavailable.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	errs := make(chan error, 3)
	go func() { errs <- t.traces.Shutdown(ctx) }()
	go func() { errs <- t.metrics.Shutdown(ctx) }()
	go func() { errs <- t.logs.Shutdown(ctx) }()
	return errors.Join(<-errs, <-errs, <-errs)
}
