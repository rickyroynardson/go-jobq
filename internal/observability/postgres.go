package observability

import (
	"github.com/exaring/otelpgx"
	"go.opentelemetry.io/otel/trace"
)

func PostgresTracer(provider trace.TracerProvider) *otelpgx.Tracer {
	return otelpgx.NewTracer(
		otelpgx.WithTracerProvider(provider),
		otelpgx.WithDisableSQLStatementInAttributes(),
		otelpgx.WithDisableConnectionDetailsInAttributes(),
		otelpgx.WithMetricOperationName(otelpgx.SQLOperationName),
		// PostgreSQL errors can echo parameter values. Retain error metrics
		// and the parent RPC status without recording the exception text.
		otelpgx.WithSpanErrorFilter(func(error) bool { return false }),
	)
}
