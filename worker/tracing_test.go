package worker

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestAttemptTraceContext(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := trace.NewTracerProvider(trace.WithSpanProcessor(recorder), trace.WithSampler(trace.ParentBased(trace.AlwaysSample())))
	defer tp.Shutdown(context.Background())
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(previous)
	ctx, poll := tp.Tracer("test").Start(t.Context(), "poll")
	defer poll.End()
	const unsampled = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
	for _, parent := range []string{"", "malformed", unsampled} {
		_, span := startAttempt(ctx, &jobqv1.DequeueResponse{Job: &jobqv1.Job{Id: "job"}, EnqueueTraceparent: parent})
		span.End()
		if !span.SpanContext().IsSampled() || span.SpanContext().TraceID() == poll.SpanContext().TraceID() {
			t.Fatal("attempt should be sampled independently")
		}
		spans := recorder.Ended()
		links := spans[len(spans)-1].Links()
		if parent == unsampled {
			if len(links) != 1 || links[0].SpanContext.IsSampled() {
				t.Fatal("expected a link to the unsampled enqueue")
			}
		} else if len(links) != 0 {
			t.Fatal("missing or malformed context created a link")
		}
	}
}
