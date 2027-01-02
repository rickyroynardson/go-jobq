// Package tracing configures optional tracing for the example applications.
package tracing

import (
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/rickyroynardson/go-jobq/client"
	"github.com/rickyroynardson/go-jobq/internal/transport"
)

// Connect owns both the local gRPC connection and the example's trace provider.
func Connect(addr, service string) (*grpc.ClientConn, func(), error) {
	files := transport.Files{
		Cert: os.Getenv("JOBQ_TLS_CERT_FILE"),
		Key:  os.Getenv("JOBQ_TLS_KEY_FILE"),
		CA:   os.Getenv("JOBQ_TLS_CA_FILE"),
	}
	creds := insecure.NewCredentials()
	name := os.Getenv("JOBQ_TLS_SERVER_NAME")
	if files.Enabled() || name != "" {
		if name == "" {
			return nil, nil, errors.New("JOBQ_TLS_SERVER_NAME is required for mutual TLS")
		}
		cfg, err := files.ClientTLS(name)
		if err != nil {
			return nil, nil, err
		}
		creds = credentials.NewTLS(cfg)
	}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(creds)}
	var provider *trace.TracerProvider
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" && !strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		ctx := context.Background()
		res, err := resource.New(ctx, resource.WithTelemetrySDK(), resource.WithAttributes(
			attribute.String("service.name", service), attribute.String("service.instance.id", uuid.NewString())),
			resource.WithFromEnv())
		if err != nil {
			return nil, nil, err
		}
		exporter, err := otlptracegrpc.New(ctx)
		if err != nil {
			return nil, nil, err
		}
		provider = trace.NewTracerProvider(trace.WithResource(res), trace.WithBatcher(exporter))
		otel.SetTracerProvider(provider)
		otel.SetTextMapPropagator(propagation.TraceContext{})
		opts = append(opts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	}

	var conn *grpc.ClientConn
	var err error
	if strings.Contains(addr, ",") {
		conn, err = client.NewConn(strings.Split(addr, ","), opts...)
	} else {
		conn, err = grpc.NewClient(addr, opts...)
	}
	closeAll := func() {
		if conn != nil {
			conn.Close()
		}
		if provider != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := provider.Shutdown(ctx); err != nil {
				log.Printf("trace shutdown: %v", err)
			}
		}
	}
	if err != nil {
		closeAll()
		return nil, nil, err
	}
	return conn, closeAll, nil
}
