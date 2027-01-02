package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/rickyroynardson/go-jobq/internal/config"
	"github.com/rickyroynardson/go-jobq/internal/dto"
	"github.com/rickyroynardson/go-jobq/internal/observability"
	"github.com/rickyroynardson/go-jobq/internal/repository"
	"github.com/rickyroynardson/go-jobq/internal/server"
	"github.com/rickyroynardson/go-jobq/internal/store"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func main() {
	if err := run(); err != nil {
		slog.Error("jobqd: fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	local := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(local)
	var dbTracer pgx.QueryTracer
	grpcOpts, err := cfg.TLS.ServerOptions()
	if err != nil {
		return fmt.Errorf("configure gRPC: %w", err)
	}
	if cfg.TelemetryEnabled {
		telemetry, err := observability.New(ctx, cfg.Env)
		if err != nil {
			return err
		}
		telemetry.Install(local, cfg.LogLevel)
		dbTracer = observability.PostgresTracer(otel.GetTracerProvider())
		grpcOpts = append(grpcOpts, grpc.StatsHandler(otelgrpc.NewServerHandler()))
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
			defer cancel()
			if err := telemetry.Shutdown(shutdownCtx); err != nil {
				slog.Error("telemetry shutdown failed", "err", err)
			}
		}()
	}

	startup, span := otel.Tracer("jobqd").Start(ctx, "jobqd.startup")
	pool, err := store.NewPool(startup, cfg.DatabaseURL, dbTracer)
	if err != nil {
		span.End()
		if ctx.Err() != nil {
			return nil
		}
		// Connection errors may contain the database URL or server details.
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.New("PostgreSQL startup timed out")
		}
		return errors.New("PostgreSQL startup failed; check DATABASE_URL and database access")
	}
	defer pool.Close()

	jobs := repository.NewJobRepository(pool)
	if cfg.TelemetryEnabled {
		stopStats, err := observability.StartQueueStats(ctx, otel.Meter("jobqd"), jobs.QueueStats)
		if err != nil {
			otel.Handle(err)
		} else {
			defer stopStats()
		}
	}

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		span.End()
		return fmt.Errorf("listen %s: %w", cfg.GRPCAddr, err)
	}

	grpcServer := grpc.NewServer(grpcOpts...)
	health := newReadiness(cfg.AdminEnabled)
	if cfg.TelemetryEnabled {
		if err := health.registerMetric(otel.Meter("jobqd")); err != nil {
			otel.Handle(err)
		}
	}
	healthpb.RegisterHealthServer(grpcServer, health)
	stopProbes := health.monitor(ctx, pool.Ping)
	defer stopProbes()
	jobqv1.RegisterJobQueueServiceServer(grpcServer, server.New(jobs, cfg.DefaultLease))
	if cfg.AdminEnabled {
		jobqv1.RegisterJobAdminServiceServer(grpcServer, server.NewAdmin(jobs))
		if !cfg.TLS.Enabled() {
			slog.Warn("jobqd: unauthenticated admin RPCs enabled", "addr", lis.Addr().String())
		}
	}
	reflection.Register(grpcServer)

	keep := dto.Retention{Succeeded: cfg.SucceededRetention, Failed: cfg.FailedRetention}
	if keep.Succeeded > 0 || keep.Failed > 0 {
		stopCleanup := startCleanup(ctx, keep, jobs.PruneJobs)
		defer stopCleanup()
	}

	starts, err := otel.Meter("jobqd").Int64Counter("jobqd.starts")
	if err != nil {
		otel.Handle(err)
	} else {
		starts.Add(startup, 1)
	}
	slog.InfoContext(startup, "jobqd: listening", "addr", lis.Addr().String(), "env", cfg.Env,
		"mtls", cfg.TLS.Enabled(), "admin", cfg.AdminEnabled, "telemetry_enabled", cfg.TelemetryEnabled)
	span.End()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- grpcServer.Serve(lis)
	}()

	select {
	case err := <-serveErr:
		return serveError(err)
	case <-ctx.Done():
	}

	health.Shutdown()
	stats := pool.Stat()
	slog.Info("jobqd: shutting down", "pool_max", stats.MaxConns(),
		"acquires", stats.AcquireCount(), "waited", stats.EmptyAcquireCount(),
		"total_wait", stats.EmptyAcquireWaitTime(), "canceled", stats.CanceledAcquireCount())

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(cfg.ShutdownTimeout):
		slog.Warn("jobqd: graceful shutdown timed out, forcing stop")
		grpcServer.Stop()
		<-stopped
	}

	return serveError(<-serveErr)
}

func serveError(err error) error {
	if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}
