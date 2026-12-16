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

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/rickyroynardson/go-jobq/internal/config"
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

	pool, err := store.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	jobs := repository.NewJobRepository(pool)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.GRPCAddr, err)
	}

	grpcServer := grpc.NewServer()
	jobqv1.RegisterJobQueueServiceServer(grpcServer, server.New(jobs, cfg.DefaultLease))
	reflection.Register(grpcServer)

	serveErr := make(chan error, 1)
	go func() {
		slog.Info("jobqd: listening", "addr", lis.Addr().String(), "env", cfg.Env)
		serveErr <- grpcServer.Serve(lis)
	}()

	select {
	case err := <-serveErr:
		return serveError(err)
	case <-ctx.Done():
	}

	slog.Info("jobqd: shutting down")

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
