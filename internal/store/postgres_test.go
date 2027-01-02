package store

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestStartupRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		err := waitForPostgres(t.Context(), func(ctx context.Context) error {
			calls++
			switch calls {
			case 1:
				return &net.OpError{Op: "dial", Err: errors.New("refused")}
			case 2:
				return fmt.Errorf("connect: %w", &pgconn.PgError{Code: "57P03"})
			case 3:
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		})
		elapsed := time.Since(start)
		if err != nil || calls != 4 || elapsed < 6750*time.Millisecond || elapsed > 8500*time.Millisecond {
			t.Fatalf("startup: calls=%d elapsed=%v err=%v", calls, elapsed, err)
		}
	})
}

func TestStartupPermanentFailure(t *testing.T) {
	for _, code := range []string{"28P01", "28000", "3D000", "42501"} {
		calls := 0
		failure := &pgconn.PgError{Code: code}
		err := waitForPostgres(t.Context(), func(context.Context) error {
			calls++
			return failure
		})
		if !errors.Is(err, failure) || calls != 1 {
			t.Fatalf("SQLSTATE %s: calls=%d err=%v", code, calls, err)
		}
	}
}

func TestStartupDeadlineAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		busy := func(context.Context) error { return &pgconn.PgError{Code: "53300"} }
		if err := waitForPostgres(t.Context(), busy); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 30*time.Second {
			t.Fatalf("expected 30s startup deadline: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start = time.Now()
		time.AfterFunc(100*time.Millisecond, cancel)
		if err := waitForPostgres(ctx, busy); !errors.Is(err, context.Canceled) || time.Since(start) != 100*time.Millisecond {
			t.Fatalf("backoff did not stop on cancellation: %v", err)
		}
	})
}
