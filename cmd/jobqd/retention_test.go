package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rickyroynardson/go-jobq/internal/dto"
)

func TestCleanupSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		keep := dto.Retention{Succeeded: time.Hour}
		start := time.Now()
		calls := make(chan time.Duration, 8)
		stop := startCleanup(t.Context(), keep, func(ctx context.Context, got dto.Retention, limit int) (dto.PrunedJobs, error) {
			if got != keep || limit != cleanupBatch {
				t.Errorf("unexpected cleanup policy: %+v limit=%d", got, limit)
			}
			elapsed := time.Since(start)
			calls <- elapsed
			switch elapsed {
			case 0:
				return dto.PrunedJobs{Succeeded: cleanupBatch}, nil
			case time.Second:
				return dto.PrunedJobs{Succeeded: 1}, nil
			default:
				<-ctx.Done()
				return dto.PrunedJobs{}, ctx.Err()
			}
		})
		defer stop()
		// First batch is full, second partial, third times out after 5s.
		for _, want := range []time.Duration{0, time.Second, 61 * time.Second, 126 * time.Second} {
			select {
			case got := <-calls:
				if got != want {
					t.Fatalf("cleanup at %s, want %s", got, want)
				}
			case <-time.After(2 * time.Minute):
				t.Fatal("missing cleanup")
			}
		}
		stop()
		if time.Since(start) != 126*time.Second {
			t.Fatal("shutdown did not cancel in-flight cleanup")
		}
	})
}
