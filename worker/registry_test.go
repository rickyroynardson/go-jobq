package worker

import (
	"context"
	"testing"
	"testing/synctest"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestRegistration(t *testing.T) {
	w := New(newClient(), Config{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if w.Run(ctx) == nil {
		t.Fatal("expected empty registry to fail")
	}
	handler := func(context.Context, *jobqv1.Job) error { return nil }
	if err := w.Handle("welcome", handler); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "  ", "bad\x00name", "welcome"} {
		if w.Handle(name, handler) == nil {
			t.Errorf("accepted invalid or duplicate type %q", name)
		}
	}
	if w.Handle("other", nil) == nil {
		t.Fatal("accepted nil handler")
	}
}

func TestRegistryDuringRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newClient()
		w := New(client, Config{Concurrency: 2})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		handler := func(context.Context, *jobqv1.Job) error {
			<-release
			return nil
		}
		if err := w.Handle("welcome", handler); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		synctest.Wait()
		cancel()
		if w.Handle("other", handler) == nil || w.Run(ctx) == nil {
			t.Error("accepted registration or second Run during shutdown")
		}
		close(release)
		if err := <-done; err != nil || len(client.acks) != 2 {
			t.Fatalf("expected both handlers to finish: acks=%d err=%v", len(client.acks), err)
		}
	})
}

func TestUnregisteredTypeNacks(t *testing.T) {
	client := newClient()
	w := New(client, Config{})
	if err := w.Handle("other", func(context.Context, *jobqv1.Job) error {
		t.Error("wrong handler called")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client.onNack = cancel
	if err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	nack := <-client.nacks
	if nack.JobId != "job" || nack.ClaimToken != "token" || len(client.acks) != 0 {
		t.Fatalf("unexpected settlement: %v", nack)
	}
}
