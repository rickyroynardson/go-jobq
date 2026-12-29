package worker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

// Worker dispatches claimed jobs by type. Create one with New.
type Worker struct {
	client jobqv1.JobQueueServiceClient
	cfg    Config

	mu       sync.Mutex
	running  bool
	handlers map[string]Handler
}

// New creates a worker. Run validates the configuration before polling.
func New(client jobqv1.JobQueueServiceClient, cfg Config) *Worker {
	cfg.Queues = slices.Clone(cfg.Queues)
	return &Worker{client: client, cfg: cfg, handlers: make(map[string]Handler)}
}

// Handle registers one handler for an exact job type before Run starts.
// Multiple workers may call the same handler concurrently.
func (w *Worker) Handle(jobType string, handler Handler) error {
	if strings.TrimSpace(jobType) == "" || strings.ContainsRune(jobType, 0) {
		return errors.New("worker: invalid job type")
	}
	if handler == nil {
		return errors.New("worker: handler is required")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.running {
		return errors.New("worker: cannot register handlers while running")
	}
	if _, exists := w.handlers[jobType]; exists {
		return fmt.Errorf("worker: handler already registered for %q", jobType)
	}
	w.handlers[jobType] = handler
	return nil
}

// Run polls the configured queues until ctx is canceled. Unregistered job
// types are Nacked and consume an attempt under the server's retry policy.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return errors.New("worker: already running")
	}
	if len(w.handlers) == 0 {
		w.mu.Unlock()
		return errors.New("worker: register at least one handler before running")
	}
	w.running = true
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.running = false
		w.mu.Unlock()
	}()

	// Handle cannot modify the map until all polling goroutines have exited.
	return Run(ctx, w.client, w.cfg, func(ctx context.Context, job *jobqv1.Job) error {
		handler, ok := w.handlers[job.Type]
		if !ok {
			return fmt.Errorf("worker: no handler registered for %q", job.Type)
		}
		return handler(ctx, job)
	})
}
