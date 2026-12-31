package server

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/rickyroynardson/go-jobq/internal/repository"
)

// Capture the repository statement on an empty database so the experiment
// cannot drift away from the SQL workers actually execute.
type dequeueTracer struct {
	sql string
}

func (d *dequeueTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(strings.TrimSpace(q.SQL), "WITH exhausted AS") {
		d.sql = q.SQL
	}
	return ctx
}

func (*dequeueTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestDequeuePlan(t *testing.T) {
	if os.Getenv("JOBQ_EXPLAIN") != "1" {
		t.Skip("run just explain-dequeue to inspect plans")
	}
	ctx := t.Context()
	tracer := &dequeueTracer{}
	pool := newTestPoolWithTracer(t, tracer)
	if _, err := repository.NewJobRepository(pool).Dequeue(ctx, nil, time.Minute); err != nil {
		t.Fatal(err)
	}
	if tracer.sql == "" {
		t.Fatal("dequeue SQL was not captured")
	}
	exec := func(query string) {
		t.Helper()
		if _, err := pool.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO jobs(type, state)
		SELECT 'history', 'succeeded' FROM generate_series(1, 90000);
		INSERT INTO jobs(type, queue, run_at)
		SELECT 'work', 'bench', now() - n * interval '1 ms' FROM generate_series(1, 10000) n;
		ANALYZE jobs`)

	explain := func(label, queue string, baseline bool) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx) // EXPLAIN ANALYZE executes both updates.
		if baseline {
			if _, err := tx.Exec(ctx, "DROP INDEX jobs_claim_order_idx"); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) "+tracer.sql,
			[]string{queue}, float64(60))
		if err != nil {
			t.Fatal(err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s (baseline=%t)\n%s", label, baseline, strings.Join(lines, "\n"))
	}
	for _, baseline := range []bool{true, false} {
		explain("ready backlog", "bench", baseline)
		explain("unrelated queue", "empty", baseline)
	}
	exec(`UPDATE jobs SET run_at = now() + interval '1 day' WHERE state = 'queued';
		ANALYZE jobs`)
	for _, baseline := range []bool{true, false} {
		explain("scheduled only", "bench", baseline)
	}
}
