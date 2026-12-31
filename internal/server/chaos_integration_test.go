package server

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/internal/repository"
	"github.com/rickyroynardson/go-jobq/internal/store"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
	"github.com/rickyroynardson/go-jobq/worker"
)

func chaosClient(t *testing.T, addr string) jobqv1.JobQueueServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return jobqv1.NewJobQueueServiceClient(conn)
}

// The receipt is the business effect, committed separately from queue settlement.
func recordReceipt(ctx context.Context, pool *pgxpool.Pool, id string) (bool, error) {
	tag, err := pool.Exec(ctx, `INSERT INTO receipts(job_id) VALUES ($1) ON CONFLICT DO NOTHING`, id)
	return tag.RowsAffected() == 1, err
}

// Run in a separate process so killing the worker cannot run deferred cleanup.
func TestChaosWorkerProcess(t *testing.T) {
	addr := os.Getenv("JOBQ_TEST_WORKER_ADDR")
	if addr == "" {
		t.Skip("helper process for TestChaosRecovery")
	}
	pool, err := store.NewPool(t.Context(), os.Getenv("JOBQ_TEST_WORKER_DB"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	client := chaosClient(t, addr)
	err = worker.Run(t.Context(), client, worker.Config{Queues: []string{"crash"}, Lease: 3 * time.Second},
		func(ctx context.Context, job *jobqv1.Job) error {
			if _, err := recordReceipt(ctx, pool, job.Id); err != nil {
				return err
			}
			<-ctx.Done() // Parent kills this process after observing the receipt.
			return ctx.Err()
		})
	if err != nil {
		t.Fatal(err)
	}
}

func TestChaosRecovery(t *testing.T) {
	pool := newTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, `CREATE TABLE receipts(job_id uuid PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	jobqv1.RegisterJobQueueServiceServer(srv, New(repository.NewJobRepository(pool), time.Minute))
	go srv.Serve(lis)
	defer srv.Stop()
	addr := lis.Addr().String()
	client := chaosClient(t, addr)

	for _, queue := range []string{"crash", "disconnect"} {
		t.Run(queue, func(t *testing.T) {
			resp, err := client.Enqueue(ctx, &jobqv1.EnqueueRequest{Queue: queue, Type: "receipt", MaxAttempts: 2})
			if err != nil {
				t.Fatal(err)
			}
			id := resp.Job.Id
			req := &jobqv1.DequeueRequest{Queues: []string{queue}, LeaseSeconds: 3}
			var oldToken string
			var deadline time.Time
			if queue == "crash" {
				oldToken, deadline = killAfterReceipt(t, ctx, pool, addr, id)
			} else {
				first, err := client.Dequeue(ctx, req)
				if err != nil || first.GetJob().GetId() != id {
					t.Fatalf("first claim: %v, %v", first, err)
				}
				oldToken = first.ClaimToken
				deadline = first.LeaseExpiresAt.AsTime()
				interruptAck(t, ctx, pool, client, id, oldToken)
			}

			// Use real lease expiry. Never edit the job to force recovery.
			var next *jobqv1.DequeueResponse
			for {
				next, err = client.Dequeue(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				if next.Job != nil {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if next.Job.Id != id || next.Job.Attempts != 2 || next.ClaimToken == oldToken {
				t.Fatal("expected the same job on attempt two with a fresh token")
			}
			// Both timestamps are assigned by PostgreSQL, avoiding client clock skew.
			if next.Job.UpdatedAt.AsTime().Before(deadline) {
				t.Fatal("job reclaimed before the previous lease expired")
			}
			if _, err := client.Ack(ctx, &jobqv1.AckRequest{JobId: id, ClaimToken: oldToken}); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("stale Ack: %v", err)
			}
			inserted, err := recordReceipt(ctx, pool, id)
			if err != nil || inserted != (queue == "disconnect") {
				t.Fatalf("unexpected receipt insert: %t, %v", inserted, err)
			}
			if _, err := client.Ack(ctx, &jobqv1.AckRequest{JobId: id, ClaimToken: next.ClaimToken}); err != nil {
				t.Fatal(err)
			}
			var completed bool
			err = pool.QueryRow(ctx, `SELECT state = 'succeeded' AND attempts = 2 AND claim_token IS NULL
				FROM jobs JOIN receipts ON receipts.job_id = jobs.id WHERE jobs.id = $1`, id).Scan(&completed)
			if err != nil || !completed {
				t.Fatalf("expected a succeeded job with one receipt: %v", err)
			}
		})
	}
}

func killAfterReceipt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, addr, id string) (string, time.Time) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestChaosWorkerProcess$")
	cmd.Env = append(os.Environ(), "JOBQ_TEST_WORKER_ADDR="+addr,
		"JOBQ_TEST_WORKER_DB="+pool.Config().ConnConfig.ConnString())
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	var token string
	var deadline time.Time
	for {
		err := pool.QueryRow(ctx, `SELECT claim_token::text, lease_expires_at FROM jobs
			WHERE id = $1 AND EXISTS (SELECT FROM receipts WHERE job_id = $1)`, id).Scan(&token, &deadline)
		if err == nil {
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("waiting for worker receipt: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.Exited() {
		t.Fatalf("expected abrupt worker termination: %v", err)
	}
	return token, deadline
}

func interruptAck(t *testing.T, ctx context.Context, pool *pgxpool.Pool, client jobqv1.JobQueueServiceClient, id, token string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, id); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := client.Ack(ctx, &jobqv1.AckRequest{JobId: id, ClaimToken: token})
		done <- err
	}()
	// Only the pending Ack can be blocked by this transaction in our container.
	for {
		var pid int32
		err := tx.QueryRow(ctx, `SELECT pid FROM pg_locks
			WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`).Scan(&pid)
		if err == nil {
			var killed bool
			if err := tx.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&killed); err != nil || !killed {
				t.Fatalf("terminate blocked Ack: %v", err)
			}
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			t.Fatalf("Ack finished before interruption: %v", err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	if err := <-done; status.Code(err) != codes.Internal {
		t.Fatalf("interrupted Ack: %v", err)
	}
}
