package server

import (
	"bufio"
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/client"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

type replica struct {
	addr string
	cmd  *exec.Cmd
	done <-chan struct{}
	kill func()
}

// Read the bound address from jobqd's startup log and keep draining stderr
// so log output cannot block the server.
func startReplica(t *testing.T, ctx context.Context, binary, url, bind string, env ...string) replica {
	t.Helper()
	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append([]string{"DATABASE_URL=" + url, "JOBQD_GRPC_ADDR=" + bind}, env...)
	logs, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan string, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(ready)
		scanner := bufio.NewScanner(logs)
		for scanner.Scan() {
			line := scanner.Text()
			t.Logf("pid=%d %s", cmd.Process.Pid, line)
			if strings.Contains(line, "jobqd: listening") {
				_, addr, ok := strings.Cut(line, " addr=")
				if ok {
					host, _, _ := strings.Cut(addr, " ")
					ready <- host
				}
			}
		}
	}()
	kill := func() {
		t.Helper()
		if cmd.ProcessState != nil {
			return
		}
		err := cmd.Process.Kill()
		<-done
		waitErr := cmd.Wait()
		if err != nil || waitErr == nil {
			t.Errorf("kill jobqd: %v, wait: %v", err, waitErr)
		}
	}
	t.Cleanup(kill)
	addr := <-ready
	if addr == "" {
		t.Fatal("jobqd exited before reporting its address")
	}
	return replica{addr: addr, cmd: cmd, done: done, kill: kill}
}

// Probe an empty queue so observing a transport transition never replays work.
func observeReplicas(t *testing.T, ctx context.Context, c jobqv1.JobQueueServiceClient, addrs ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	seen := make(map[string]int)
	for ctx.Err() == nil {
		var p peer.Peer
		resp, err := c.Dequeue(ctx, &jobqv1.DequeueRequest{Queues: []string{"probe"}}, grpc.Peer(&p))
		if err == nil {
			if resp.Job != nil || p.Addr == nil {
				t.Fatal("expected empty probe with a peer")
			}
			seen[p.Addr.String()]++
			ready := true
			for _, addr := range addrs {
				ready = ready && seen[addr] >= 2
			}
			if ready {
				t.Logf("successful probes by server: %v", seen)
				return
			}
		} else if status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected RPCs to %v, saw %v", addrs, seen)
}

func buildJobqd(t *testing.T, ctx context.Context) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "jobqd")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "../../cmd/jobqd")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build jobqd: %v: %s", err, output)
	}
	return binary
}

func TestReplicaRecovery(t *testing.T) {
	pool := newTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	binary := buildJobqd(t, ctx)
	url := pool.Config().ConnConfig.ConnString()
	first := startReplica(t, ctx, binary, url, "127.0.0.1:0")
	second := startReplica(t, ctx, binary, url, "127.0.0.1:0")
	addrA, addrB := first.addr, second.addr
	conn, err := client.NewConn([]string{addrA, addrB}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	balanced := jobqv1.NewJobQueueServiceClient(conn)
	observeReplicas(t, ctx, balanced, addrA, addrB)
	// Pin the competing calls so exactly half the leases originate on A.
	a, b := chaosClient(t, addrA), chaosClient(t, addrB)
	clients := []jobqv1.JobQueueServiceClient{a, b}

	// Each key is submitted once through each process.
	const jobs = 16
	var submissions [jobs][2]*jobqv1.EnqueueResponse
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range jobs {
		for j, client := range clients {
			wg.Go(func() {
				<-start
				resp, err := client.Enqueue(ctx, &jobqv1.EnqueueRequest{
					Type: "receipt", IdempotencyKey: fmt.Sprintf("order:%d", i),
				})
				if err != nil {
					t.Error(err)
				}
				submissions[i][j] = resp
			})
		}
	}
	close(start)
	wg.Wait()
	if t.Failed() {
		return
	}
	pending := make(map[string]bool)
	for _, pair := range submissions {
		id := pair[0].Job.Id
		if id == "" || pending[id] || id != pair[1].Job.Id || pair[0].Deduplicated == pair[1].Deduplicated {
			t.Fatal("expected one unique job and one duplicate per key")
		}
		pending[id] = true
	}

	// Hold every claim until both servers have finished competing.
	var claims [jobs]*jobqv1.DequeueResponse
	start = make(chan struct{})
	for i := range jobs {
		wg.Go(func() {
			<-start
			resp, err := clients[i%2].Dequeue(ctx, &jobqv1.DequeueRequest{LeaseSeconds: 30})
			if err != nil {
				t.Error(err)
			}
			claims[i] = resp
		})
	}
	close(start)
	wg.Wait()
	for _, claim := range claims {
		id := claim.GetJob().GetId()
		if !pending[id] || claim.Job.Attempts != 1 {
			t.Fatal("expected a distinct first delivery for each submitted job")
		}
		delete(pending, id)
	}
	// A commits but the producer loses the response. Keep its ID only as
	// a test oracle; the retry through B has just the original request.
	input := &jobqv1.EnqueueRequest{Queue: "replay", Type: "receipt", IdempotencyKey: "lost-response"}
	original, err := a.Enqueue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	first.kill()
	observeReplicas(t, ctx, balanced, addrB)
	replay, err := balanced.Enqueue(ctx, input)
	if err != nil || !replay.Deduplicated || replay.Job.Id != original.Job.Id {
		t.Fatalf("replay through survivor failed: %v", err)
	}
	recovered, err := balanced.Dequeue(ctx, &jobqv1.DequeueRequest{Queues: []string{"replay"}})
	if err != nil || recovered.GetJob().GetId() != original.Job.Id || recovered.Job.Attempts != 1 {
		t.Fatalf("claim persisted job through survivor: %v", err)
	}
	if _, err := balanced.Ack(ctx, &jobqv1.AckRequest{JobId: recovered.Job.Id, ClaimToken: recovered.ClaimToken}); err != nil {
		t.Fatal(err)
	}
	if extra, err := balanced.Dequeue(ctx, &jobqv1.DequeueRequest{}); err != nil || extra.Job != nil {
		t.Fatalf("unexpected delivery after server crash: %v", err)
	}
	for _, claim := range claims {
		req := &jobqv1.HeartbeatRequest{JobId: claim.Job.Id, ClaimToken: claim.ClaimToken, LeaseSeconds: 60}
		renewed, err := balanced.Heartbeat(ctx, req)
		if err != nil || !renewed.LeaseExpiresAt.AsTime().After(claim.LeaseExpiresAt.AsTime()) {
			t.Fatalf("renew through survivor: %v", err)
		}
		if _, err := balanced.Ack(ctx, &jobqv1.AckRequest{JobId: req.JobId, ClaimToken: req.ClaimToken}); err != nil {
			t.Fatal(err)
		}
	}
	var total, succeeded int
	err = pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE state = 'succeeded'
		AND attempts = 1 AND claim_token IS NULL AND lease_expires_at IS NULL) FROM jobs`).Scan(&total, &succeeded)
	if err != nil || total != jobs+1 || succeeded != jobs+1 {
		t.Fatalf("stored %d jobs, %d succeeded once: %v", total, succeeded, err)
	}
	t.Logf("%d submissions, %d unique jobs, %d completed through survivor", jobs*2+2, total, succeeded)
	restarted := startReplica(t, ctx, binary, url, addrA)
	observeReplicas(t, ctx, balanced, addrA, addrB)
	t.Run("drain", func(t *testing.T) {
		testReplicaDrain(t, pool, restarted, balanced, addrB)
	})
}

func testReplicaDrain(t *testing.T, pool *pgxpool.Pool, r replica, balanced jobqv1.JobQueueServiceClient, survivor string) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(r.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	watch, err := healthpb.NewHealthClient(conn).Watch(ctx, &healthpb.HealthCheckRequest{Service: "readiness"})
	if err != nil {
		t.Fatal(err)
	}
	if initial, err := watch.Recv(); err != nil || initial.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("initial health: %v %v", initial, err)
	}
	// Hold one uncommitted key so only its competing enqueue has to wait.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO jobs(type, idempotency_key) VALUES ('drain', 'held')`); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := jobqv1.NewJobQueueServiceClient(conn).Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "drain", IdempotencyKey: "held"})
		result <- err
	}()
	for {
		var blocked bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted
			AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := r.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if final, err := watch.Recv(); err != nil || final.Status != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("draining health: %v %v", final, err)
	}
	observeReplicas(t, ctx, balanced, survivor)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatalf("in-flight enqueue failed: %v", err)
	}
	select {
	case <-r.done:
		if err := r.cmd.Wait(); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("replica did not drain before the force-stop deadline")
	}
	var stored int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE type = 'drain' AND state = 'queued'`).Scan(&stored); err != nil || stored != 1 {
		t.Fatalf("expected one committed enqueue, got %d: %v", stored, err)
	}
}
