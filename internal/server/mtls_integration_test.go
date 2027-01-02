package server

import (
	"context"
	"crypto/tls"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/rickyroynardson/go-jobq/client"
	"github.com/rickyroynardson/go-jobq/internal/transport"
	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestMutualTLS(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL and demo certificates")
	}
	if version, err := exec.Command("openssl", "version").Output(); err != nil || !strings.HasPrefix(string(version), "OpenSSL 3.") {
		t.Skip("demo certificate generation requires OpenSSL 3")
	}
	pool := newTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	issue := func() string {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "certs")
		cmd := exec.CommandContext(ctx, "bash", "../../examples/mtls.sh", dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("issue certificates: %v: %s", err, out)
		}
		return dir
	}
	dir := issue()
	r := startReplica(t, ctx, buildJobqd(t, ctx), pool.Config().ConnConfig.ConnString(), "127.0.0.1:0",
		"JOBQD_ADMIN_ENABLED=true", "JOBQD_TLS_CERT_FILE="+dir+"/server.pem",
		"JOBQD_TLS_KEY_FILE="+dir+"/server.key", "JOBQD_TLS_CLIENT_CA_FILE="+dir+"/ca.pem")
	config := func(path, role string) *tls.Config {
		t.Helper()
		files := transport.Files{Cert: path + "/" + role + ".pem", Key: path + "/" + role + ".key", CA: dir + "/ca.pem"}
		cfg, err := files.ClientTLS("localhost")
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	connect := func(t *testing.T, cfg *tls.Config) *grpc.ClientConn {
		t.Helper()
		conn, err := client.NewConn([]string{r.addr}, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	missing := config(dir, "producer")
	missing.Certificates = nil
	wrongName := config(dir, "producer")
	wrongName.ServerName = "other.invalid"
	for name, cfg := range map[string]*tls.Config{
		"missing certificate": missing, "untrusted issuer": config(issue(), "producer"), "wrong server": wrongName,
	} {
		t.Run(name, func(t *testing.T) {
			probe, stop := context.WithTimeout(ctx, 3*time.Second)
			defer stop()
			_, err := healthpb.NewHealthClient(connect(t, cfg)).Check(probe, &healthpb.HealthCheckRequest{})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("expected transport rejection: %v", err)
			}
		})
	}
	producer := jobqv1.NewJobQueueServiceClient(connect(t, config(dir, "producer")))
	workerConn := connect(t, config(dir, "worker"))
	worker := jobqv1.NewJobQueueServiceClient(workerConn)
	admin := jobqv1.NewJobAdminServiceClient(connect(t, config(dir, "admin")))
	if _, err := worker.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "test"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("worker enqueue: %v", err)
	}
	if _, err := producer.Dequeue(ctx, &jobqv1.DequeueRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("producer dequeue: %v", err)
	}
	if _, err := jobqv1.NewJobAdminServiceClient(workerConn).ListFailedJobs(ctx, &jobqv1.ListFailedJobsRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("worker admin access: %v", err)
	}
	enqueued, err := producer.Enqueue(ctx, &jobqv1.EnqueueRequest{Type: "test", MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := worker.Dequeue(ctx, &jobqv1.DequeueRequest{})
	if err != nil || claim.GetJob().GetId() != enqueued.Job.Id {
		t.Fatalf("worker claim: %v", err)
	}
	if _, err := worker.Nack(ctx, &jobqv1.NackRequest{JobId: claim.Job.Id, ClaimToken: claim.ClaimToken}); err != nil {
		t.Fatal(err)
	}
	page, err := admin.ListFailedJobs(ctx, &jobqv1.ListFailedJobsRequest{})
	if err != nil || len(page.Jobs) != 1 || page.Jobs[0].Failure.JobId != claim.Job.Id {
		t.Fatalf("admin listing: %v, %v", page, err)
	}
	if _, err := admin.RetryFailedJob(ctx, &jobqv1.RetryFailedJobRequest{Failure: page.Jobs[0].Failure}); err != nil {
		t.Fatal(err)
	}
}
