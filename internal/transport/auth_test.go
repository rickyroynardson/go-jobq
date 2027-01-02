package transport

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestPermissions(t *testing.T) {
	methods := map[string]string{
		jobqv1.JobQueueService_Enqueue_FullMethodName:        "producer",
		jobqv1.JobQueueService_Dequeue_FullMethodName:        "worker",
		jobqv1.JobQueueService_Ack_FullMethodName:            "worker",
		jobqv1.JobQueueService_Nack_FullMethodName:           "worker",
		jobqv1.JobQueueService_Heartbeat_FullMethodName:      "worker",
		jobqv1.JobAdminService_ListFailedJobs_FullMethodName: "admin",
		jobqv1.JobAdminService_RetryFailedJob_FullMethodName: "admin",
		"/jobq.v1.JobQueueService/Unknown":                   "",
	}
	for _, role := range []string{"producer", "worker", "admin", "administrator"} {
		uri, err := url.Parse("urn:jobq:" + role)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{URIs: []*url.URL{uri}}
		info := credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}}
		ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: info})
		for method, required := range methods {
			want := codes.PermissionDenied
			if role == required {
				want = codes.OK
			}
			if got := status.Code(authorize(ctx, method)); got != want {
				t.Errorf("%s calling %s: got %s, want %s", role, method, got, want)
			}
		}
	}
	for _, ctx := range []context.Context{t.Context(), peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{}})} {
		if status.Code(authorize(ctx, jobqv1.JobQueueService_Enqueue_FullMethodName)) != codes.Unauthenticated {
			t.Fatal("accepted unverified client")
		}
	}
}
