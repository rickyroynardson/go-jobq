package transport

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"
	reflection "google.golang.org/grpc/reflection/grpc_reflection_v1"
	reflectionalpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

// Only URI SANs on the verified client leaf grant queue permissions.
func authorize(ctx context.Context, method string) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "client certificate required")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
		return status.Error(codes.Unauthenticated, "verified client certificate required")
	}
	var role string
	switch method {
	case healthpb.Health_Check_FullMethodName, healthpb.Health_List_FullMethodName, healthpb.Health_Watch_FullMethodName,
		reflection.ServerReflection_ServerReflectionInfo_FullMethodName,
		reflectionalpha.ServerReflection_ServerReflectionInfo_FullMethodName:
		return nil
	case jobqv1.JobQueueService_Enqueue_FullMethodName:
		role = "urn:jobq:producer"
	case jobqv1.JobQueueService_Dequeue_FullMethodName, jobqv1.JobQueueService_Ack_FullMethodName,
		jobqv1.JobQueueService_Nack_FullMethodName, jobqv1.JobQueueService_Heartbeat_FullMethodName:
		role = "urn:jobq:worker"
	case jobqv1.JobAdminService_ListFailedJobs_FullMethodName, jobqv1.JobAdminService_RetryFailedJob_FullMethodName:
		role = "urn:jobq:admin"
	default:
		return status.Error(codes.PermissionDenied, "RPC has no access policy")
	}
	for _, uri := range info.State.VerifiedChains[0][0].URIs {
		if uri.String() == role {
			return nil
		}
	}
	return status.Error(codes.PermissionDenied, "client certificate does not grant this RPC")
}

func (f Files) ServerOptions() ([]grpc.ServerOption, error) {
	if !f.Enabled() {
		return nil, nil
	}
	cfg, err := f.ServerTLS()
	if err != nil {
		return nil, err
	}
	return []grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(cfg)),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if err := authorize(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			return next(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if err := authorize(stream.Context(), info.FullMethod); err != nil {
				return err
			}
			return next(srv, stream)
		}),
	}, nil
}
