package server

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

func TestAdminValidation(t *testing.T) {
	s := NewAdmin(nil)
	for _, req := range []*jobqv1.ListFailedJobsRequest{
		nil, {Queue: " "}, {PageSize: -1}, {PageSize: 101}, {After: &jobqv1.FailureRef{}},
	} {
		if _, err := s.ListFailedJobs(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("list %v: %v", req, err)
		}
	}
	const id = "9ec1730d-b011-44ae-a2db-bd20f6ec1ec8"
	for _, ref := range []*jobqv1.FailureRef{
		nil, {JobId: id}, {JobId: "bad", FailedAt: &timestamppb.Timestamp{}},
		{JobId: id, FailedAt: &timestamppb.Timestamp{Nanos: 1}},
	} {
		req := &jobqv1.RetryFailedJobRequest{Failure: ref}
		if _, err := s.RetryFailedJob(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("retry %v: %v", ref, err)
		}
	}
}
