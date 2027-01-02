package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	jobqv1 "github.com/rickyroynardson/go-jobq/proto/gen/jobq/v1"
)

type fakeClient struct {
	jobqv1.JobQueueServiceClient
	polls   chan *jobqv1.DequeueRequest
	acks    chan *jobqv1.AckRequest
	nacks   chan *jobqv1.NackRequest
	beats   chan *jobqv1.HeartbeatRequest
	beatErr error
	onNack  func()
	onPoll  func() (*jobqv1.DequeueResponse, error)
}

func newClient() *fakeClient {
	return &fakeClient{
		polls: make(chan *jobqv1.DequeueRequest, 10),
		acks:  make(chan *jobqv1.AckRequest, 10),
		nacks: make(chan *jobqv1.NackRequest, 10),
		beats: make(chan *jobqv1.HeartbeatRequest, 10),
	}
}

func (f *fakeClient) Dequeue(_ context.Context, req *jobqv1.DequeueRequest, _ ...grpc.CallOption) (*jobqv1.DequeueResponse, error) {
	f.polls <- req
	if f.onPoll != nil {
		return f.onPoll()
	}
	return &jobqv1.DequeueResponse{
		Job: &jobqv1.Job{Id: "job", Type: "welcome"}, ClaimToken: "token",
		LeaseExpiresAt: timestamppb.New(time.Now().Add(time.Duration(req.LeaseSeconds) * time.Second)),
	}, nil
}

func (f *fakeClient) Ack(_ context.Context, req *jobqv1.AckRequest, _ ...grpc.CallOption) (*jobqv1.AckResponse, error) {
	f.acks <- req
	return &jobqv1.AckResponse{}, nil
}

func (f *fakeClient) Nack(_ context.Context, req *jobqv1.NackRequest, _ ...grpc.CallOption) (*jobqv1.NackResponse, error) {
	f.nacks <- req
	if f.onNack != nil {
		f.onNack()
	}
	return &jobqv1.NackResponse{}, nil
}

func (f *fakeClient) Heartbeat(_ context.Context, req *jobqv1.HeartbeatRequest, _ ...grpc.CallOption) (*jobqv1.HeartbeatResponse, error) {
	f.beats <- req
	return &jobqv1.HeartbeatResponse{LeaseExpiresAt: timestamppb.New(time.Now().Add(time.Duration(req.LeaseSeconds) * time.Second))}, f.beatErr
}

func TestPollBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newClient()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var polls []time.Time
		client.onPoll = func() (*jobqv1.DequeueResponse, error) {
			polls = append(polls, time.Now())
			switch len(polls) {
			case 7:
				return &jobqv1.DequeueResponse{}, nil
			case 9:
				time.AfterFunc(time.Millisecond, cancel)
			}
			return nil, status.Error(codes.Unavailable, "offline")
		}
		err := Run(ctx, client, Config{}, func(context.Context, *jobqv1.Job) error {
			return errors.New("unexpected job")
		})
		if err != nil || len(polls) != 9 || time.Since(polls[8]) != time.Millisecond {
			t.Fatalf("expected cancellation during backoff: polls=%d err=%v", len(polls), err)
		}
		for i, bounds := range [][2]time.Duration{{1, 2}, {2, 4}, {4, 8}, {8, 16}, {15, 30}, {15, 30}, {1, 1}, {1, 2}} {
			d := polls[i+1].Sub(polls[i])
			if d < bounds[0]*time.Second || d > bounds[1]*time.Second {
				t.Fatalf("delay after poll %d: %s outside %v seconds", i+1, d, bounds)
			}
		}
	})
}

func TestDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newClient()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		done := make(chan error, 1)
		cfg := Config{Concurrency: 2, Lease: 3 * time.Second, Queues: []string{"email"}}
		go func() {
			done <- Run(ctx, client, cfg, func(ctx context.Context, job *jobqv1.Job) error {
				<-release
				return ctx.Err()
			})
		}()
		synctest.Wait()
		if len(client.polls) != 2 {
			t.Fatalf("got %d polls, want 2", len(client.polls))
		}
		if req := <-client.polls; req.GetLeaseSeconds() != 3 || req.GetQueues()[0] != "email" {
			t.Fatalf("unexpected poll: %v", req)
		}
		cancel()
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()
		if len(client.beats) != 4 {
			t.Fatalf("expected two renewals per claim, got %d", len(client.beats))
		}
		if beat := <-client.beats; beat.JobId != "job" || beat.ClaimToken != "token" || beat.LeaseSeconds != 3 {
			t.Fatalf("unexpected heartbeat: %v", beat)
		}
		close(release)
		if err := <-done; err != nil || len(client.acks) != 2 || len(client.nacks) != 0 || len(client.polls) != 1 {
			t.Fatalf("unexpected shutdown: %v, acks=%d nacks=%d polls remaining=%d", err, len(client.acks), len(client.nacks), len(client.polls))
		}
	})
}

func TestHandlerFailure(t *testing.T) {
	for _, msg := range []string{"timeout", "handler panicked"} {
		t.Run(msg, func(t *testing.T) {
			client := newClient()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := Run(ctx, client, Config{}, func(context.Context, *jobqv1.Job) error {
				cancel()
				if msg == "handler panicked" {
					panic("private detail")
				}
				return errors.New(msg)
			})
			if err != nil || len(client.nacks) != 1 || len(client.acks) != 0 {
				t.Fatalf("expected one nack: %v", err)
			}
			if req := <-client.nacks; req.JobId != "job" || req.ClaimToken != "token" || req.ErrorMessage != msg {
				t.Fatalf("unexpected nack: %v", req)
			}
		})
	}
}

func TestCancelActiveHandler(t *testing.T) {
	for _, lost := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			client := newClient()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if lost {
				client.beatErr = status.Error(codes.FailedPrecondition, "expired")
			}
			start := time.Now()
			err := Run(ctx, client, Config{Lease: 3 * time.Second, ShutdownTimeout: 2 * time.Second}, func(ctx context.Context, _ *jobqv1.Job) error {
				if !lost {
					cancel()
				}
				<-ctx.Done()
				cancel()
				return nil
			})
			want := 2 * time.Second
			if lost {
				want = time.Second
			}
			if err != nil || time.Since(start) != want || len(client.acks)+len(client.nacks) != 0 {
				t.Fatalf("lost=%v: expected cancellation at %v without settlement, elapsed=%v err=%v", lost, want, time.Since(start), err)
			}
		})
	}
}
