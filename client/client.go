// Package client connects jobq producers and workers to a set of replicas.
package client

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"google.golang.org/grpc"
	_ "google.golang.org/grpc/health" // Enable gRPC's client-side health watcher.
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

// NewConn creates a lazy round-robin channel for a static list of host:port
// addresses. Supply transport credentials through opts. The caller owns Close.
// This helper sets no retry policy. For TLS, set the shared service authority.
func NewConn(addrs []string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if len(addrs) == 0 {
		return nil, errors.New("client: at least one jobqd address is required")
	}
	var state resolver.State
	seen := make(map[string]bool)
	for _, raw := range addrs {
		addr := strings.TrimSpace(raw)
		host, port, err := net.SplitHostPort(addr)
		n, portErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || strings.ContainsAny(host, "/ \t\r\n") || portErr != nil || n == 0 {
			return nil, fmt.Errorf("client: expected host:port, got %q", raw)
		}
		if !seen[addr] {
			state.Addresses = append(state.Addresses, resolver.Address{Addr: addr})
			seen[addr] = true
		}
	}
	// Scope the resolver to this channel so independent apps and tests don't
	// change one another's replica lists through gRPC's global registry.
	r := manual.NewBuilderWithScheme("jobq")
	r.InitialState(state)
	opts = append(opts, grpc.WithResolvers(r),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}],"healthCheckConfig":{"serviceName":"jobq.v1.JobQueueService"}}`))
	return grpc.NewClient("jobq:///jobqd", opts...)
}
