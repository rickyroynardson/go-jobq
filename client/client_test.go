package client

import (
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestNewConn(t *testing.T) {
	creds := grpc.WithTransportCredentials(insecure.NewCredentials())
	for _, addrs := range [][]string{
		nil, {""}, {"localhost"}, {":9090"}, {"host:0"}, {"host:65536"},
		{"host:http"}, {"localhost:9090", " "}, {"dns:///host:9090"},
	} {
		if conn, err := NewConn(addrs, creds); err == nil {
			conn.Close()
			t.Errorf("accepted %q", addrs)
		}
	}
	if conn, err := NewConn([]string{"localhost:9090"}); err == nil {
		conn.Close()
		t.Fatal("accepted missing credentials")
	}
	conn, err := NewConn([]string{" localhost:9090 ", "localhost:9090", "[::1]:9091"}, creds)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}
