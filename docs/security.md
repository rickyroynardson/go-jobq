# Mutual TLS and RPC permissions

With no TLS configuration, `jobqd` accepts unauthenticated plaintext on its configured listener (default `:9090`). Use `JOBQD_GRPC_ADDR=127.0.0.1:9090` for local development. **Anyone who can reach a plaintext listener can call every enabled RPC**, including admin methods if enabled.

Set all three server paths below to require TLS 1.3 and verified client certificates. An incomplete configuration or unreadable key pair fails startup. Clients verify the server certificate and name. The server checks the client certificate chain against `JOBQD_TLS_CLIENT_CA_FILE`, then checks URI subject alternative names (SANs) on the client leaf:

| URI SAN | Allowed RPCs |
| --- | --- |
| `urn:jobq:producer` | Enqueue |
| `urn:jobq:worker` | Dequeue, Ack, Nack, Heartbeat |
| `urn:jobq:admin` | ListFailedJobs and RetryFailedJob, only with `JOBQD_ADMIN_ENABLED=true` |

Roles are additive and apply across all queues. Admin grants no implicit producer or worker access. Any verified client can call health and reflection. Missing or untrusted client certificates fail the handshake. A verified client without the required role receives `PermissionDenied`. Claim tokens and lease checks still apply.

Use a dedicated client CA that controls who can obtain each URI. A client allowed to choose arbitrary SANs could grant itself admin permissions. Keep private keys separate and restart processes to load replacements. There is no certificate hot reload, revocation lookup or per-queue isolation. The settings cover gRPC only; configure database and telemetry transport separately.

## Local demo

Run `just demo-certs` with OpenSSL 3. This creates seven-day credentials in a new, Git-ignored `.jobq-certs` directory. The [script](../examples/mtls.sh) shares one disposable CA for this demo and removes its signing key. It refuses to overwrite an existing directory.

Use a [migrated local database](../examples/README.md). Start each command below from the repository root in its own terminal.

```sh
JOBQD_GRPC_ADDR=127.0.0.1:9090 JOBQD_ADMIN_ENABLED=true \
JOBQD_TLS_CERT_FILE=.jobq-certs/server.pem JOBQD_TLS_KEY_FILE=.jobq-certs/server.key \
JOBQD_TLS_CLIENT_CA_FILE=.jobq-certs/ca.pem go run ./cmd/jobqd
```

```sh
JOBQ_TLS_SERVER_NAME=localhost JOBQ_TLS_CA_FILE=.jobq-certs/ca.pem \
JOBQ_TLS_CERT_FILE=.jobq-certs/worker.pem JOBQ_TLS_KEY_FILE=.jobq-certs/worker.key \
go run ./examples/worker
```

```sh
JOBQ_TLS_SERVER_NAME=localhost JOBQ_TLS_CA_FILE=.jobq-certs/ca.pem \
JOBQ_TLS_CERT_FILE=.jobq-certs/producer.pem JOBQ_TLS_KEY_FILE=.jobq-certs/producer.key \
go run ./examples/producer
```

Inspect failures with the admin certificate. Repeat with `worker.pem` and `worker.key` to verify access is denied.

```sh
grpcurl -cacert .jobq-certs/ca.pem -cert .jobq-certs/admin.pem -key .jobq-certs/admin.key \
  -d '{}' 127.0.0.1:9090 jobq.v1.JobAdminService/ListFailedJobs
```

The `JOBQ_TLS_*` variables configure the example programs. SDK users own the connection: pass `grpc.WithTransportCredentials(credentials.NewTLS(cfg))` to `grpc.NewClient` or `client.NewConn`, with `cfg.RootCAs`, `cfg.Certificates` and the shared `cfg.ServerName` set. Use separate connections when producer and worker credentials differ.

Run `go test -v -run '^TestMutualTLS$' ./internal/server` with Docker and OpenSSL 3 for the isolated integration test.
