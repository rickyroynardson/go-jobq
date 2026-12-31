# Queue benchmark

Run from the repository root with Go, Docker, Goose, Bash and `just` installed:

```sh
just benchmark             # 10,000 jobs, 8 virtual users
just benchmark 10000 32    # same workload, more concurrency
```

The [runner](../benchmarks/run.sh) builds a Linux `jobqd`, migrates a disposable PostgreSQL 19 database and runs k6 1.4.2 in Docker. It removes the containers and database on exit. It leaves the development database alone.

Each virtual user reuses one gRPC connection. The first phase enqueues small, unkeyed jobs into one queue. The second drains that backlog with an immediate `Ack` after each `Dequeue`. There is no handler work, telemetry export, retention, or concurrent producer traffic during draining.

Read `jobs_completed` for throughput, `job_duration` for elapsed time per successful iteration excluding connection setup, and `grpc_req_duration` for individual RPCs. Each phase must complete the requested job count within the k6 scenario (10 minutes plus graceful stop). PostgreSQL must show the same number of rows, distinct submission IDs and first-attempt successes with cleared leases and tokens.

## Local baseline

One run per setting, 10,000 jobs each, sharing an ARM64 Docker VM with 8 CPUs and about 4 GB RAM:

| Virtual users | Enqueue jobs/s | Enqueue p95 | Drain jobs/s | Dequeue + Ack p95 |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 1,450 | 12 ms | 559 | 26 ms |
| 32 | 2,093 | 24 ms | 587 | 96 ms |

Both runs passed the database checks. At 32 users, drain throughput rose about 5% while p95 latency more than tripled. Repeat runs on the same machine before drawing conclusions. Check pool wait times and PostgreSQL query plans before changing indexes.
