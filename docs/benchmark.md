# Queue benchmark

Run from the repository root with Go, Docker, Goose, Bash and `just` installed:

```sh
just benchmark             # 10,000 jobs, 8 virtual users
just benchmark 10000 32    # same workload, more concurrency
```

The [runner](../benchmarks/run.sh) builds a Linux `jobqd`, migrates a disposable PostgreSQL 19 database and runs k6 1.4.2 in Docker. It removes the containers and database on exit. It leaves the development database alone.

For connection limits, pool waits, dead row versions and vacuum experiments, see [PostgreSQL performance](postgres-performance.md).

Each virtual user reuses one gRPC connection. The first phase enqueues small, unkeyed jobs into one queue. The second drains that backlog with an immediate `Ack` after each `Dequeue`. There is no handler work, telemetry export, retention, or concurrent producer traffic during draining.

Read `jobs_completed` for throughput, `job_duration` for elapsed time per successful iteration excluding connection setup, and `grpc_req_duration` for individual RPCs. Each phase must complete the requested job count within the k6 scenario (10 minutes plus graceful stop). PostgreSQL must show the same number of rows, distinct submission IDs and first-attempt successes with cleared leases and tokens.

## Local baseline before the claim index (`58b8015`)

One run per setting, 10,000 jobs each, sharing an ARM64 Docker VM with 8 CPUs and about 4 GB RAM:

| Virtual users | Enqueue jobs/s | Enqueue p95 | Drain jobs/s | Dequeue + Ack p95 |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 1,450 | 12 ms | 559 | 26 ms |
| 32 | 2,093 | 24 ms | 587 | 96 ms |

Both runs passed the database checks. At 32 users, drain throughput rose about 5% while p95 latency more than tripled. This motivated a closer look at the work PostgreSQL does for each claim.

## Dequeue plans

Run `just explain-dequeue` with Docker running. The [experiment](../internal/server/dequeue_plan_test.go) captures the repository's SQL, seeds 90,000 completed jobs and 10,000 queued jobs, and runs `ANALYZE` to refresh planner statistics. Each case runs with the same SQL, first without the claim index (`baseline=true`), then with it. `EXPLAIN ANALYZE` executes the updates, so each transaction rolls back in a disposable database.

Read the `candidate` section from the scan upward. Look for `actual rows`, `Rows Removed by Filter`, `Sort`, and `Index Cond`. Buffer hits count page accesses served from PostgreSQL's cache. A cached scan still costs CPU.

| Poll | Without claim index | With claim index |
| --- | --- | --- |
| 10,000 ready jobs | Bitmap scan fed 10,000 rows into a sort | Ordered scan returned one row without a sort |
| Different queue | Filter rejected 10,000 rows | Filter still rejected 10,000 rows |
| All scheduled for tomorrow | No claim | `Index Cond: (run_at <= now())` bounds the scan |

`LIMIT 1` only helps once PostgreSQL knows which row comes first. A bitmap combines matching row locations and loses scheduling order. The [partial B-tree](../migrations/20261231025808_index_claim_order.sql) stores `(run_at, created_at, id)` in claim order for queued and running jobs with attempts left. PostgreSQL can walk it until it finds an eligible, unlocked row.

The first index trial scanned all 10,000 future jobs because `run_at` was checked only for queued jobs. Every running job already passed `run_at` when claimed, so the query now applies that bound to both states. Running jobs still require an expired lease.

The index costs disk space and write work on job transitions. Queue names and lease deadlines aren't leading keys, so selective queue filters or many active leases can still be expensive. Plans vary with statistics and prepared statement reuse. Check the [claim and cleanup SQL](dequeue-sql.md) before interpreting timings.

## Does the index improve throughput?

Run all four settings separately. `WITHOUT_CLAIM_INDEX=1` drops the index only in the disposable database. `ANALYZE_BACKLOG=1` refreshes planner statistics after enqueue, outside the timed phases.

```sh
WITHOUT_CLAIM_INDEX=1 just benchmark 10000 8
just benchmark 10000 8
ANALYZE_BACKLOG=1 WITHOUT_CLAIM_INDEX=1 just benchmark 10000 8
ANALYZE_BACKLOG=1 just benchmark 10000 8
```

Two runs per setting, using the same revised dequeue SQL throughout. Each cell shows both runs. All 80,000 jobs succeeded on their first attempt.

| Before drain | Claim index | Enqueue jobs/s | Drain jobs/s | Drain p95 (ms) |
| --- | --- | ---: | ---: | ---: |
| No manual analyze | Off | 3,459 / 3,249 | 827 / 861 | 15 / 15 |
| No manual analyze | On | 3,791 / 2,206 | 772 / 742 | 16 / 19 |
| `ANALYZE jobs` | Off | 4,008 / 3,898 | 828 / 721 | 14 / 17 |
| `ANALYZE jobs` | On | 4,034 / 4,059 | 1,722 / 1,514 | 7 / 9 |

**Decision:** Keep the index for backlogs with current statistics. Average drain throughput rose from 775 to 1,618 jobs/s with an explicit refresh. Without it, the average fell from 844 to 757 jobs/s. Enqueue results varied too much to estimate the extra write cost reliably.

PostgreSQL estimates how many rows match before choosing a scan. A burst of inserts into an empty table can finish before autoanalyze refreshes those estimates. This could explain the difference; k6 did not record individual query plans. The server leaves statistics maintenance to PostgreSQL. For a slow queue, check `last_analyze`, `last_autoanalyze` and `n_mod_since_analyze` in `pg_stat_user_tables` alongside the actual plan.
