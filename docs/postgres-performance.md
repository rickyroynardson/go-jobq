# Connection waits and PostgreSQL maintenance

## How much time does pgx spend waiting?

Run this [benchmark](benchmark.md) with `POOL_MAX` set to 4, 8 and 16. Keep the virtual users, backlog and `ANALYZE` setting fixed. Each run uses a fresh database.

```sh
POOL_MAX=8 ANALYZE_BACKLOG=1 INSPECT_MVCC=1 just benchmark 10000 16
```

`POOL_MAX` sets `pool_max_conns` in the benchmark server's database URL. Omit it to use pgx's default. At shutdown, `jobqd` logs a snapshot of cumulative pool statistics across both phases:

- `acquires`: successful checkouts. The runs below predate [readiness probes](health.md): one startup ping, 10,000 enqueues, 10,000 claims and 10,000 acknowledgments. Current runs also include periodic pool pings.
- `waited`: successful checkouts that waited for a connection to be returned or constructed. Initial connection creation counts too.
- `total_wait`: sum across concurrent callers. It can exceed wall time. Divide by `waited` for the mean delay among callers that waited, when nonzero.
- `canceled`: checkouts canceled before acquisition. These are excluded from successful waits.

Two local runs per limit, in order 4, 8, 16, 16, 8, 4. Each run completed all jobs in one attempt with zero canceled checkouts.

| Pool limit | Waited out of 30,001 | Total wait (s) | Drain jobs/s | Drain p95 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 29,973 / 29,979 | 157 / 234 | 1,063 / 694 | 24 / 42 |
| 8 | 29,675 / 29,486 | 69 / 55 | 1,736 / 1,550 | 15 / 16 |
| 16 | 16 / 16 | 0.23 / 0.41 | 2,407 / 1,575 | 11 / 18 |

With 16 synchronous callers, 16 connections almost eliminated waiting. Throughput still varied substantially. Keep the server default until testing the intended workload. Budget connections across replicas and leave room for maintenance and other clients.

## Why do 10,000 jobs generate 20,000 updates?

PostgreSQL's multiversion concurrency control (MVCC) lets readers keep seeing older row versions while writers create new ones. Each claim and acknowledgment changes `state`, which determines partial index membership. These updates require index maintenance; the six runs recorded zero heap-only tuple (HOT) updates.

`INSPECT_MVCC=1` runs [inspection SQL](../benchmarks/mvcc.sql) after the timed phases. The runner stops the server to flush backend statistics. It then compares `pg_stat_user_tables` estimates with a physical heap scan using `pgstattuple`, runs `VACUUM (ANALYZE)`, and scans again.

In the six runs, `n_dead_tup` estimated 20,000 dead versions, but the scans found only 33–344. PostgreSQL can prune obsolete versions during page access before vacuum runs. The estimates and physical counts measure different things. Manual vacuum brought the dead count to zero and increased reusable space without shrinking the heap files. The 10,000 succeeded jobs remained live; [retention](retention.md) controls their deletion.

## Observe autovacuum during a short run

```sh
FAST_AUTOVACUUM=1 POOL_MAX=8 ANALYZE_BACKLOG=1 INSPECT_MVCC=1 just benchmark 10000 16
```

The six short runs saw no automatic vacuum or analyze cycles. Reducing `autovacuum_naptime` from one minute to one second in the disposable database gave the launcher more opportunities to check thresholds. One run recorded 9 automatic vacuums and 14 automatic analyzes. The physical scan found zero dead versions before manual vacuum.

`VACUUM` makes obsolete space reusable; `ANALYZE` refreshes planner statistics. Their automatic schedules depend on workload and thresholds. The one-second setting demonstrates the mechanism. Longer mixed workloads are needed before tuning production settings.
