# Queue alerts

Start the [observability stack and jobqd](observability.md#local-prometheus-tempo-loki-and-grafana). Open [Prometheus Alerts](http://127.0.0.1:9091/alerts) for conditions and summaries. The [Grafana overview](http://127.0.0.1:3000/d/jobq-overview/job-queue-overview) shows alert history and replica counts. This local stack evaluates alerts without sending external notifications.

Prometheus evaluates [the rules](../deploy/observability/alerts.yaml) every 15 seconds. A condition is **pending** until it persists for the entire hold period, then **firing**. It clears when the condition stops. These starting thresholds assume one shared database per monitoring stack.

| Alert | Condition | Hold | First check |
| --- | --- | --- | --- |
| `JobqBacklog` | Oldest eligible attempt waited over 5 minutes | 2m | Check worker capacity and queue subscriptions. Future jobs are excluded. |
| `JobqExpiredLeases` | At least one lease remains expired at each evaluation | 2m | Check worker crashes, heartbeat errors and whether workers are polling. |
| `JobqHighFailureRate` | At least 5 failures and over 10% of terminal outcomes failed in the last 5 minutes | 1m | Inspect [dead letters](dead-letters.md) and handler errors. |
| `JobqNoReadyReplicas` | Every reporting replica is unready | 1m | Check PostgreSQL and [pool waits](postgres-performance.md). |
| `JobqReplicaUnready` | Both ready and unready replicas report | 2m | Compare connectivity and load across replicas. |
| `JobqTelemetryMissing` | No readiness sample newer than 90 seconds | 2m | Check `jobqd`, OTLP settings and `up{job="jobq-collector"}`. |
| `JobqSnapshotStale` | A replica is ready but no queue snapshot is newer than 90 seconds | 2m | Check statistics query latency, migrations and database permissions. |

## Reading the signals

- The Collector is the scrape target. Its `up` status only confirms that Prometheus can scrape it. `jobqd_ready` reports each server's cached [readiness](health.md). A stopped process ages out of the reporting set. Detecting a missing member while other replicas stay ready requires an expected replica count from deployment infrastructure.
- The Collector preserves export timestamps. The rules add elapsed time since export to the reported snapshot age and select the freshest replica. This prevents stale backlog data from firing alarms or multiple servers counting the same jobs twice.
- Terminal outcomes are successes plus final failures. The rules estimate changes per counter before summing across processes, so restarts are handled separately. `increase` extrapolates from sampled values; a first event before the first sample can be missed. Use the database to confirm exact counts.

## Verify

Run `just test-alerts` with Docker running. It checks the Prometheus configuration and exercises the rules against [synthetic samples](../deploy/observability/alerts.test.yaml), including stale exports, low traffic, partial outages and recovery. No running stack is required.

To see a pending alert in a disposable local environment, stop PostgreSQL while the instrumented server keeps running. After the next failed probe, metric export, scrape and evaluation, `JobqNoReadyReplicas` becomes pending. Restore PostgreSQL to clear it. Stopping only `jobqd` instead eventually triggers `JobqTelemetryMissing`.
