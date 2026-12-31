#!/usr/bin/env bash
set -euo pipefail

jobs=$1
vus=$2
if ! [[ $jobs =~ ^[1-9][0-9]*$ && $vus =~ ^[1-9][0-9]*$ ]] || (( vus > jobs )); then
    echo "Expected positive integers with jobs >= vus" >&2
    exit 2
fi
url='postgres://postgres:bench@127.0.0.1/postgres?sslmode=disable'
if [[ -n ${POOL_MAX:-} ]]; then
    if ! [[ $POOL_MAX =~ ^[1-9][0-9]*$ ]] || (( POOL_MAX > 95 )); then
        echo "POOL_MAX must be between 1 and 95" >&2
        exit 2
    fi
    url+="&pool_max_conns=$POOL_MAX"
fi

tmp=$(mktemp -d)
db=
server=
load=
cleanup() {
    if [[ -n $load ]]; then docker rm -f "$load" >/dev/null 2>&1 || true; fi
    if [[ -n $server ]]; then docker rm -f "$server" >/dev/null || true; fi
    if [[ -n $db ]]; then docker rm -fv "$db" >/dev/null || true; fi
    rm -rf "$tmp"
}
trap cleanup EXIT

# Share the database's network namespace. Only Goose needs a host port.
image=postgres:19-alpine
CGO_ENABLED=0 GOOS=linux go build -o "$tmp/jobqd" ./cmd/jobqd
nap=1min
if [[ ${FAST_AUTOVACUUM:-0} == 1 ]]; then nap=1s; fi
db=$(docker run -d -e POSTGRES_PASSWORD=bench -p 127.0.0.1::5432 "$image" \
    postgres -c "autovacuum_naptime=$nap")
addr=$(docker port "$db" 5432/tcp)
for i in {1..60}; do
    if docker exec "$db" pg_isready -q -h 127.0.0.1 -U postgres; then break; fi
    sleep 0.5
done
goose -dir migrations postgres "postgres://postgres:bench@$addr/postgres?sslmode=disable" up
if [[ ${WITHOUT_CLAIM_INDEX:-0} == 1 ]]; then
    docker exec "$db" psql -X -U postgres -c 'DROP INDEX jobs_claim_order_idx'
fi
server=$(docker run -d --network "container:$db" -v "$tmp/jobqd:/jobqd:ro" \
    -e DATABASE_URL="$url" \
    "$image" /jobqd)
for i in {1..40}; do
    if docker exec "$db" nc -z 127.0.0.1 9090; then break; fi
    if (( i == 40 )); then docker logs "$server"; exit 1; fi
    sleep 0.25
done

for phase in enqueue drain; do
    if [[ $phase == drain && ${ANALYZE_BACKLOG:-0} == 1 ]]; then
        docker exec "$db" psql -X -U postgres -c 'ANALYZE jobs'
    fi
    echo "$phase: $jobs jobs, $vus virtual users"
    load="jobq-k6-${db:0:12}"
    docker run --rm --name "$load" --network "container:$db" -v "$PWD/benchmarks:/bench:ro" \
        grafana/k6:1.4.2 run --quiet -e PHASE="$phase" -e JOBS="$jobs" -e VUS="$vus" /bench/queue.js
    load=
done

# Close pgx connections to flush PostgreSQL statistics before inspection.
docker stop "$server" >/dev/null
docker logs "$server" 2>&1 | grep 'jobqd: shutting down'
counts=$(docker exec "$db" psql -XAt -U postgres -c "
    SELECT count(*), count(DISTINCT payload->>'seq'),
        count(*) FILTER (WHERE state = 'succeeded' AND attempts = 1
            AND claim_token IS NULL AND lease_expires_at IS NULL)
    FROM jobs")
echo "Total | distinct submissions | succeeded in one attempt: $counts"
[[ $counts == "$jobs|$jobs|$jobs" ]]

if [[ ${INSPECT_MVCC:-0} == 1 ]]; then
    docker exec -i "$db" psql -X -v ON_ERROR_STOP=1 -U postgres < benchmarks/mvcc.sql
fi
