#!/usr/bin/env bash
# Measures what an idle hookshot costs the database, and how long a lone
# event waits before it's delivered when the workers are idle.
#   ./loadtest/idle.sh                    # 30s idle window, 60 events at 2/s
#   IDLE_SECONDS=60 EVENTS=120 GAP=0.5 ./loadtest/idle.sh
# Assumes `docker compose up` with a non-failing receiver:
#   RECEIVER_FAIL_RATE=0 RECEIVER_STALL_RATE=0 docker compose up -d --build
#
# Idle DB load is read from inside the Postgres container: committed
# transactions per second (pg_stat_database) and the container's CPU time
# (cgroup cpu.stat) over the window, with no traffic at all.
# Delivery latency is enqueue -> 2xx at the receiver (completed_at -
# created_at), computed in Postgres for the events this run sent. GAP seconds
# apart is long enough that every event finds the workers idle.
set -euo pipefail
cd "$(dirname "$0")/.."

IDLE_SECONDS=${IDLE_SECONDS:-30}
EVENTS=${EVENTS:-60}
GAP=${GAP:-0.5}
BASE_URL=${BASE_URL:-http://localhost:8080}
PSQL=(docker compose exec -T postgres psql -U hookshot -d hookshot -At -F ' ')

if [ "$("${PSQL[@]}" -c 'SELECT count(*) FROM endpoints')" = "0" ]; then
  curl -sf -XPOST "$BASE_URL/v1/endpoints" \
    -d '{"url":"http://receiver:9000/hook","max_concurrency":64}' >/dev/null
fi

until [ "$("${PSQL[@]}" -c "SELECT count(*) FROM deliveries WHERE status <> 'succeeded'")" = "0" ]; do sleep 1; done
sleep 5 # let stats from earlier activity flush

commits() { "${PSQL[@]}" -c "SELECT xact_commit FROM pg_stat_database WHERE datname = 'hookshot'"; }
cpu_usec() { docker compose exec -T postgres awk '/^usage_usec/ {print $2}' /sys/fs/cgroup/cpu.stat; }

echo "idle for ${IDLE_SECONDS}s..."
c0=$(commits); u0=$(cpu_usec); t0=$(date +%s)
sleep "$IDLE_SECONDS"
c1=$(commits); u1=$(cpu_usec); t1=$(date +%s)
# Each sample is itself a transaction (one per commits() call); negligible.
awk -v c="$((c1 - c0))" -v u="$((u1 - u0))" -v s="$((t1 - t0))" \
  'BEGIN { printf "idle: xact_commit_per_s=%.1f postgres_cpu_pct=%.2f\n", c / s, 100 * u / (s * 1e6) }'

echo "sending ${EVENTS} events, one every ${GAP}s..."
RUN=$(date +%s)
for i in $(seq 1 "$EVENTS"); do
  curl -sf -XPOST "$BASE_URL/v1/events" -H "Idempotency-Key: idle-$RUN-$i" \
    -d '{"type":"idle.test","payload":{}}' >/dev/null
  sleep "$GAP"
done
until [ "$("${PSQL[@]}" -c "SELECT count(*) FROM deliveries WHERE status <> 'succeeded'")" = "0" ]; do sleep 1; done

"${PSQL[@]}" <<SQL
SELECT 'deliveries=' || count(*),
       'p50_ms='     || round(1000 * extract(epoch FROM percentile_cont(0.50) WITHIN GROUP (ORDER BY d.completed_at - d.created_at))::numeric, 2),
       'p90_ms='     || round(1000 * extract(epoch FROM percentile_cont(0.90) WITHIN GROUP (ORDER BY d.completed_at - d.created_at))::numeric, 2),
       'p99_ms='     || round(1000 * extract(epoch FROM percentile_cont(0.99) WITHIN GROUP (ORDER BY d.completed_at - d.created_at))::numeric, 2),
       'max_ms='     || round(1000 * extract(epoch FROM max(d.completed_at - d.created_at))::numeric, 2)
FROM deliveries d JOIN events e ON e.id = d.event_id
WHERE e.idempotency_key LIKE 'idle-$RUN-%';
SQL
