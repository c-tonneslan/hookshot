#!/usr/bin/env bash
# Runs one load step against a running stack and prints API and delivery stats.
#   RATE=500 DURATION=60s ./loadtest/run.sh
# Assumes `docker compose up` with a non-failing receiver:
#   RECEIVER_FAIL_RATE=0 RECEIVER_STALL_RATE=0 docker compose up -d --build
set -euo pipefail
cd "$(dirname "$0")/.."

RATE=${RATE:-500}
DURATION=${DURATION:-60s}
BASE_URL=${BASE_URL:-http://localhost:8080}
PSQL=(docker compose exec -T postgres psql -U hookshot -d hookshot -At -F ' ')

# One endpoint pointing at the receiver, created on first run.
if [ "$("${PSQL[@]}" -c 'SELECT count(*) FROM endpoints')" = "0" ]; then
  curl -sf -XPOST "$BASE_URL/v1/endpoints" \
    -d '{"url":"http://receiver:9000/hook","max_concurrency":64}' >/dev/null
fi

mkdir -p loadtest/results
START=$("${PSQL[@]}" -c "SELECT now()")
k6 run --quiet -e RATE="$RATE" -e DURATION="$DURATION" -e BASE_URL="$BASE_URL" \
  --summary-export "loadtest/results/k6-${RATE}.json" loadtest/events.js

echo "waiting for the queue to drain..."
until [ "$("${PSQL[@]}" -c "SELECT count(*) FROM deliveries WHERE status <> 'succeeded'")" = "0" ]; do sleep 1; done

echo "delivery stats for this step (enqueue -> 2xx at receiver):"
"${PSQL[@]}" <<SQL
SELECT 'deliveries='       || count(*),
       'throughput_per_s=' || round(count(*) / extract(epoch FROM max(completed_at) - min(created_at)), 1),
       'p50_ms='           || round(1000 * extract(epoch FROM percentile_cont(0.50) WITHIN GROUP (ORDER BY completed_at - created_at))::numeric, 1),
       'p99_ms='           || round(1000 * extract(epoch FROM percentile_cont(0.99) WITHIN GROUP (ORDER BY completed_at - created_at))::numeric, 1),
       'max_ms='           || round(1000 * extract(epoch FROM max(completed_at - created_at))::numeric, 1)
FROM deliveries WHERE created_at >= '$START';
SQL
