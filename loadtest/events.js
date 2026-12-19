// Publishes events at a fixed arrival rate.
//   k6 run -e RATE=500 -e DURATION=60s loadtest/events.js
// Each request carries a unique Idempotency-Key. Delivery-side numbers
// (throughput, enqueue-to-delivery latency) are read from Postgres afterwards
// by loadtest/run.sh, since k6 only sees the API.
import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const RUN = __ENV.RUN_ID || `${Date.now()}`;

export const options = {
  discardResponseBodies: true,
  scenarios: {
    publish: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 500),
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 100,
      maxVUs: 1000,
    },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(90)', 'p(99)', 'max'],
  thresholds: {
    http_req_failed: ['rate<0.001'],
  },
};

export default function () {
  const n = exec.scenario.iterationInTest;
  const res = http.post(
    `${BASE}/v1/events`,
    JSON.stringify({ type: 'order.created', payload: { order_id: n, amount_cents: 1299, items: ['sku-1', 'sku-2'] } }),
    { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `load-${RUN}-${n}` } },
  );
  check(res, { 'accepted (202)': (r) => r.status === 202 });
}
