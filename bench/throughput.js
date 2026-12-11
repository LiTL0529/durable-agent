// k6 throughput test: create bench runs at a constant arrival rate.
//   k6 run -e API=http://localhost:8080 -e RATE=200 -e STEPS=10 bench/throughput.js
// Then watch /api/stats (stepsPerSecond) or the Grafana dashboard until the backlog drains.
import http from 'k6/http';
import { check } from 'k6';

const API = __ENV.API || 'http://localhost:8081';
const RATE = parseInt(__ENV.RATE || '100');      // new runs per second
const STEPS = parseInt(__ENV.STEPS || '10');     // activities per run
const STEP_MS = parseInt(__ENV.STEP_MS || '0');  // simulated activity time

export const options = {
  scenarios: {
    create_runs: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
  },
  thresholds: { http_req_failed: ['rate<0.01'] },
};

export default function () {
  const res = http.post(`${API}/api/runs`, JSON.stringify({ type: 'bench', input: { steps: STEPS, activityMillis: STEP_MS } }),
    { headers: { 'Content-Type': 'application/json' } });
  check(res, { created: (r) => r.status === 201 });
}

export function teardown() {
  console.log('stats: ' + http.get(`${API}/api/stats`).body);
}
