import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const mode = __ENV.TEST_MODE || 'ingest';
const rate = Number(__ENV.REQUEST_RATE || 500);
const seconds = Number(__ENV.DURATION_SECONDS || 300);
const origin = __ENV.SERVICE_ORIGIN || 'http://127.0.0.1:18081';
const requireMinimum = Number(__ENV.MIN_SUCCESSFUL_RPS || Math.floor(rate * 0.99));
const successful = new Counter('successful_requests');
const cacheHits = new Counter('cache_hits');
const thresholds = {
  checks: ['rate>=0.99'],
  http_req_failed: ['rate<0.01'],
  http_req_duration: ['p(95)<50'],
  successful_requests: [`count>=${requireMinimum * seconds}`],
  dropped_iterations: [`count<${rate * seconds * 0.01}`],
};
if (mode === 'cache') {
  thresholds.cache_hits = [`count>=${requireMinimum * seconds}`];
}

export const options = {
  scenarios: {
    requests: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: `${seconds}s`,
      preAllocatedVUs: Math.max(30, Math.ceil(rate / 8)),
      maxVUs: Math.max(250, Math.ceil(rate / 2)),
      gracefulStop: '5s',
    },
  },
  summaryTimeUnit: 'ms',
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
  discardResponseBodies: true,
};

export default function () {
  const params = { timeout: '2s' };
  let response;
  if (mode === 'ingest') {
    const anomalous = Math.random() < 0.02;
    const event = {
      timestamp: new Date().toISOString(),
      cpu: 38 + 4 * Math.random() + (anomalous ? 30 : 0),
      rps: 480 + 40 * Math.random() + (anomalous ? 230 : 0),
    };
    response = http.post(`${origin}/metrics`, JSON.stringify(event), {
      ...params, headers: { 'Content-Type': 'application/json' },
    });
  } else {
    response = http.get(`${origin}/analyze${mode === 'bypass' ? '?cache=off' : ''}`, params);
  }
  const ok = check(response, {
    'HTTP 200 and expected cache mode': (res) => res.status === 200 && (
      mode === 'ingest' || res.headers['X-Analysis-Cache'] === (mode === 'cache' ? 'hit' : 'bypass')
    ),
  });
  successful.add(ok ? 1 : 0);
  cacheHits.add(response.headers['X-Analysis-Cache'] === 'hit' ? 1 : 0);
}
