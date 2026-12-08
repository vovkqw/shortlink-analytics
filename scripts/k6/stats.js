import http from 'k6/http';
import { check } from 'k6';
import { Rate } from 'k6/metrics';

const baseURL = __ENV.BASE_URL || 'http://localhost:8080';
const codesPath = __ENV.CODES_FILE || './codes.txt';
const apiKey = __ENV.API_KEY;
if (!apiKey) {
  throw new Error('API_KEY is required');
}

const codes = open(codesPath)
  .split(/\r?\n/)
  .map((code) => code.trim())
  .filter((code) => code.length > 0);
if (codes.length === 0) {
  throw new Error(`no codes found in ${codesPath}; run scripts/k6/seed.sh first`);
}

const code = __ENV.CODE || codes[0];
const to = new Date(Date.now() - 60 * 1000).toISOString();
const from = new Date(Date.now() - 7 * 24 * 60 * 60 * 1000).toISOString();
const statsURL = `${baseURL}/api/v1/links/${encodeURIComponent(code)}/stats` +
  `?from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}&group=day`;

const errors = new Rate('stats_errors');

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(50)', 'p(95)', 'p(99)'],
  scenarios: {
    stats: {
      executor: 'constant-arrival-rate',
      exec: 'stats',
      rate: 20,
      timeUnit: '1s',
      duration: '1m',
      preAllocatedVUs: 20,
      maxVUs: 50,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<300'],
    stats_errors: ['rate<0.01'],
  },
};

export function stats() {
  const response = http.get(statsURL, {
    headers: { 'X-API-Key': apiKey },
    tags: { name: 'stats' },
  });
  const ok = response.status === 200;
  errors.add(!ok);
  check(response, {
    'stats status is 200': (r) => r.status === 200,
  });
}
