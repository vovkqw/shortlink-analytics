import http from 'k6/http';
import { check } from 'k6';

const baseURL = __ENV.BASE_URL || 'http://localhost:8080';
const codesPath = __ENV.CODES_FILE || './codes.txt';
const codes = open(codesPath)
  .split(/\r?\n/)
  .map((code) => code.trim())
  .filter((code) => code.length > 0);

if (codes.length === 0) {
  throw new Error(`no codes found in ${codesPath}; run scripts/k6/seed.sh first`);
}

const scenario = {
  executor: 'constant-arrival-rate',
  exec: 'redirect',
  preAllocatedVUs: 100,
  maxVUs: 500,
};

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(50)', 'p(95)', 'p(99)'],
  scenarios: {
    warmup: {
      ...scenario,
      rate: 100,
      timeUnit: '1s',
      duration: '1m',
      startTime: '0s',
    },
    hold: {
      ...scenario,
      rate: 200,
      timeUnit: '1s',
      duration: '3m',
      startTime: '1m',
    },
    peak: {
      ...scenario,
      rate: 500,
      timeUnit: '1s',
      duration: '1m',
      startTime: '4m',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(99)<50'],
  },
};

export function redirect() {
  const code = codes[Math.floor(Math.random() * codes.length)];
  const response = http.get(`${baseURL}/r/${code}`, {
    redirects: 0,
    tags: { name: 'redirect' },
  });
  check(response, {
    'redirect status is 302': (r) => r.status === 302,
  });
}
