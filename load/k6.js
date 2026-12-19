import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate } from 'k6/metrics';

const ids = new SharedArray('items', () => JSON.parse(open('./items.json')));
const available = new Rate('available');
const fast = new Rate('fast');
const rate = Number(__ENV.RATE || 50);
const base = __ENV.BASE_URL || 'http://localhost:8000';

export const options = {
  scenarios: {
    predict: {
      executor: 'constant-arrival-rate',
      rate, timeUnit: '1s', duration: __ENV.DURATION || '60s',
      preAllocatedVUs: Math.max(30, Math.ceil(rate * 0.4)),
      maxVUs: Math.max(100, rate),
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    available: ['rate>=0.995'],
    fast: ['rate>=0.99'],
    http_req_failed: ['rate<0.005'],
    dropped_iterations: ['count==0'],
  },
};

export default function () {
  const id = ids[Math.floor(Math.random() * ids.length)];
  const res = http.post(http.url`${base}/simple_predict?item_id=${id}`, null, {
    timeout: '5s', tags: { name: 'simple_predict' },
  });
  available.add(res.status > 0 && res.status < 500);
  fast.add(res.status > 0 && res.timings.duration <= 350);
}
