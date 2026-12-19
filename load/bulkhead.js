import http from 'k6/http';
import { Rate, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const base = __ENV.BASE_URL || 'http://127.0.0.1:8000';
const rate = Number(__ENV.RATE || 1000);
const duration = 20;
const windows = 10;
const failures = new Rate('errors');
const success = new Trend('success_ms', true);
const shed = new Rate('shed');
const thresholds = {};

for (const phase of ['peak', ...Array.from({ length: windows }, (_, i) => 'after_' + i)]) {
  thresholds[`success_ms{phase:${phase}}`] = ['p(99)<=350'];
  thresholds[`errors{phase:${phase}}`] = ['rate<=0.005'];
}

const open = { executor: 'constant-arrival-rate', timeUnit: '1s' };
export const options = {
  scenarios: {
    peak: { ...open, rate, duration: duration + 's', preAllocatedVUs: rate, maxVUs: rate * 2 },
    recovery: { ...open, rate: 100, duration: windows + 's', startTime: duration + 's',
      preAllocatedVUs: 150, maxVUs: 500 },
  },
  summaryTrendStats: ['p(99)', 'count'],
  thresholds,
};

const body = JSON.stringify({ item_id: 1, seller_id: 1, is_verified_seller: false,
  name: 'Load', description: 'Test', category: 1, images_qty: 0 });

export default function () {
  const phase = exec.scenario.name === 'peak' ? 'peak'
    : 'after_' + Math.floor((Date.now() - exec.scenario.startTime) / 1000);
  const res = http.post(base + '/predict', body, {
    headers: { 'Content-Type': 'application/json' }, timeout: '5s',
  });
  failures.add(res.status !== 200, { phase });
  if (res.status === 200) success.add(res.timings.duration, { phase });
  if (phase === 'peak') shed.add(res.status === 503 && !!res.headers['Retry-After']);
}
