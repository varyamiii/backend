import http from 'k6/http';
import { check } from 'k6';

// Открытая модель нагрузки: темп задаётся извне, VUs только удерживают его.
const RATE = Number(__ENV.RATE || 20);
const DURATION = __ENV.DURATION || '1m';
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8000';
const ITEM_MIN = Number(__ENV.ITEM_MIN || 1);
const ITEM_MAX = Number(__ENV.ITEM_MAX || 1000);

export const options = {
  scenarios: {
    simple_predict: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(50, Math.ceil(RATE * 7)),
      maxVUs: Math.max(100, Math.ceil(RATE * 10)),
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.005'],
    http_req_duration: ['p(95)<1000'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(50)', 'p(90)', 'p(95)', 'p(99)'],
};

export default function () {
  const itemId = ITEM_MIN + Math.floor(Math.random() * (ITEM_MAX - ITEM_MIN + 1));
  const response = http.get(`${BASE_URL}/simple_predict?item_id=${itemId}`);
  check(response, {
    'status is 200': (r) => r.status === 200,
  });
}
