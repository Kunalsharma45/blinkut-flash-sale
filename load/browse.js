import http from 'k6/http';
import { check } from 'k6';
import {
  BASE_URL,
  buildSummaryText,
  browseDuration,
  classifyResponse,
  configureExpectedStatuses,
} from './lib/common.js';

configureExpectedStatuses();

const TARGET_RPS = Number.parseInt(__ENV.TARGET_RPS || '300', 10);
const DURATION = __ENV.DURATION || '30s';
const MAX_STORES = Number.parseInt(__ENV.MAX_STORES || '500', 10);
const PREALLOCATED_VUS = Number.parseInt(__ENV.PREALLOCATED_VUS || '100', 10);
const MAX_VUS = Number.parseInt(__ENV.MAX_VUS || '400', 10);

export const options = {
  scenarios: {
    browse: {
      executor: 'ramping-arrival-rate',
      startRate: Math.max(10, Math.floor(TARGET_RPS / 5)),
      timeUnit: '1s',
      preAllocatedVUs: PREALLOCATED_VUS,
      maxVUs: MAX_VUS,
      stages: [
        { duration: '5s', target: TARGET_RPS },
        { duration: DURATION, target: TARGET_RPS },
        { duration: '5s', target: 0 },
      ],
    },
  },
  thresholds: {
    blinkut_unexpected_error_rate: ['rate<0.01'],
    blinkut_browse_duration: ['p(95)<300'],
  },
};

export default function () {
  const storeNum = ((__VU * 31 + __ITER) % MAX_STORES) + 1;
  const storeId = `store-${String(storeNum).padStart(3, '0')}`;
  const res = http.get(`${BASE_URL}/api/stores/${encodeURIComponent(storeId)}/products`, {
    tags: { endpoint: 'browse' },
  });
  browseDuration.add(res.timings.duration);
  classifyResponse(res);
  check(res, { 'browse 200': (r) => r.status === 200 });
}

export function handleSummary(data) {
  return {
    stdout: buildSummaryText('browse', data, [
      `Target RPS:            ${TARGET_RPS} req/s (${DURATION}) across ${MAX_STORES} stores`,
    ]),
  };
}
