import http from 'k6/http';
import {
  BASE_URL,
  PRODUCT_ID,
  STORE_ID,
  buildSummaryText,
  classifyResponse,
  configureExpectedStatuses,
  reserveDuration,
  setupEval,
} from './lib/common.js';

configureExpectedStatuses();

const STOCK = Number.parseInt(__ENV.STOCK || '500', 10);
const USERS = Number.parseInt(__ENV.USERS || '1000', 10);
const TARGET_RPS = Number.parseInt(__ENV.TARGET_RPS || '300', 10);
const DURATION = __ENV.DURATION || '20s';
const PREALLOCATED_VUS = Number.parseInt(__ENV.PREALLOCATED_VUS || '150', 10);
const MAX_VUS = Number.parseInt(__ENV.MAX_VUS || '600', 10);

export const options = {
  scenarios: {
    hot_product_hammer: {
      executor: 'ramping-arrival-rate',
      startRate: Math.max(10, Math.floor(TARGET_RPS / 4)),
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
    blinkut_reserve_duration: ['p(95)<300'],
  },
};

export function setup() {
  const users = setupEval(STORE_ID, PRODUCT_ID, STOCK, USERS);
  return { users };
}

export default function (data) {
  const idx = (__VU * 7919 + __ITER) % data.users.length;
  const user = data.users[idx];
  const res = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      qty: 1,
    }),
    {
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${user.token}`,
      },
      tags: { endpoint: 'reserve' },
    },
  );
  reserveDuration.add(res.timings.duration);
  classifyResponse(res);
}

export function handleSummary(data) {
  const ok200 =
    data.metrics.blinkut_http_200 && data.metrics.blinkut_http_200.values
      ? data.metrics.blinkut_http_200.values.count
      : 0;
  const clientOversellCheck =
    ok200 <= STOCK
      ? `PASS (${ok200} <= ${STOCK} stock)`
      : `FAIL (${ok200} > ${STOCK} stock — OVERSELL!)`;

  return {
    stdout: buildSummaryText('hot-product', data, [
      `Target store/product:  ${STORE_ID}/${PRODUCT_ID}`,
      `Seeded stock / users:  ${STOCK} / ${USERS}`,
      `Target RPS:            ${TARGET_RPS} req/s (${DURATION})`,
      `Client oversell check: ${clientOversellCheck}`,
    ]),
  };
}
