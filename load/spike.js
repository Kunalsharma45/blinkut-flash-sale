import http from 'k6/http';
import {
  BASE_URL,
  PRODUCT_ID,
  STORE_ID,
  buildSummaryText,
  browseDuration,
  classifyResponse,
  configureExpectedStatuses,
  reserveDuration,
  setupEval,
} from './lib/common.js';

configureExpectedStatuses();

const STOCK = Number.parseInt(__ENV.STOCK || '200', 10);
const USERS = Number.parseInt(__ENV.USERS || '1500', 10);
const BASE_RPS = Number.parseInt(__ENV.BASE_RPS || '50', 10);
const SPIKE_RPS = Number.parseInt(__ENV.SPIKE_RPS || '600', 10);
const SPIKE_DURATION = __ENV.SPIKE_DURATION || '15s';
const PREALLOCATED_VUS = Number.parseInt(__ENV.PREALLOCATED_VUS || '200', 10);
const MAX_VUS = Number.parseInt(__ENV.MAX_VUS || '800', 10);

export const options = {
  scenarios: {
    spike: {
      executor: 'ramping-arrival-rate',
      startRate: BASE_RPS,
      timeUnit: '1s',
      preAllocatedVUs: PREALLOCATED_VUS,
      maxVUs: MAX_VUS,
      stages: [
        { duration: '5s', target: BASE_RPS },
        { duration: '2s', target: SPIKE_RPS },
        { duration: SPIKE_DURATION, target: SPIKE_RPS },
        { duration: '2s', target: BASE_RPS },
        { duration: '10s', target: BASE_RPS },
      ],
    },
  },
  thresholds: {
    blinkut_unexpected_error_rate: ['rate<0.01'],
    blinkut_browse_duration: ['p(95)<300'],
  },
};

export function setup() {
  const users = setupEval(STORE_ID, PRODUCT_ID, STOCK, USERS);
  return { users };
}

export default function (data) {
  // Mix 30% browse + 70% reserve on the same hot product to verify catalog isolation under spike.
  if ((__ITER + __VU) % 10 < 3) {
    const prod = http.get(`${BASE_URL}/api/stores/${encodeURIComponent(STORE_ID)}/products`, {
      tags: { endpoint: 'browse' },
    });
    browseDuration.add(prod.timings.duration);
    classifyResponse(prod);
    return;
  }

  const idx = (__VU * 7919 + __ITER) % data.users.length;
  const user = data.users[idx];
  const res = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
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
  return {
    stdout: buildSummaryText('spike', data, [
      `Target store/product:  ${STORE_ID}/${PRODUCT_ID}`,
      `Seeded stock / users:  ${STOCK} / ${USERS}`,
      `Profile:               ${BASE_RPS} -> ${SPIKE_RPS} (${SPIKE_DURATION}) -> ${BASE_RPS} req/s (30% browse / 70% reserve)`,
    ]),
  };
}
