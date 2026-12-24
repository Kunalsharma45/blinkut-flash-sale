import http from 'k6/http';
import { check, sleep } from 'k6';
import {
  BASE_URL,
  PRODUCT_ID,
  STORE_ID,
  buildSummaryText,
  browseDuration,
  checkoutDuration,
  classifyResponse,
  configureExpectedStatuses,
  reserveDuration,
  setupEval,
} from './lib/common.js';

configureExpectedStatuses();

const RUN_EVAL_FLOW = (__ENV.RUN_EVAL_FLOW || 'true').toLowerCase() === 'true';

export const options = {
  vus: 1,
  iterations: 1,
  thresholds: {
    blinkut_unexpected_error_rate: ['rate<0.01'],
    http_req_duration: ['p(95)<2000'],
  },
};

export function setup() {
  if (!RUN_EVAL_FLOW) {
    return { users: [] };
  }
  return {
    users: setupEval(__ENV.SMOKE_STORE_ID || 'k6-smoke-store', __ENV.SMOKE_PRODUCT_ID || 'k6-smoke-prod', 5, 2),
  };
}

export default function (data) {
  const health = http.get(`${BASE_URL}/health/ready`, { tags: { endpoint: 'health' } });
  check(health, { 'health/ready is 200': (r) => r.status === 200 });
  classifyResponse(health);

  const browseStore = RUN_EVAL_FLOW ? (__ENV.SMOKE_STORE_ID || 'k6-smoke-store') : STORE_ID;
  const prod = http.get(`${BASE_URL}/api/stores/${encodeURIComponent(browseStore)}/products`, {
    tags: { endpoint: 'browse' },
  });
  browseDuration.add(prod.timings.duration);
  check(prod, { 'products is 200': (r) => r.status === 200 });
  classifyResponse(prod);

  if (!RUN_EVAL_FLOW || !data.users.length) {
    return;
  }

  const user = data.users[0];
  const storeId = __ENV.SMOKE_STORE_ID || 'k6-smoke-store';
  const productId = __ENV.SMOKE_PRODUCT_ID || 'k6-smoke-prod';

  const res = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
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
  check(res, { 'reserve is 200': (r) => r.status === 200 });
  if (res.status !== 200) {
    return;
  }
  const reservationId = res.json('reservation_id');

  const chk = http.post(
    `${BASE_URL}/api/checkout`,
    JSON.stringify({ reservation_id: reservationId }),
    {
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${user.token}`,
        'idempotency-key': `k6-smoke-${Date.now()}-${__ITER}`,
      },
      tags: { endpoint: 'checkout' },
    },
  );
  checkoutDuration.add(chk.timings.duration);
  classifyResponse(chk);
  check(chk, { 'checkout is 200': (r) => r.status === 200 });
  if (chk.status !== 200) {
    return;
  }
  const orderId = chk.json('id');

  let finalStatus = 'PENDING_PAYMENT';
  for (let i = 0; i < 15; i += 1) {
    sleep(1);
    const poll = http.get(`${BASE_URL}/api/orders/${encodeURIComponent(orderId)}`, {
      headers: { authorization: `Bearer ${user.token}` },
      tags: { endpoint: 'order_poll' },
    });
    classifyResponse(poll);
    if (poll.status === 200) {
      finalStatus = poll.json('status');
      if (finalStatus === 'CONFIRMED' || finalStatus === 'CANCELLED' || finalStatus === 'REFUNDED') {
        break;
      }
    }
  }
  check(finalStatus, {
    'order reached terminal status': (s) =>
      s === 'CONFIRMED' || s === 'CANCELLED' || s === 'REFUNDED',
  });
}

export function handleSummary(data) {
  return {
    stdout: buildSummaryText('smoke', data, [
      `Eval flow enabled:     ${RUN_EVAL_FLOW}`,
      `Store/Product:         ${STORE_ID}/${PRODUCT_ID}`,
    ]),
  };
}
