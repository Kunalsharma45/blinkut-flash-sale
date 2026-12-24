import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import {
  BASE_URL,
  PRODUCT_ID,
  STORE_ID,
  buildSummaryText,
  checkoutDuration,
  classifyResponse,
  configureExpectedStatuses,
  reserveDuration,
  setupEval,
} from './lib/common.js';

configureExpectedStatuses();

const ORDER_COUNT = Number.parseInt(__ENV.ORDER_COUNT || '100', 10);
const STOCK = Number.parseInt(__ENV.STOCK || String(ORDER_COUNT), 10);
const VUS = Number.parseInt(__ENV.VUS || '20', 10);
const MAX_POLLS = Number.parseInt(__ENV.MAX_POLLS || '40', 10);
const POLL_INTERVAL_SEC = Number.parseFloat(__ENV.POLL_INTERVAL_SEC || '1');

const orderConfirmed = new Counter('blinkut_order_confirmed');
const orderCancelled = new Counter('blinkut_order_cancelled');
const orderRefunded = new Counter('blinkut_order_refunded');
const orderStillPending = new Counter('blinkut_order_still_pending');
const timeToTerminalMs = new Trend('blinkut_order_terminal_ms', true);

export const options = {
  scenarios: {
    full_checkout: {
      executor: 'shared-iterations',
      vus: VUS,
      iterations: ORDER_COUNT,
      maxDuration: __ENV.MAX_DURATION || '3m',
    },
  },
  thresholds: {
    blinkut_unexpected_error_rate: ['rate<0.01'],
    blinkut_reserve_duration: ['p(95)<300'],
  },
};

export function setup() {
  const users = setupEval(STORE_ID, PRODUCT_ID, STOCK, ORDER_COUNT);
  return { users };
}

export default function (data) {
  const i = exec.scenario.iterationInTest;
  if (i >= data.users.length) {
    return;
  }
  const user = data.users[i];
  const t0 = Date.now();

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
  const reserveOutcome = classifyResponse(res);
  if (reserveOutcome !== 'ok') {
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
        'idempotency-key': `k6-fc-${STORE_ID}-${i}-${t0}`,
      },
      tags: { endpoint: 'checkout' },
    },
  );
  checkoutDuration.add(chk.timings.duration);
  const checkoutOutcome = classifyResponse(chk);
  if (checkoutOutcome !== 'ok') {
    return;
  }
  const orderId = chk.json('id');

  for (let p = 0; p < MAX_POLLS; p += 1) {
    sleep(POLL_INTERVAL_SEC);
    const poll = http.get(`${BASE_URL}/api/orders/${encodeURIComponent(orderId)}`, {
      headers: { authorization: `Bearer ${user.token}` },
      tags: { endpoint: 'order_poll' },
    });
    const pollOutcome = classifyResponse(poll);
    if (pollOutcome !== 'ok') {
      continue;
    }
    const status = poll.json('status');
    if (status === 'CONFIRMED') {
      orderConfirmed.add(1);
      timeToTerminalMs.add(Date.now() - t0);
      return;
    }
    if (status === 'CANCELLED') {
      orderCancelled.add(1);
      timeToTerminalMs.add(Date.now() - t0);
      return;
    }
    if (status === 'REFUNDED') {
      orderRefunded.add(1);
      timeToTerminalMs.add(Date.now() - t0);
      return;
    }
  }
  orderStillPending.add(1);
}

export function handleSummary(data) {
  const countOf = (name) =>
    data.metrics[name] && data.metrics[name].values ? data.metrics[name].values.count : 0;
  const termVal =
    data.metrics.blinkut_order_terminal_ms &&
    data.metrics.blinkut_order_terminal_ms.values &&
    typeof data.metrics.blinkut_order_terminal_ms.values['p(95)'] === 'number'
      ? data.metrics.blinkut_order_terminal_ms.values['p(95)']
      : null;
  const p95Term = termVal !== null ? `${termVal.toFixed(1)} ms` : 'n/a';

  return {
    stdout: buildSummaryText('full-checkout', data, [
      `Target store/product:  ${STORE_ID}/${PRODUCT_ID}`,
      `Seeded stock / orders: ${STOCK} / ${ORDER_COUNT} (VUs=${VUS})`,
      `Order outcomes:        CONFIRMED=${countOf('blinkut_order_confirmed')}  CANCELLED=${countOf('blinkut_order_cancelled')}  REFUNDED=${countOf('blinkut_order_refunded')}  STILL_PENDING=${countOf('blinkut_order_still_pending')}`,
      `Time to terminal p95:  ${p95Term}`,
    ]),
  };
}
