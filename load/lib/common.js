import http from 'k6/http';
import { Counter, Rate, Trend } from 'k6/metrics';

export const BASE_URL = (__ENV.BASE_URL || 'https://blinkut-kunal.duckdns.org').replace(/\/+$/, '');
export const STORE_ID = __ENV.STORE_ID || 'store-001';
export const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod-01';

// Treat 200, 409 (sold out), and 429 (rate limit / waiting room / shed) as expected
// HTTP outcomes so k6's built-in http_req_failed reflects unexpected errors only.
export function configureExpectedStatuses() {
  http.setResponseCallback(http.expectedStatuses(200, 409, 429));
}

export const res200 = new Counter('blinkut_http_200');
export const res409SoldOut = new Counter('blinkut_http_409_sold_out');
export const res429Total = new Counter('blinkut_http_429_total');
export const res429RateLimitUser = new Counter('blinkut_http_429_rate_limit_user');
export const res429RateLimitIp = new Counter('blinkut_http_429_rate_limit_ip');
export const res429WaitingRoom = new Counter('blinkut_http_429_waiting_room');
export const res429Overloaded = new Counter('blinkut_http_429_overloaded');
export const res429Other = new Counter('blinkut_http_429_other');
export const unexpectedErrors = new Counter('blinkut_unexpected_errors');
export const unexpectedErrorRate = new Rate('blinkut_unexpected_error_rate');
export const err503 = new Counter('blinkut_err_503');
export const err502 = new Counter('blinkut_err_502');
export const err504 = new Counter('blinkut_err_504');
export const err500 = new Counter('blinkut_err_500');
export const err404 = new Counter('blinkut_err_404');
export const errNetworkOrTimeout = new Counter('blinkut_err_network_or_timeout');
export const errOther = new Counter('blinkut_err_other');
export const reserveDuration = new Trend('blinkut_reserve_duration', true);
export const checkoutDuration = new Trend('blinkut_checkout_duration', true);
export const browseDuration = new Trend('blinkut_browse_duration', true);

export function classifyResponse(res) {
  if (res.status === 200) {
    res200.add(1);
    unexpectedErrorRate.add(false);
    return 'ok';
  }
  if (res.status === 409) {
    res409SoldOut.add(1);
    unexpectedErrorRate.add(false);
    return 'sold_out';
  }
  if (res.status === 429) {
    res429Total.add(1);
    unexpectedErrorRate.add(false);
    let body = null;
    try {
      body = res.json();
    } catch {
      body = null;
    }
    const err = body && typeof body.error === 'string' ? body.error : '';
    const scope = body && typeof body.scope === 'string' ? body.scope : '';
    if (err === 'rate_limited' && scope === 'user') {
      res429RateLimitUser.add(1);
    } else if (err === 'rate_limited' && scope === 'ip') {
      res429RateLimitIp.add(1);
    } else if (err === 'queued') {
      res429WaitingRoom.add(1);
    } else if (err === 'overloaded') {
      res429Overloaded.add(1);
    } else {
      res429Other.add(1);
    }
    return 'shed_429';
  }
  unexpectedErrors.add(1);
  unexpectedErrorRate.add(true);
  if (res.status === 503) {
    err503.add(1);
  } else if (res.status === 502) {
    err502.add(1);
  } else if (res.status === 504) {
    err504.add(1);
  } else if (res.status === 500) {
    err500.add(1);
  } else if (res.status === 404) {
    err404.add(1);
  } else if (res.status === 0) {
    errNetworkOrTimeout.add(1);
  } else {
    errOther.add(1);
  }
  return 'error';
}

export function setupEval(storeId, productId, stock, users) {
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: storeId,
      product_id: productId,
      stock,
      users,
    }),
    {
      headers: { 'content-type': 'application/json' },
      timeout: '30s',
    },
  );
  if (res.status !== 200) {
    throw new Error(`eval/setup failed: HTTP ${res.status} body=${String(res.body).slice(0, 300)}`);
  }
  const body = res.json();
  if (!body || !Array.isArray(body.users)) {
    throw new Error('eval/setup response missing users array');
  }
  return body.users;
}

function metricCount(data, name) {
  const m = data.metrics[name];
  return m && m.values && typeof m.values.count === 'number' ? m.values.count : 0;
}

function metricRate(data, name) {
  const m = data.metrics[name];
  return m && m.values && typeof m.values.rate === 'number' ? m.values.rate : 0;
}

function metricVal(data, name, key) {
  const m = data.metrics[name];
  return m && m.values && typeof m.values[key] === 'number' ? m.values[key] : null;
}

function fmtMs(val) {
  return val === null ? 'n/a' : `${val.toFixed(1)} ms`;
}

export function buildSummaryText(testName, data, extraLines = []) {
  const totalReqs = metricCount(data, 'http_reqs');
  const rps = metricRate(data, 'http_reqs');
  const ok200 = metricCount(data, 'blinkut_http_200');
  const sold409 = metricCount(data, 'blinkut_http_409_sold_out');
  const total429 = metricCount(data, 'blinkut_http_429_total');
  const rlUser = metricCount(data, 'blinkut_http_429_rate_limit_user');
  const rlIp = metricCount(data, 'blinkut_http_429_rate_limit_ip');
  const wqQueued = metricCount(data, 'blinkut_http_429_waiting_room');
  const overloaded = metricCount(data, 'blinkut_http_429_overloaded');
  const other429 = metricCount(data, 'blinkut_http_429_other');
  const unexp = metricCount(data, 'blinkut_unexpected_errors');
  const unexpRatePct = (metricRate(data, 'blinkut_unexpected_error_rate') * 100).toFixed(2);
  const e503 = metricCount(data, 'blinkut_err_503');
  const e502 = metricCount(data, 'blinkut_err_502');
  const e504 = metricCount(data, 'blinkut_err_504');
  const e500 = metricCount(data, 'blinkut_err_500');
  const e404 = metricCount(data, 'blinkut_err_404');
  const eNet = metricCount(data, 'blinkut_err_network_or_timeout');
  const eOther = metricCount(data, 'blinkut_err_other');

  const lines = [
    `=== Blinkut k6 Summary: ${testName} ===`,
    `BASE_URL:              ${BASE_URL}`,
    `Total HTTP requests:   ${totalReqs}`,
    `Throughput:            ${rps.toFixed(1)} req/s`,
    `Overall latency:       p50=${fmtMs(metricVal(data, 'http_req_duration', 'med'))}  p95=${fmtMs(metricVal(data, 'http_req_duration', 'p(95)'))}  max=${fmtMs(metricVal(data, 'http_req_duration', 'max'))}`,
  ];

  const rP95 = metricVal(data, 'blinkut_reserve_duration', 'p(95)');
  if (rP95 !== null) {
    lines.push(`Reserve latency:       p50=${fmtMs(metricVal(data, 'blinkut_reserve_duration', 'med'))}  p95=${fmtMs(rP95)}  max=${fmtMs(metricVal(data, 'blinkut_reserve_duration', 'max'))}`);
  }
  const cP95 = metricVal(data, 'blinkut_checkout_duration', 'p(95)');
  if (cP95 !== null) {
    lines.push(`Checkout latency:      p50=${fmtMs(metricVal(data, 'blinkut_checkout_duration', 'med'))}  p95=${fmtMs(cP95)}  max=${fmtMs(metricVal(data, 'blinkut_checkout_duration', 'max'))}`);
  }
  const bP95 = metricVal(data, 'blinkut_browse_duration', 'p(95)');
  if (bP95 !== null) {
    lines.push(`Browse latency:        p50=${fmtMs(metricVal(data, 'blinkut_browse_duration', 'med'))}  p95=${fmtMs(bP95)}  max=${fmtMs(metricVal(data, 'blinkut_browse_duration', 'max'))}`);
  }

  lines.push(
    `200 OK:                ${ok200}`,
    `409 Sold Out:          ${sold409}  (counted separately from errors)`,
    `429 Shed Total:        ${total429}  (counted separately from errors)`,
    `  - rate_limit (user): ${rlUser}`,
    `  - rate_limit (ip):   ${rlIp}`,
    `  - waiting_room:      ${wqQueued}`,
    `  - overloaded:        ${overloaded}`,
    `  - other:             ${other429}`,
    `Unexpected errors:     ${unexp}  (${unexpRatePct}%)`,
    `  - 503: ${e503}, 502: ${e502}, 504: ${e504}, 500: ${e500}, 404: ${e404}, net/timeout(0): ${eNet}, other: ${eOther}`,
    ...extraLines,
    `Next step: verify oversell_violations_total == 0 in PostgreSQL on the server.`,
    '',
  );

  return lines.join('\n');
}
