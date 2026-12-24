import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const COMPOSE_ARGS = ['-f', 'docker-compose.yml', '-f', 'docker-compose.prod.yml'];
const EXPECTED_PROM_TARGETS = [
  'gateway-1:9100',
  'gateway-2:9100',
  'inventory-1:3001',
  'inventory-2:3001',
  'catalog-1:3007',
  'catalog-2:3007',
  'checkout:3004',
  'payment-mock:3005',
  'notification:3006',
];

function readEnvFile(path) {
  const map = new Map();
  for (const rawLine of readFileSync(path, 'utf8').split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) {
      continue;
    }
    const idx = line.indexOf('=');
    if (idx > 0) {
      map.set(line.slice(0, idx), line.slice(idx + 1));
    }
  }
  return map;
}

function compose(args) {
  return execFileSync('docker', ['compose', ...COMPOSE_ARGS, ...args], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function currentIstHm() {
  return new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Kolkata',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
  }).format(new Date());
}

async function waitForCondition(label, fn, timeoutMs = 60_000, intervalMs = 2_000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = '';
  while (Date.now() < deadline) {
    try {
      const ok = await fn();
      if (ok) {
        return ok;
      }
    } catch (err) {
      lastErr = err instanceof Error ? err.message : String(err);
    }
    await sleep(intervalMs);
  }
  throw new Error(`Timed out waiting for ${label}${lastErr ? `: ${lastErr}` : ''}`);
}

async function waitForPromTargets() {
  await waitForCondition('Prometheus targets UP', () => {
    const raw = compose([
      'exec',
      '-T',
      'prometheus',
      'wget',
      '-qO-',
      'http://127.0.0.1:9090/api/v1/targets',
    ]);
    const data = JSON.parse(raw);
    const active = data?.data?.activeTargets ?? [];
    const upInstances = new Set(
      active.filter((t) => t.health === 'up').map((t) => t.labels?.instance),
    );
    const missing = EXPECTED_PROM_TARGETS.filter((t) => !upInstances.has(t));
    if (missing.length > 0) {
      throw new Error(`Targets not UP: ${missing.join(', ')}`);
    }
    return true;
  }, 60_000, 2_000);
}

function assertNoNoiseLogs(report, drillName) {
  const lines = report.evidence?.log_lines ?? [];
  for (const entry of lines) {
    const text = entry.line ?? '';
    if (text.includes('"/health/ready"') || text.includes('"/health/live"') || text.includes('"/metrics"')) {
      throw new Error(`[${drillName}] Noise route leaked into log_lines: ${text}`);
    }
    try {
      const parsed = JSON.parse(text);
      if (parsed.msg === 'http_request' && typeof parsed.status === 'number' && parsed.status < 400) {
        throw new Error(`[${drillName}] Successful HTTP 2xx/3xx leaked into log_lines: ${text}`);
      }
    } catch (err) {
      if (err instanceof Error && err.message.startsWith(`[${drillName}]`)) {
        throw err;
      }
    }
  }
}

async function askCopilot(authHeader, question) {
  const res = await fetch('http://127.0.0.1:3008/api/chat', {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: authHeader },
    body: JSON.stringify({ question, timezone: 'Asia/Kolkata' }),
    signal: globalThis.AbortSignal.timeout(15_000),
  });
  if (!res.ok) {
    throw new Error(`Copilot /api/chat returned HTTP ${res.status}`);
  }
  return res.json();
}

function setPaymentMockConfig(cfg) {
  const json = JSON.stringify(cfg);
  compose([
    'exec',
    '-T',
    'payment-mock',
    'node',
    '-e',
    `fetch('http://127.0.0.1:3005/admin/config',{method:'PUT',headers:{'content-type':'application/json','x-service-token':process.env.INTERNAL_SERVICE_TOKEN},body:${JSON.stringify(json)}}).then(r=>{if(!r.ok)process.exit(1);})`,
  ]);
}

async function evalSetupAndReserve(storeId, productId, count) {
  const setupRes = await fetch('http://127.0.0.1:3000/api/eval/setup', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ store_id: storeId, product_id: productId, stock: 20, users: count }),
    signal: globalThis.AbortSignal.timeout(20_000),
  });
  if (!setupRes.ok) {
    throw new Error(`eval/setup failed: HTTP ${setupRes.status}`);
  }
  const { users } = await setupRes.json();
  const reservations = [];
  for (let i = 0; i < count; i += 1) {
    const r = await fetch('http://127.0.0.1:3000/api/cart/reserve', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${users[i].token}`,
      },
      body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
      signal: globalThis.AbortSignal.timeout(10_000),
    });
    if (!r.ok) {
      throw new Error(`reserve failed for ${storeId}: HTTP ${r.status}`);
    }
    const b = await r.json();
    reservations.push({ token: users[i].token, reservationId: b.reservation_id });
  }
  return reservations;
}

function emitCiAnnotation(level, title, message) {
  const safe = String(message)
    .replace(/%/g, '%25')
    .replace(/\r/g, '%0D')
    .replace(/\n/g, '%0A')
    .slice(0, 900);
  console.log(`::${level} title=${title}::${safe}`);
}

async function main() {
  const envMap = readEnvFile(resolve('.env'));
  const copilotUser = envMap.get('OPS_COPILOT_USER') ?? 'admin';
  const copilotPass = envMap.get('OPS_COPILOT_PASSWORD') ?? '';
  const authHeader = `Basic ${Buffer.from(`${copilotUser}:${copilotPass}`).toString('base64')}`;

  await waitForPromTargets();

  // Drill 0: No-incident baseline
  const baselineTime = currentIstHm();
  const baseline = await askCopilot(
    authHeader,
    `why did checkout errors spike at ${baselineTime}?`,
  );
  const baselineSummary = JSON.stringify({
    incident_type: baseline.incident_type,
    confidence: baseline.confidence,
    numbers: baseline.numbers,
    what_happened: baseline.what_happened,
  });
  console.log('DRILL_NO_INCIDENT', baselineSummary);
  assertNoNoiseLogs(baseline, 'no-incident');
  if (baseline.incident_type !== 'none') {
    throw new Error(`DRILL_FAILED [no-incident]: Expected incident_type='none', got '${baseline.incident_type}': ${baseline.what_happened} | key_logs=${JSON.stringify(baseline.key_log_lines)}`);
  }
  if (baseline.numbers.http_5xx !== 0 || baseline.numbers.http_429 !== 0) {
    throw new Error(`DRILL_FAILED [no-incident]: Expected 0 HTTP errors, got ${JSON.stringify(baseline.numbers)}`);
  }
  emitCiAnnotation('notice', 'Drill 0 no-incident', baselineSummary);

  // Drill 1: payment-outage with REAL orders (matches scripts/inject-incident.sh payment-outage)
  const payStartTime = currentIstHm();
  setPaymentMockConfig({ failureRate: 1, droppedRate: 1, delayMinMs: 50, delayMaxMs: 100 });
  try {
    const reservations = await evalSetupAndReserve('ci-drill-pay', 'prod-pay', 3);
    for (let i = 0; i < reservations.length; i += 1) {
      const res = await fetch('http://127.0.0.1:3000/api/checkout', {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${reservations[i].token}`,
          'idempotency-key': `ci-pay-drill-${i}-${Date.now()}`,
        },
        body: JSON.stringify({ reservation_id: reservations[i].reservationId }),
        signal: globalThis.AbortSignal.timeout(10_000),
      });
      if (!res.ok) {
        throw new Error(`payment-outage checkout failed: HTTP ${res.status}`);
      }
    }
    // Wait until timeout cancellations fire (CHECKOUT_PAYMENT_TIMEOUT_SECONDS=8)
    // and Prometheus scrapes (10s) + Alloy ingests logs into Loki.
    await sleep(16_000);
  } finally {
    setPaymentMockConfig({ failureRate: 0.1, droppedRate: 0, delayMinMs: 1000, delayMaxMs: 5000 });
  }

  const payReport = await waitForCondition(
    'Ops Copilot payment_outage detection',
    async () => {
      const r = await askCopilot(authHeader, `why did checkout errors spike at ${payStartTime}?`);
      if (
        r.incident_type === 'payment_outage' &&
        r.numbers.webhook_dropped >= 1 &&
        r.numbers.cancelled_timeout >= 1 &&
        (r.evidence?.correlation_ids?.length ?? 0) >= 1
      ) {
        return r;
      }
      throw new Error(
        `Got type=${r.incident_type}, numbers=${JSON.stringify(r.numbers)}, corr=${r.evidence?.correlation_ids?.length ?? 0}`,
      );
    },
    60_000,
    3_000,
  );
  const paySummary = JSON.stringify({
    incident_type: payReport.incident_type,
    confidence: payReport.confidence,
    numbers: payReport.numbers,
    what_happened: payReport.what_happened,
    likely_cause: payReport.likely_cause,
    corr_count: payReport.evidence.correlation_ids.length,
    key_logs: payReport.key_log_lines.length,
  });
  console.log('DRILL_PAYMENT_OUTAGE', paySummary);
  assertNoNoiseLogs(payReport, 'payment-outage');
  if (payReport.confidence !== 'high' && payReport.confidence !== 'medium') {
    throw new Error(`DRILL_FAILED [payment-outage]: Expected high/medium confidence, got ${payReport.confidence}`);
  }
  emitCiAnnotation('notice', 'Drill 1 payment-outage', paySummary);

  // Reset Prometheus & Loki so Drill 2 runs in an uncontaminated -2m..+5m window.
  compose(['rm', '-sf', 'prometheus', 'loki']);
  try {
    execFileSync('docker', ['volume', 'rm', 'blinkut_promdata', 'blinkut_lokidata'], {
      stdio: 'ignore',
    });
  } catch {
    // Ignore if volume names differ on non-default setups.
  }
  compose(['up', '-d', 'prometheus', 'loki']);
  compose(['restart', 'alloy']);
  await waitForPromTargets();
  await waitForCondition('Loki ready after reset', () => {
    compose([
      'exec',
      '-T',
      'ops-copilot',
      'node',
      '-e',
      "fetch('http://loki:3100/ready').then(r=>process.exit(r.ok?0:1))",
    ]);
    return true;
  }, 45_000, 2_000);

  // Drill 2: slow-inventory with REAL orders (matches scripts/inject-incident.sh slow-inventory)
  const invStartTime = currentIstHm();
  const invReservations = await evalSetupAndReserve('ci-drill-inv', 'prod-inv', 3);
  compose(['pause', 'inventory-1', 'inventory-2']);
  try {
    for (let i = 0; i < invReservations.length; i += 1) {
      await fetch('http://127.0.0.1:3000/api/checkout', {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${invReservations[i].token}`,
          'idempotency-key': `ci-inv-drill-${i}-${Date.now()}`,
        },
        body: JSON.stringify({ reservation_id: invReservations[i].reservationId }),
        signal: globalThis.AbortSignal.timeout(10_000),
      }).catch(() => {});
    }
  } finally {
    compose(['unpause', 'inventory-1', 'inventory-2']);
  }

  const invReport = await waitForCondition(
    'Ops Copilot slow_inventory detection',
    async () => {
      const r = await askCopilot(authHeader, `why did checkout errors spike at ${invStartTime}?`);
      if (
        r.incident_type === 'slow_inventory' &&
        r.numbers.http_5xx >= 1 &&
        (r.evidence?.correlation_ids?.length ?? 0) >= 1
      ) {
        return r;
      }
      throw new Error(
        `Got type=${r.incident_type}, numbers=${JSON.stringify(r.numbers)}, corr=${r.evidence?.correlation_ids?.length ?? 0}`,
      );
    },
    60_000,
    3_000,
  );
  const invSummary = JSON.stringify({
    incident_type: invReport.incident_type,
    confidence: invReport.confidence,
    numbers: invReport.numbers,
    what_happened: invReport.what_happened,
    likely_cause: invReport.likely_cause,
    corr_count: invReport.evidence.correlation_ids.length,
    key_logs: invReport.key_log_lines.length,
  });
  console.log('DRILL_SLOW_INVENTORY', invSummary);
  assertNoNoiseLogs(invReport, 'slow-inventory');
  if (invReport.confidence !== 'high' && invReport.confidence !== 'medium') {
    throw new Error(`DRILL_FAILED [slow-inventory]: Expected high/medium confidence, got ${invReport.confidence}`);
  }
  emitCiAnnotation('notice', 'Drill 2 slow-inventory', invSummary);
  console.log('[ok] All 3 Ops Copilot full-stack drills passed (no-incident, payment-outage, slow-inventory).');
}

main().catch((err) => {
  const msg = err instanceof Error ? err.message : String(err);
  emitCiAnnotation('error', 'Ops Copilot drill failed', msg);
  console.error(msg);
  process.exit(1);
});
