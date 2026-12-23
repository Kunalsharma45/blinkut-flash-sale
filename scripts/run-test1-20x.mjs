import { existsSync } from 'node:fs';
import { resolve } from 'node:path';

if (existsSync(resolve(import.meta.dirname, '..', '.env'))) {
  process.loadEnvFile(resolve(import.meta.dirname, '..', '.env'));
}

const BASE_URL = (process.env['BASE_URL'] ?? 'http://localhost:3000').replace(/\/+$/, '');
const INVENTORY_INTERNAL_URL = (
  process.env['INVENTORY_INTERNAL_URL'] ?? 'http://localhost:3001'
).replace(/\/+$/, '');
const SERVICE_TOKEN = process.env['INTERNAL_SERVICE_TOKEN'];
const RUNS = Number.parseInt(process.env['RUNS'] ?? '20', 10);
const STOCK = 100;
const USERS = 1000;

if (!SERVICE_TOKEN) {
  throw new Error('INTERNAL_SERVICE_TOKEN is required (load from .env or environment)');
}

async function reserveWithRetry429(token, storeId, productId) {
  let retries429 = 0;
  for (let attempt = 0; attempt <= 40; attempt += 1) {
    try {
      const res = await fetch(`${BASE_URL}/api/cart/reserve`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
      });

      const replica = res.headers.get('x-inventory-replica') ?? 'unknown';

      if (res.status === 429) {
        retries429 += 1;
        const retryAfterSec = Number.parseFloat(res.headers.get('retry-after') ?? '0.05');
        const delayMs = Math.min(300, Math.max(20, Number.isFinite(retryAfterSec) ? retryAfterSec * 60 : 25));
        await new Promise((r) => setTimeout(r, delayMs));
        continue;
      }

      return { status: res.status, retries429, replica };
    } catch (err) {
      return { status: -1, retries429, replica: 'error', err: err instanceof Error ? err.message : String(err) };
    }
  }
  return { status: 429, retries429, replica: 'exhausted' };
}

async function main() {
  let allPassed = true;
  console.log(`Running Test 1 x ${RUNS} against ${BASE_URL} (stock=${STOCK}, users=${USERS}, qty=1)`);

  for (let run = 1; run <= RUNS; run += 1) {
    const storeId = 'test1-20x-store';
    const productId = 'test1-20x-product';

    const setupRes = await fetch(`${BASE_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: storeId,
        product_id: productId,
        stock: STOCK,
        users: USERS,
      }),
    });
    if (setupRes.status !== 200) {
      throw new Error(`eval/setup failed on run ${run}: HTTP ${setupRes.status}`);
    }
    const { users } = await setupRes.json();

    const results = await Promise.all(
      users.map((u) => reserveWithRetry429(u.token, storeId, productId)),
    );

    const ok = results.filter((r) => r.status === 200).length;
    const conflict409 = results.filter((r) => r.status === 409).length;
    const retried429 = results.reduce((sum, r) => sum + r.retries429, 0);
    const errors = results.filter((r) => r.status !== 200 && r.status !== 409).length;
    const replicaCounts = {};
    for (const r of results) {
      if (r.replica && r.replica !== 'error' && r.replica !== 'exhausted') {
        replicaCounts[r.replica] = (replicaCounts[r.replica] ?? 0) + 1;
      }
    }

    const stockRes = await fetch(
      `${INVENTORY_INTERNAL_URL}/internal/stock/${encodeURIComponent(storeId)}/${encodeURIComponent(productId)}`,
      { headers: { 'x-service-token': SERVICE_TOKEN } },
    );
    const stock = await stockRes.json();

    const auditRes = await fetch(`${INVENTORY_INTERNAL_URL}/internal/audit`, {
      headers: { 'x-service-token': SERVICE_TOKEN },
    });
    const audit = await auditRes.json();

    const pass =
      ok === STOCK &&
      conflict409 === USERS - STOCK &&
      errors === 0 &&
      stock.available === 0 &&
      stock.held === STOCK &&
      stock.sold === 0 &&
      audit.oversell_violations_total === 0;

    if (!pass) {
      allPassed = false;
    }

    console.log(
      `Run ${String(run).padStart(2, '0')}/${RUNS}: ok=${ok} 409=${conflict409} 429_retries=${retried429} err=${errors} available=${stock.available} held=${stock.held} sold=${stock.sold} violations=${audit.oversell_violations_total} replicas=${JSON.stringify(replicaCounts)} ${pass ? 'PASS' : 'FAIL'}`,
    );
  }

  if (!allPassed) {
    process.exit(1);
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
