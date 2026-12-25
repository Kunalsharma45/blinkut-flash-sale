// Creates real confirmed sales so /api/ops/restock-suggestions and /ops/ show velocity rows.
// Requires ENABLE_EVAL=true on the target server (works cross-platform on Node 24+).
//
// Usage (PowerShell):
//   $env:BASE_URL="https://blinkut-kunal.duckdns.org"
//   $env:OPS_COPILOT_USER="admin"
//   $env:OPS_COPILOT_PASSWORD="<your password>"
//   node scripts/demo-restock.mjs

const BASE_URL = (process.env.BASE_URL || 'http://localhost:3000').replace(/\/+$/, '');
const OPS_URL = (process.env.OPS_URL || `${BASE_URL}/ops`).replace(/\/+$/, '');
const STORE_ID = process.env.STORE_ID || 'demo-restock-store';
const PRODUCT_ID = process.env.PRODUCT_ID || 'demo-hot-milk';
const STOCK = Number.parseInt(process.env.STOCK || '15', 10);
const SALES_COUNT = Number.parseInt(process.env.SALES_COUNT || '10', 10);

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function main() {
  console.log(`Seeding ${STORE_ID}/${PRODUCT_ID} with stock=${STOCK}, users=${SALES_COUNT}...`);
  const setupRes = await fetch(`${BASE_URL}/api/eval/setup`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, stock: STOCK, users: SALES_COUNT }),
  });
  if (!setupRes.ok) {
    throw new Error(`eval/setup failed: HTTP ${setupRes.status} ${await setupRes.text()}`);
  }
  const { users } = await setupRes.json();

  const orders = [];
  for (let i = 0; i < users.length; i += 1) {
    const user = users[i];
    const r = await fetch(`${BASE_URL}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${user.token}`,
      },
      body: JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    });
    if (!r.ok) {
      throw new Error(`reserve failed for user ${i}: HTTP ${r.status}`);
    }
    const { reservation_id: reservationId } = await r.json();
    const chk = await fetch(`${BASE_URL}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${user.token}`,
        'idempotency-key': `demo-restock-${Date.now()}-${i}`,
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    if (!chk.ok) {
      throw new Error(`checkout failed for user ${i}: HTTP ${chk.status}`);
    }
    const { id } = await chk.json();
    orders.push({ id, token: user.token });
  }

  console.log(`Created ${orders.length} orders. Waiting up to 30s for payment webhooks & confirmations...`);
  let confirmed = 0;
  let cancelled = 0;
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline && confirmed + cancelled < orders.length) {
    confirmed = 0;
    cancelled = 0;
    for (const o of orders) {
      const r = await fetch(`${BASE_URL}/api/orders/${encodeURIComponent(o.id)}`, {
        headers: { authorization: `Bearer ${o.token}` },
      });
      if (!r.ok) {
        continue;
      }
      const b = await r.json();
      if (b.status === 'CONFIRMED') confirmed += 1;
      if (b.status === 'CANCELLED' || b.status === 'REFUNDED') cancelled += 1;
    }
    if (confirmed + cancelled < orders.length) {
      await sleep(1_500);
    }
  }
  console.log(`Order outcomes: CONFIRMED=${confirmed}, CANCELLED/REFUNDED=${cancelled}, total=${orders.length}`);

  // Wait briefly for stock.confirmed events to land in catalog read model.
  await sleep(2_000);

  const opsUser = process.env.OPS_COPILOT_USER;
  const opsPass = process.env.OPS_COPILOT_PASSWORD;
  if (opsUser && opsPass) {
    const auth = `Basic ${Buffer.from(`${opsUser}:${opsPass}`).toString('base64')}`;
    const res = await fetch(`${OPS_URL}/api/ops/restock-suggestions?windowMinutes=60&targetMinutes=60`, {
      headers: { authorization: auth },
    });
    console.log(`GET ${OPS_URL}/api/ops/restock-suggestions -> HTTP ${res.status}`);
    console.log(JSON.stringify(await res.json(), null, 2));
  } else {
    console.log(`Set OPS_COPILOT_USER and OPS_COPILOT_PASSWORD to print suggestions, or open ${OPS_URL}/ in your browser.`);
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
