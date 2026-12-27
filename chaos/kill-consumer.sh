#!/usr/bin/env bash
set -euo pipefail

# Local-only chaos test: SIGKILLs checkout, inventory-1, and inventory-2 while
# ~20 orders are in flight, restarts them, and verifies every order finishes
# with zero duplicate confirms/refunds and zero oversell violations.
#
# Usage (local Compose stack running):
#   COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./chaos/kill-consumer.sh
#   (defaults to docker-compose.yml)

BASE_URL="${BASE_URL:-http://localhost:3000}"
COMPOSE_ARGS="${COMPOSE_ARGS:--f docker-compose.yml}"
ORDER_COUNT="${ORDER_COUNT:-20}"

if [[ "${BASE_URL}" != http://localhost* && "${BASE_URL}" != http://127.0.0.1* && "${ALLOW_REMOTE:-0}" != "1" ]]; then
  echo "Refusing to run chaos/kill-consumer.sh against non-local BASE_URL=${BASE_URL} (set ALLOW_REMOTE=1 only if intended)." >&2
  exit 1
fi

# shellcheck disable=SC2086
dc() {
  docker compose ${COMPOSE_ARGS} "$@"
}

read_pm_config() {
  dc exec -T payment-mock node -e \
    "fetch('http://127.0.0.1:3005/admin/config',{headers:{'x-service-token':process.env.INTERNAL_SERVICE_TOKEN}}).then(async r=>{if(!r.ok)process.exit(1);console.log(await r.text());})"
}

set_pm_config() {
  local payload="$1"
  dc exec -T -e PM_PAYLOAD="${payload}" payment-mock node -e \
    "fetch('http://127.0.0.1:3005/admin/config',{method:'PUT',headers:{'content-type':'application/json','x-service-token':process.env.INTERNAL_SERVICE_TOKEN},body:process.env.PM_PAYLOAD}).then(async r=>{if(!r.ok){console.error(r.status,await r.text());process.exit(1);}})"
}

wait_healthy() {
  local svc="$1"
  local i
  for i in $(seq 1 45); do
    local cid
    cid="$(dc ps -q "${svc}")"
    if [[ -n "${cid}" ]]; then
      local h
      h="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "${cid}")"
      if [[ "${h}" == "healthy" ]]; then
        echo "[ok] ${svc} is healthy"
        return 0
      fi
    fi
    sleep 1
  done
  echo "[fail] ${svc} did not become healthy in 45s" >&2
  return 1
}

ORIG_PM_CONFIG="$(read_pm_config)"
restore_pm_config() {
  if [[ -n "${ORIG_PM_CONFIG:-}" ]]; then
    set_pm_config "${ORIG_PM_CONFIG}" >/dev/null 2>&1 || true
    echo "[ok] restored payment-mock runtime config"
  fi
}
trap restore_pm_config EXIT

echo "[1/6] Configuring payment-mock: delay=2000-4000ms, failureRate=0, droppedRate=0, autoWebhooksEnabled=true"
set_pm_config '{"delayMinMs":2000,"delayMaxMs":4000,"failureRate":0,"duplicateRate":0,"droppedRate":0,"autoWebhooksEnabled":true}'

STORE_ID="chaos-kill-$(date +%s)"
PROD_ID="prod-1"
STOCK="$((ORDER_COUNT + 5))"
echo "[2/6] Seeding ${STORE_ID}/${PROD_ID} stock=${STOCK} users=${ORDER_COUNT} and submitting ${ORDER_COUNT} orders..."

STATE_FILE="$(mktemp)"
trap 'rm -f "${STATE_FILE}"; restore_pm_config' EXIT

node -e '
const fs = require("fs");
const BASE = process.argv[1];
const STORE = process.argv[2];
const PROD = process.argv[3];
const STOCK = Number(process.argv[4]);
const COUNT = Number(process.argv[5]);
const OUT = process.argv[6];

(async () => {
  const setup = await fetch(`${BASE}/api/eval/setup`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ store_id: STORE, product_id: PROD, stock: STOCK, users: COUNT }),
  });
  if (!setup.ok) throw new Error(`eval/setup HTTP ${setup.status}: ${await setup.text()}`);
  const { users } = await setup.json();
  const orders = [];
  await Promise.all(users.map(async (u, i) => {
    const r = await fetch(`${BASE}/api/cart/reserve`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${u.token}` },
      body: JSON.stringify({ store_id: STORE, product_id: PROD, qty: 1 }),
    });
    if (!r.ok) throw new Error(`reserve ${i} HTTP ${r.status}`);
    const { reservation_id } = await r.json();
    const c = await fetch(`${BASE}/api/checkout`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${u.token}`,
        "idempotency-key": `chaos-kill-${STORE}-${i}`,
      },
      body: JSON.stringify({ reservation_id }),
    });
    if (!c.ok) throw new Error(`checkout ${i} HTTP ${c.status}`);
    const body = await c.json();
    orders.push({ id: body.id, token: u.token });
  }));
  fs.writeFileSync(OUT, JSON.stringify({ storeId: STORE, orders }));
  console.log(`Created ${orders.length} orders for ${STORE}`);
})().catch((e) => { console.error(e); process.exit(1); });
' "${BASE_URL}" "${STORE_ID}" "${PROD_ID}" "${STOCK}" "${ORDER_COUNT}" "${STATE_FILE}"

echo "[3/6] SIGKILLing checkout while orders are unfinished, then restarting..."
dc kill -s SIGKILL checkout
sleep 2
dc up -d --no-deps checkout
wait_healthy checkout

echo "[4/6] SIGKILLing inventory-1, restarting, then SIGKILLing inventory-2 and restarting..."
dc kill -s SIGKILL inventory-1
sleep 1
dc up -d --no-deps inventory-1
wait_healthy inventory-1

dc kill -s SIGKILL inventory-2
sleep 1
dc up -d --no-deps inventory-2
wait_healthy inventory-2

echo "[5/6] Waiting up to 120s for all ${ORDER_COUNT} orders to reach CONFIRMED/CANCELLED/REFUNDED..."
node -e '
const fs = require("fs");
const BASE = process.argv[1];
const { orders } = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
(async () => {
  const deadline = Date.now() + 120_000;
  let counts = {};
  while (Date.now() < deadline) {
    counts = { CONFIRMED: 0, CANCELLED: 0, REFUNDED: 0, OTHER: 0 };
    for (const o of orders) {
      const r = await fetch(`${BASE}/api/orders/${o.id}`, {
        headers: { authorization: `Bearer ${o.token}` },
      });
      if (!r.ok) { counts.OTHER += 1; continue; }
      const b = await r.json();
      if (b.status in counts) counts[b.status] += 1;
      else counts.OTHER += 1;
    }
    console.log("Order statuses:", JSON.stringify(counts));
    if (counts.OTHER === 0) return;
    await new Promise((r) => setTimeout(r, 2000));
  }
  throw new Error(`Unfinished orders remain: ${JSON.stringify(counts)}`);
})().catch((e) => { console.error(e); process.exit(1); });
' "${BASE_URL}" "${STATE_FILE}"

echo "[6/6] Checking duplicate confirms/refunds and inventory oversell audit..."
DUP_CONF="$(dc exec -T -e STORE_ID="${STORE_ID}" postgres sh -c 'psql -U "$POSTGRES_USER" -d "${CHECKOUT_DB_NAME:-checkout_db}" -v store_id="$STORE_ID" -tAc "SELECT COALESCE(MAX(c),0) FROM (SELECT COUNT(*) AS c FROM order_history oh JOIN orders o ON o.id = oh.order_id WHERE o.store_id = '\''$STORE_ID'\'' AND oh.to_status = '\''CONFIRMED'\'' GROUP BY oh.order_id) t;"' | tr -d '[:space:]')"
DUP_REF="$(dc exec -T -e STORE_ID="${STORE_ID}" postgres sh -c 'psql -U "$POSTGRES_USER" -d "${CHECKOUT_DB_NAME:-checkout_db}" -v store_id="$STORE_ID" -tAc "SELECT COALESCE(MAX(c),0) FROM (SELECT COUNT(*) AS c FROM order_history oh JOIN orders o ON o.id = oh.order_id WHERE o.store_id = '\''$STORE_ID'\'' AND oh.to_status = '\''REFUNDED'\'' GROUP BY oh.order_id) t;"' | tr -d '[:space:]')"
DUP_EVT_CONF="$(dc exec -T -e STORE_ID="${STORE_ID}" postgres sh -c 'psql -U "$POSTGRES_USER" -d "${CHECKOUT_DB_NAME:-checkout_db}" -tAc "SELECT COALESCE(MAX(c),0) FROM (SELECT COUNT(*) AS c FROM outbox WHERE event_type = '\''order.confirmed'\'' AND payload->'\''data'\''->>'\''store_id'\'' = '\''$STORE_ID'\'' GROUP BY payload->'\''data'\''->>'\''order_id'\'') t;"' | tr -d '[:space:]')"
DUP_EVT_REF="$(dc exec -T -e STORE_ID="${STORE_ID}" postgres sh -c 'psql -U "$POSTGRES_USER" -d "${CHECKOUT_DB_NAME:-checkout_db}" -tAc "SELECT COALESCE(MAX(c),0) FROM (SELECT COUNT(*) AS c FROM outbox WHERE event_type = '\''order.refunded'\'' AND payload->'\''data'\''->>'\''store_id'\'' = '\''$STORE_ID'\'' GROUP BY payload->'\''data'\''->>'\''order_id'\'') t;"' | tr -d '[:space:]')"
TERM_ORDERS="$(dc exec -T -e STORE_ID="${STORE_ID}" postgres sh -c 'psql -U "$POSTGRES_USER" -d "${CHECKOUT_DB_NAME:-checkout_db}" -tAc "SELECT COUNT(*) FROM orders WHERE store_id = '\''$STORE_ID'\'' AND status IN ('\''CONFIRMED'\'','\''CANCELLED'\'','\''REFUNDED'\'');"' | tr -d '[:space:]')"
DUP_PM_REF="$(dc exec -T -e STORE_ID="${STORE_ID}" postgres sh -c 'psql -U "$POSTGRES_USER" -d "${PAYMENT_MOCK_DB_NAME:-payment_mock_db}" -tAc "SELECT COALESCE(MAX(c),0) FROM (SELECT COUNT(*) AS c FROM refunds r JOIN charges ch ON ch.order_id = r.order_id WHERE ch.store_id = '\''$STORE_ID'\'' GROUP BY r.order_id) t;"' | tr -d '[:space:]')"

echo "terminal_orders_in_db=${TERM_ORDERS}"
echo "max_confirmed_history_per_order=${DUP_CONF}"
echo "max_refunded_history_per_order=${DUP_REF}"
echo "max_order_confirmed_outbox_per_order=${DUP_EVT_CONF}"
echo "max_order_refunded_outbox_per_order=${DUP_EVT_REF}"
echo "max_payment_mock_refunds_per_order=${DUP_PM_REF}"

if [[ "${TERM_ORDERS}" -ne "${ORDER_COUNT}" ]]; then
  echo "[fail] Expected ${ORDER_COUNT} terminal orders in DB, got ${TERM_ORDERS}!" >&2
  exit 1
fi
if [[ "${DUP_CONF}" -gt 1 || "${DUP_REF}" -gt 1 || "${DUP_EVT_CONF}" -gt 1 || "${DUP_EVT_REF}" -gt 1 || "${DUP_PM_REF}" -gt 1 ]]; then
  echo "[fail] Duplicate confirm or refund detected!" >&2
  exit 1
fi

AUDIT="$(dc exec -T inventory-1 node -e \
  "fetch('http://127.0.0.1:3001/internal/audit',{headers:{'x-service-token':process.env.INTERNAL_SERVICE_TOKEN}}).then(async r=>{const t=await r.text();console.log(t);const j=JSON.parse(t);if(j.oversell_violations_total!==0)process.exit(1);})")"
echo "inventory_audit=${AUDIT}"

echo "PASS: chaos/kill-consumer.sh verified all ${ORDER_COUNT} orders terminal, 0 duplicate confirms/refunds, 0 oversell violations."
