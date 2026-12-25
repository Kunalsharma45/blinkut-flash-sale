# blinkut-flash-sale

Festival flash-sale core for **Blinkut**: zero-oversell inventory (PostgreSQL authority), transactional outbox + Redpanda, idempotent consumers, saga checkout, CQRS catalog read model, spike protection, observability & AI Ops Copilot, k6 load suite, and chaos tests.

## Live Deployment

- **Live API:** https://blinkut-kunal.duckdns.org
- **API Docs (OpenAPI 3.1):** https://blinkut-kunal.duckdns.org/docs
- **Health Check:** https://blinkut-kunal.duckdns.org/health/ready
- **Grafana:** `https://blinkut-kunal.duckdns.org/grafana/` (password protected)
- **Ops Copilot:** `https://blinkut-kunal.duckdns.org/ops/` (Basic Auth protected)
- **Repository:** https://github.com/Kunalsharma45/blinkut-flash-sale
- **Submission Details:** [docs/SUBMISSION.md](docs/SUBMISSION.md)

## Architecture

```mermaid
flowchart LR
  C["Clients / k6"] -->|HTTPS| Caddy["Caddy TLS"]
  Caddy --> GW1["gateway-1 (:3000)"]
  Caddy --> GW2["gateway-2 (:3002)"]
  Caddy -->|/grafana/*| G["Grafana (:3009)"]
  Caddy -->|/ops/*| OC["ops-copilot (:3008)"]

  GW1 & GW2 -->|"auth -> sold-out -> RL -> WQ"| R[("Redis 8")]
  GW1 & GW2 -->|/api/stores/:id/products| CAT["catalog-1 & catalog-2"]
  GW1 & GW2 -->|/api/cart/reserve| INV["inventory-1 & inventory-2"]
  GW1 & GW2 -->|/api/checkout, webhook, orders| CHK["checkout"]

  INV --> PG_I[("inventory_db")]
  CHK --> PG_C[("checkout_db")]
  CAT --> PG_CAT[("catalog_db")]
  CAT --> R
  PM["payment-mock"] --> PG_P[("payment_mock_db")]
  NTF["notification"] --> PG_N[("notification_db")]

  INV & CHK & PM -->|"outbox relay"| RP[("Redpanda (Kafka API)")]
  RP -->|"inventory.events"| CAT
  RP -->|"inventory.commands"| INV
  RP -->|"inventory.events / payment.events"| CHK
  RP -->|"payment.commands"| PM
  RP -->|"checkout.events"| NTF
  PM -->|"signed HMAC webhook"| GW1

  PROM["Prometheus"] -->|scrape /metrics| GW1 & GW2 & INV & CAT & CHK & PM & NTF
  ALLOY["Grafana Alloy"] -->|Docker JSON logs| LOKI[("Loki")]
  G --> PROM & LOKI
  OC -->|read-only MCP| PROM & LOKI & INV & RP
```

## One-Command Start (from a clean clone)

Requires Docker (running) and Node.js `24.x`:

```bash
node scripts/start.mjs
```

Starts core application services first (Postgres 18, Redis 8, Redpanda v26.3.2, `redpanda-init`, `migrate`, 2 `inventory`, 2 `catalog`, `checkout`, `payment-mock`, `notification`, 2 `gateway`), waits until healthy, then starts observability (`prometheus`, `loki`, `alloy`, `grafana`, `ops-copilot`) independently so monitoring failures never block the storefront API.

All **17 long-running services** use `restart: unless-stopped` (verified in CI `stack-smoke`); one-shot init jobs (`redpanda-init`, `migrate`) use `restart: "no"`. Confirm Docker itself starts on reboot on the server with `sudo systemctl is-enabled docker`.

- Gateway 1: `http://localhost:3000`
- Gateway 2: `http://localhost:3002`
- Ops Copilot: `http://localhost:3008`
- Grafana: `http://localhost:3009/grafana/`
- Stop stack: `docker compose down` (add `-v` to wipe volumes)

## Seed Data

Creates 500 dark stores (`store-001`..`store-500`), 20 hot products (`prod-01`..`prod-20`), and **50,000 total units** (5 units per store-product pair), emitting `stock.seeded` events idempotently:

```bash
pnpm install
pnpm seed
```

Pass `-- --reset` to reset stock with incremented `version` and `epoch`. Under the production overlay (no host port on Postgres):

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile tools run --rm seed
```

## Tests & Chaos Checks

```bash
pnpm typecheck
pnpm lint
pnpm build
pnpm test              # unit tests (12 files, 40 tests)
pnpm test:integration  # Testcontainers: Postgres 18, Redis 8, Redpanda (includes chaos tests)
```

Live Compose chaos script (restarts `inventory` consumers, `checkout` outbox relay, and `redpanda`, then checks DB invariants):

```bash
COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./chaos/run-chaos.sh
```

See [chaos/README.md](chaos/README.md) for automated Testcontainers chaos scenarios (`services/checkout/tests/integration/chaos.test.ts`).

## Load Testing with k6 (Phase 6)

Scripts in [load/](load/) count `409` (sold out) and `429` (broken down by `rate_limit (user)`, `rate_limit (ip)`, `waiting_room`, `overloaded`, `other`) separately from unexpected errors:

- `load/smoke.js` — quick grader smoke check (health, browse, optional reserve → checkout → order poll)
- `load/browse.js` — catalog browse across 500 stores
- `load/hot-product.js` — one store, one product hammer on `POST /api/cart/reserve`
- `load/full-checkout.js` — end-to-end reserve → checkout → terminal order status
- `load/spike.js` — sudden burst on one store + product (30% browse / 70% reserve)

### Install k6 on Windows

```powershell
winget install k6 --source winget
```

Or via Chocolatey: `choco install k6`. Verify with `k6 version`.

### Run Against Live Server (from a separate machine)

```powershell
mkdir load\results -Force | Out-Null

# 1. Smoke
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org load/smoke.js | Tee-Object load/results/smoke-live.txt

# 2. Browse (500 stores)
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org -e TARGET_RPS=300 -e DURATION=30s load/browse.js | Tee-Object load/results/browse-live.txt

# 3. Hot-product hammer (one store, one product)
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org -e STORE_ID=k6-hot-store -e PRODUCT_ID=k6-hot-prod -e STOCK=500 -e USERS=1000 -e TARGET_RPS=300 -e DURATION=20s load/hot-product.js | Tee-Object load/results/hot-product-live.txt

# 4. Full checkout saga
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org -e STORE_ID=k6-chk-store -e PRODUCT_ID=k6-chk-prod -e ORDER_COUNT=100 -e STOCK=100 -e VUS=20 load/full-checkout.js | Tee-Object load/results/full-checkout-live.txt

# 5. Spike (30% browse / 70% reserve on one product)
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org -e STORE_ID=k6-spike-store -e PRODUCT_ID=k6-spike-prod -e STOCK=200 -e USERS=1500 -e BASE_RPS=50 -e SPIKE_RPS=600 -e SPIKE_DURATION=15s load/spike.js | Tee-Object load/results/spike-live.txt
```

### Check Oversell Count on the Server (After Every Run)

```bash
cd ~/blinkut-flash-sale
docker compose -f docker-compose.yml -f docker-compose.prod.yml exec -T inventory-1 node -e \
  "fetch('http://127.0.0.1:3001/internal/audit',{headers:{'x-service-token':process.env.INTERNAL_SERVICE_TOKEN}}).then(async r=>console.log(JSON.stringify(await r.json(),null,2)))"
```

Expected: `"oversell_violations_total": 0` and `"violations": []`.

> **Single-IP note:** `gateway` defaults to `RATE_LIMIT_IP_CAPACITY=5000` and `RATE_LIMIT_IP_REFILL_PER_SEC=2000`. Loads above `2,000 req/s` from one IP will show up under `429 rate_limit (ip)`. Temporarily raise those in server `.env` only when measuring raw backend ceiling from one IP, then restore them.

## Incident Drill (Ops Copilot Demo)

```bash
COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./scripts/inject-incident.sh payment-outage 90
COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./scripts/inject-incident.sh slow-inventory 45
```

Prints exact `Asia/Kolkata` and UTC timestamps and restores settings automatically on exit.

## Measured Results (Honest Status)

- **CI (`ubuntu-latest`, ephemeral Testcontainers / Compose — NOT live Sydney VM numbers):**
  - 50,000 stock events (60% across 20 hot keys): `2,499 eps`, `p50=0.02s`, `p95=0.035s`, `max=0.111s` (run `51563545946`).
  - 2,000 checkouts → `CONFIRMED`: `12,710ms` (`157 ops/s`), `retries_503=0` on `ubuntu-latest` (`51563545946`); `64–83s` (`24–31 ops/s`) locally on Docker Desktop (see [docs/KNOWN_ISSUES.md](docs/KNOWN_ISSUES.md)).
  - Ops Copilot live CI drills (`51581869674`): `no-incident` (`none`, `high`), `payment-outage` (`payment_outage`, `high`, `http_5xx=0`, `payment_failed=3`, `webhook_dropped=3`, `cancelled_timeout=3`, `orders_stuck_pending=3`), `slow-inventory` (`slow_inventory`, `high`, `http_5xx=3`).
- **Live AWS Sydney VM (`m7i-flex.large`, 2 vCPU, 8 GB RAM — load run from India, ~`287–290 ms` RTT, **10%** mock payment failure rate during these runs; live server now uses **2%**):**
  - `smoke.js`: `8` reqs, `1.1 req/s`, overall `p50=295.3 ms`, `p95=474.7 ms`, `max=539.2 ms`, reserve `297.2 ms`, checkout `341.3 ms`, browse `286.9 ms`, `200=7`, `409=0`, `429=0`, unexpected errors `0 (0.00%)` — **latency threshold PASS** (`< 2000 ms`).
  - `browse.js`: `10641` reqs, `265.3 req/s`, browse `p50=287.3 ms`, `p95=361.9 ms`, `max=996.7 ms`, `200=10641`, `409=0`, `429=0`, unexpected errors `0 (0.00%)` — **latency threshold FAIL** (`blinkut_browse_duration p(95) 361.9 ms >= 300 ms`).
  - `hot-product.js` (stock `500`, users `1000`): `7273` reqs, `220.4 req/s`, reserve `p50=290.0 ms`, `p95=1900.6 ms`, `max=2630.9 ms`, `200=500` (`PASS (500 <= 500 stock)`), `409=6772`, `429=0`, unexpected errors `0 (0.00%)` — **latency threshold FAIL** (`blinkut_reserve_duration p(95) 1900.6 ms >= 300 ms`).
  - `full-checkout.js` (`100` orders, VUs `20`): `480` reqs, `17.6 req/s`, reserve `p95=399.5 ms`, checkout `p95=547.9 ms`, terminal `p95=6068.1 ms`, `200=479`, `CONFIRMED=89`, `CANCELLED=11`, `REFUNDED=0`, `STILL_PENDING=0`, unexpected errors `0 (0.00%)` — **latency threshold FAIL** (`blinkut_reserve_duration p(95) 399.5 ms >= 300 ms`).
  - Full raw UTF-8 outputs saved in [load/results/](load/results/) (`spike-live.txt` not yet run).
- **Live AWS Sydney VM — Same-Region k6 (from a second Sydney EC2 instance, raw files committed unchanged in [load/results/](load/results/)):**
  - `sydney-browse-500.txt`: `17644` reqs, `441.1 req/s`, `p50=20.8 ms`, `p95=277.9 ms`, `max=1878.2 ms`, `0` errors — **PASS**.
  - `sydney-browse-1000.txt`: `21511` reqs, `537.8 req/s`, `p50=509.5 ms`, `p95=1013.6 ms`, `max=15584.8 ms`, `108` errors (`0.50%`), `429=0`, hit `400` maxVUs — **FAIL** (led to raw-JSON catalog cache + `<= 1s` coalescing gateway micro-cache; see [docs/DECISIONS.md](docs/DECISIONS.md)).
  - `sydney-hot-500.txt`: `17321` reqs, `432.9 req/s`, reserve `p50=1.5 ms`, `p95=338.8 ms`, `200=500`, `409=16820`, `0` errors — **FAIL** (`>= 300 ms`).
  - `sydney-hot-1000.txt`: `33345` reqs, `825.2 req/s`, reserve `p50=7.4 ms`, `p95=275.8 ms`, `200=500`, `409=32844`, `0` errors — **PASS** (`< 300 ms`, hit `600` maxVUs).
- **Bonus — Restock suggestions (verified live on Sydney VM):** `10` confirmed sales produced `available=5`, `minutes_to_stockout=30`, `suggested_qty=5` via `GET /api/ops/restock-suggestions` and `/ops/`.
- **Local browse optimization benchmark (1 gateway + 1 catalog, Redis 8, Postgres 18, `logLevel: silent`, 64 conc, 8s — NOT live VM):** `uniform_500_stores` improved from `1,337.9 req/s` (`p95=92.54 ms`, `21.05` Redis calls/req) to `2,355.6 req/s` (`p95=46.25 ms`, `1.00` call/req) with catalog-only raw JSON cache, and `6,384.8–6,947.0 req/s` (`p95=23.36–26.40 ms`) with the `1s` gateway micro-cache; `hot_1_store` improved from `1,806.2 req/s` (`p95=48.86 ms`) to `9,146.6–9,794.2 req/s` (`p95=9.62–11.13 ms`, `8` Redis `GET`s total).

## Known Limitations

See [docs/KNOWN_ISSUES.md](docs/KNOWN_ISSUES.md):
1. Intermittent `read ECONNRESET` on early runs of 500/1,000-way bursts against Windows Docker Desktop (0 data loss, 0 server errors; unproven root cause).
2. Slow single-box hot-key checkout throughput (`24–31 ops/s` on local Docker Desktop vs `157 ops/s` on `ubuntu-latest`).
3. Single Redpanda broker and single Postgres instance (no multi-AZ HA).
