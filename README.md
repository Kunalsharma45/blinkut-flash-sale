# blinkut-flash-sale

Festival flash-sale core for **Blinkut**: zero-oversell inventory (PostgreSQL authority), transactional outbox + Redpanda, idempotent consumers, saga checkout, CQRS catalog read model, spike protection, observability & AI Ops Copilot, restock suggestions bonus, k6 load suite, and chaos tests.

- **Architecture:** [ARCHITECTURE.md](ARCHITECTURE.md) (diagrams, full data model, consistency guarantees, trade-offs)
- **Plain-English Walkthrough:** [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md)
- **Submission & Links:** [docs/SUBMISSION.md](docs/SUBMISSION.md)
- **Design Decisions & Spec Overrides:** [docs/DECISIONS.md](docs/DECISIONS.md) | [docs/ASSUMPTIONS.md](docs/ASSUMPTIONS.md) | [docs/KNOWN_ISSUES.md](docs/KNOWN_ISSUES.md)

## Live Deployment

- **Live API:** https://blinkut-kunal.duckdns.org
- **API Docs (OpenAPI 3.1):** https://blinkut-kunal.duckdns.org/docs
- **Health Check:** https://blinkut-kunal.duckdns.org/health/ready
- **Grafana:** `https://blinkut-kunal.duckdns.org/grafana/` (login required)
- **Ops Copilot & Restock Suggestions:** `https://blinkut-kunal.duckdns.org/ops/` (Basic Auth required)
- **Repository:** https://github.com/Kunalsharma45/blinkut-flash-sale

## Architecture Overview

```mermaid
flowchart LR
  C["Clients / k6"] -->|HTTPS| Caddy["Caddy TLS"]
  Caddy --> GW1["gateway-1 (:3000)"]
  Caddy --> GW2["gateway-2 (:3002)"]
  Caddy -->|/grafana/*| G["Grafana (:3009)"]
  Caddy -->|/ops/*| OC["ops-copilot (:3008)"]

  GW1 & GW2 -->|"auth -> sold-out -> RL -> WQ"| R[("Redis 8")]
  GW1 & GW2 -->|"<=1s cache + coalesce"| CAT["catalog-1 & catalog-2"]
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
  OC -->|read-only MCP| PROM & LOKI & INV & CAT & RP
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for the sequence diagram, all 5 database schemas, Redis keyspace, Redpanda topics, consistency model, and trade-offs.

## Setup & One-Command Start

Requires Docker (running) and Node.js `24.x` (pinned in `.node-version`, `Dockerfile`, and CI).

```bash
cp .env.example .env
# Edit .env and replace all placeholder secrets/passwords before starting!
node scripts/start.mjs
```

`node scripts/start.mjs` starts core services first (Postgres 18, Redis 8, Redpanda v26.3.2, `redpanda-init`, `migrate`, 2 `inventory`, 2 `catalog`, `checkout`, `payment-mock`, `notification`, 2 `gateway`), waits until healthy, then starts observability (`prometheus`, `loki`, `alloy`, `grafana`, `ops-copilot`) separately so monitoring failures never block the API.

### `.env.example` Key Variables

Never commit `.env`. See [.env.example](.env.example) for the full template:
- **Databases / Broker:** `POSTGRES_SUPERUSER_PASSWORD`, `INVENTORY_DB_PASSWORD`, `CHECKOUT_DB_PASSWORD`, `CATALOG_DB_PASSWORD`, `PAYMENT_MOCK_DB_PASSWORD`, `NOTIFICATION_DB_PASSWORD`, `REDIS_PASSWORD`
- **Auth & Webhooks:** `JWT_SECRET`, `INTERNAL_SERVICE_TOKEN`, `PAYMENT_WEBHOOK_SECRET`, `ORDER_ID_NAMESPACE`
- **Eval & Limits:** `ENABLE_EVAL` (`true` for grader/demo eval setup), `EVAL_MAX_STOCK`, `EVAL_MAX_USERS`, `MAX_RESERVE_QTY`, `ORDER_RECOVERY_AGE_MS` (`30000`), `GATEWAY_BROWSE_CACHE_TTL_MS` (`0..1000`, default `1000`), `RATE_LIMIT_USER_*`, `RATE_LIMIT_IP_*`, `WAITING_ROOM_CAPACITY` (`600`)
- **Payment Mock:** `PAYMENT_MOCK_AUTO_WEBHOOKS` (default `true`), `PAYMENT_MOCK_FAILURE_RATE` (`.env.example` default `0.1`; live VM runs `0.02`), `PAYMENT_MOCK_DELAY_MIN_MS`/`MAX_MS`
- **Observability & Copilot:** `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD`, `OPS_COPILOT_USER`, `OPS_COPILOT_PASSWORD`, optional `LLM_API_KEY` / `LLM_BASE_URL` / `LLM_MODEL`

### Local URLs

- Gateway 1 / 2: `http://localhost:3000` / `http://localhost:3002`
- Ops Copilot & Restock Table: `http://localhost:3008`
- Grafana: `http://localhost:3009/grafana/`
- Stop stack: `docker compose down` (add `-v` to wipe volumes)

All **17 long-running services** use `restart: unless-stopped`; one-shot jobs (`redpanda-init`, `migrate`) use `restart: "no"`.

### Seed Data

Creates 500 dark stores (`store-001`..`store-500`), 20 hot products (`prod-01`..`prod-20`), and **50,000 total units** (5 units per store-product pair), emitting `stock.seeded` events idempotently:

```bash
pnpm install
pnpm seed
```

Pass `-- --reset` to reset stock with incremented `version` and `epoch`. With the production overlay (no host port on Postgres):

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile tools run --rm seed
```

## Test Logins

Demo logins for judges. The Grafana login uses the read-only `Viewer` role (the Grafana admin password is not committed). The Ops Copilot Basic Auth login uses username `admin` and its demo password is listed below; all Ops Copilot routes (`GET /`, `GET /api/tools`, `POST /api/chat`, `GET /api/ops/restock-suggestions`) are read-only and cannot modify stock, orders, config, or DLQs. No database, Redis, JWT, webhook, or internal service secrets are committed.

| Surface | URL | Username | Password |
| --- | --- | --- | --- |
| Grafana | https://blinkut-kunal.duckdns.org/grafana/ | judge | eea0a5cb6650809b |
| Ops Copilot and Restock | https://blinkut-kunal.duckdns.org/ops/ | admin | 9b5e4d77d262e10c59222ab8 |

API test users: `POST /api/eval/setup` returns a token for each user in `users[].token`.

## Feature Status & Honest Limits

| Area | Status | Notes / Honest Limits |
|---|---|---|
| Public API contract (`docs/SPEC.md` §4) | Done & live-verified | All 6 endpoints verified live, including signed/duplicate/bad-sig/stale webhook checks |
| Zero-oversell inventory + lock ordering + epoch isolation | Done & tested | `oversell_violations_total = 0` across Tests 1–2, 500-burst, chaos, and live runs |
| Checkout saga, idempotency, timeout void/refund | Done & tested | `pending_webhooks` retries survive restarts (`max_attempts=10`, `~26 s` window) |
| Stuck `PAID` / `REFUND_PENDING` order recovery (`27b4b08`) | Integration-tested & deployed (not triggered live) | `003_order_recovery.sql` + `FOR UPDATE SKIP LOCKED` sweeper (`ORDER_RECOVERY_AGE_MS=30000`, backoff `15–120 s`, max `8` attempts); `inventory.already_confirmed`; `payment.refunded` re-emit with same `refund_id` |
| Transactional outbox, DLQ CLI, offset-0 replay | Done & tested | 17 event JSON Schemas + `envelope.schema.json` (18 files in `docs/events/`); `inventory.events` unlimited retention; containerized `dlq` CLI added; **DLQ replay not tried live** |
| CQRS catalog read model + raw JSON cache + `≤ 1 s` gateway coalescing | Done & live-verified (`5780441`) | `browse` at `1,000 req/s` improved `537.8 → 879.4 req/s`, `p95 1013.6 → 264.8 ms`, `108 → 0` errors (`PASS`); `2,000 req/s` capped at `960.2 req/s` (`p95=1487.2 ms`, `0` errors); **`3,000 req/s` not tested** |
| Spike protection (sold-out `409`, token buckets, FIFO waiting room) | Done & live-verified | `500`-concurrent local burst gets `0` `429`s; post-fix `sydney-hot-1000-after` saw `759` waiting-room `429`s & `p95=1329.4 ms` (`rerun`: `0` `429`s, `p95=518.0 ms`, worse than pre-fix `275.8 ms`); fails open on Redis errors |
| Observability (Prometheus, Loki, Alloy, Grafana) | Done & live | Retention sized for 30 GB disk (`3d/512MB` Prom, `72h` Loki, `10m × 3` Docker logs) |
| Ops Copilot (6 read-only MCP tools + `/ops/` chat UI) | Done & live-verified | Deterministic without LLM key; verified live on `payment-outage` drill |
| Bonus: Restock suggestions (`GET /api/ops/restock-suggestions`) | Done & live-verified | `10` confirmed sales → `available=5`, `minutes_to_stockout=30`, `suggested_qty=5` |
| Bonus: Nearest store / Helm chart / web storefront / kill switch / notify-me | Not built | Prioritized correctness, observability, load evidence, and restock bonus before deadline |

### Known Limitations ([docs/KNOWN_ISSUES.md](docs/KNOWN_ISSUES.md))
1. **Single-VM / single-replica limits:** one Postgres instance and one Redpanda broker (no multi-AZ HA); `checkout`, `payment-mock`, and `notification` run single replicas; `checkout` calls `http://inventory-1:3001` directly for synchronous `begin-payment`.
2. **Intermittent `read ECONNRESET` on Windows Docker Desktop bursts:** seen on early Run 01–02 of 500/1,000-way local bursts (`0` server errors, `0` oversell; root cause unproven without packet capture).
3. **Hot-key checkout throughput:** `47 ops/s` (`2,000` `CONFIRMED` in `42.7 s` on `5780441`; earlier Phase 4.5–5 runs were `24–33 ops/s`) on local single-host Testcontainers vs `157 ops/s` (`12.7 s`) on CI `ubuntu-latest`.
4. **Live validation gaps:** stuck `PAID`/`REFUND_PENDING` order recovery (`27b4b08`) is integration-tested and deployed, **not triggered live**; **DLQ replay is not tried live**; **`3,000 req/s` is not tested**.

## Tests & Chaos Checks

```bash
pnpm typecheck
pnpm lint
pnpm build
pnpm test              # unit tests (14 files)
pnpm test:integration  # Testcontainers: Postgres 18, Redis 8, Redpanda (includes chaos & recovery tests)
```

Live Compose chaos script (restarts `inventory` consumers, `checkout` outbox relay, and `redpanda`, then checks DB invariants):

```bash
COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./chaos/run-chaos.sh
```

Local-only consumer kill chaos script (`SIGKILL`s `checkout`, `inventory-1`, and `inventory-2` mid-flow; saved local run in [chaos/kill-consumer-output.txt](chaos/kill-consumer-output.txt) ended with **all 20 orders `REFUNDED`**, `max_refunded_history_per_order=1`, `max_order_refunded_outbox_per_order=1`, `max_payment_mock_refunds_per_order=1`, `oversell_violations_total=0`):

```bash
./chaos/kill-consumer.sh
```

Containerized DLQ inspection / replay tool on the Compose network (inspect verified; **DLQ replay not tried live**):

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile tools run --rm dlq list
```

Incident drill script for Ops Copilot:

```bash
COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./scripts/inject-incident.sh payment-outage 90
COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./scripts/inject-incident.sh slow-inventory 45
```

See [chaos/README.md](chaos/README.md) for automated Testcontainers chaos scenarios (`services/checkout/tests/integration/chaos.test.ts`).

## Load Testing with k6

Scripts in [load/](load/) count `409` (sold out) and `429` (by cause) separately from unexpected errors (broken down by `503`, `502`, `504`, `500`, `404`, `net/timeout(0)`, `other`):

- `load/smoke.js`, `load/browse.js`, `load/hot-product.js`, `load/full-checkout.js`, `load/spike.js`
- Install k6 on Windows: `winget install k6 --source winget` (or `choco install k6`).

Check oversell count on the server after any run:

```bash
cd ~/blinkut-flash-sale
docker compose -f docker-compose.yml -f docker-compose.prod.yml exec -T inventory-1 node -e \
  "fetch('http://127.0.0.1:3001/internal/audit',{headers:{'x-service-token':process.env.INTERNAL_SERVICE_TOKEN}}).then(async r=>console.log(JSON.stringify(await r.json(),null,2)))"
```

Expected: `"oversell_violations_total": 0` and `"violations": []`.

## Measured Results (Honest Status)

> **Note:** All saved load test numbers and local throughput measurements below were collected **before** the stuck-order recovery change (`27b4b08`). Recovery is integration-tested and deployed, but has not been triggered live.

- **CI (`ubuntu-latest`, ephemeral Testcontainers / Compose — NOT live Sydney VM numbers):**
  - 50,000 stock events (60% across 20 hot keys): `2,499 eps`, `p50=0.02s`, `p95=0.035s`, `max=0.111s` (run `51563545946`).
  - 2,000 checkouts → `CONFIRMED`: `12,710ms` (`157 ops/s`), `retries_503=0` on `ubuntu-latest` (`51563545946`).
  - Ops Copilot live CI drills (`51581869674`): `no-incident` (`none`, `high`), `payment-outage` (`payment_outage`, `high`), `slow-inventory` (`slow_inventory`, `high`).
- **Live AWS Sydney VM (`m7i-flex.large`, 2 vCPU, 8 GB RAM) — India → Sydney (~`287–290 ms` RTT, 10% mock payment failure rate during these runs; live server now uses 2%):**
  - `smoke.js`: `8` reqs, `1.1 req/s`, overall `p50=295.3 ms`, `p95=474.7 ms`, `max=539.2 ms`, `0` errors — **PASS** (`< 2000 ms`).
  - `browse.js`: `10641` reqs, `265.3 req/s`, browse `p50=287.3 ms`, `p95=361.9 ms`, `max=996.7 ms`, `0` errors — **FAIL** (`>= 300 ms`).
  - `hot-product.js` (stock `500`, users `1000`): `7273` reqs, `220.4 req/s`, reserve `p50=290.0 ms`, `p95=1900.6 ms`, `max=2630.9 ms`, `200=500`, `409=6772`, `0` errors — **FAIL** (`>= 300 ms`).
  - `full-checkout.js` (`100` orders, VUs `20`): `480` reqs, `17.6 req/s`, reserve `p95=399.5 ms`, checkout `p95=547.9 ms`, terminal `p95=6068.1 ms`, `CONFIRMED=89`, `CANCELLED=11`, `0` errors — **FAIL** (`>= 300 ms`).
- **Live AWS Sydney VM — Same-region k6 (second Sydney EC2 instance, all 8 raw files committed unchanged in [load/results/](load/results/)):**
  - *Before browse fix (`5780441`):*
    - `sydney-browse-500.txt`: `17644` reqs, `441.1 req/s`, `p50=20.8 ms`, `p95=277.9 ms`, `max=1878.2 ms`, `0` errors — **PASS**.
    - `sydney-browse-1000.txt`: `21511` reqs, `537.8 req/s`, `p50=509.5 ms`, `p95=1013.6 ms`, `max=15584.8 ms`, `108` errors (`0.50%`), `429=0`, hit `400` maxVUs — **FAIL**.
    - `sydney-hot-500.txt`: `17321` reqs, `432.9 req/s`, reserve `p50=1.5 ms`, `p95=338.8 ms`, `200=500`, `409=16820`, `0` errors — **FAIL** (`>= 300 ms`).
    - `sydney-hot-1000.txt`: `33345` reqs, `825.2 req/s`, reserve `p50=7.4 ms`, `p95=275.8 ms`, `200=500`, `409=32844`, `0` errors — **PASS** (`< 300 ms`, hit `600` maxVUs).
  - *After browse fix (`5780441` deployed live):*
    - `sydney-browse-1000-after.txt`: `35178` reqs, `879.4 req/s`, `p50=16.0 ms`, `p95=264.8 ms`, `max=1211.8 ms`, `0` errors (`0.00%`), `429=0` — **PASS** (`< 300 ms`).
    - `sydney-browse-2000.txt`: `38409` reqs, `960.2 req/s`, `p50=883.9 ms`, `p95=1487.2 ms`, `max=2407.7 ms`, `0` errors (`0.00%`), `429=0`, hit `1000` maxVUs — **FAIL** (`>= 300 ms`).
    - `sydney-hot-1000-after.txt`: `32885` reqs, `818.4 req/s`, reserve `p50=6.4 ms`, **`p95=1329.4 ms`**, `max=4758.4 ms`, `200=500`, `409=31625`, `429=759` (`waiting_room: 759`), `0` errors, hit `1000` maxVUs — **FAIL** (`>= 300 ms`, worse than pre-fix `275.8 ms`).
    - `sydney-hot-1000-rerun.txt`: `33239` reqs, `821.4 req/s`, reserve `p50=6.2 ms`, **`p95=518.0 ms`**, `max=3210.1 ms`, `200=500`, `409=32738`, `429=0`, `0` errors, hit `600` maxVUs — **FAIL** (`>= 300 ms`, still worse than pre-fix `275.8 ms`).
  - **Oversell audit & untested target:** Server oversell audit after the `1,000/s` runs was **`0`**. **`3,000 req/s` was not tested.**
- **Local browse optimization benchmark (1 gateway + 1 catalog, Redis 8, Postgres 18, `logLevel: silent`, 64 conc, 8 s — NOT live VM):** `uniform_500_stores` improved from `1,337.9 req/s` (`p95=92.54 ms`, `21.05` Redis calls/req) to `2,355.6 req/s` (`p95=46.25 ms`, `1.00` call/req) with catalog-only raw JSON cache, and `6,384.8–6,947.0 req/s` (`p95=23.36–26.40 ms`) with the `1 s` gateway micro-cache; `hot_1_store` improved from `1,806.2 req/s` (`p95=48.86 ms`) to `9,146.6–9,794.2 req/s` (`p95=9.62–11.13 ms`, `8` Redis `GET`s total).
- **Full raw outputs & table:** [load/results/README.md](load/results/README.md).

## AI Usage Log

| Tool | Role | Notes |
|---|---|---|
| **Antigravity** | Code, tests, configs, and documentation | Implemented services, migrations, Redis Lua scripts, Docker/CI/observability configs, unit/integration/chaos tests, k6 scripts, `ARCHITECTURE.md`, `docs/WALKTHROUGH.md`, and `README.md`. On `2026-12-27`, implemented the review fixes (`76a5df8` waiting-room ghost pruning, `1d6dc4a` consumer exit-on-fatal in production, `d9d2fbf`/`b7e0645` Ops Copilot checkout errors/ranking/DLQ window/AM-PM parsing, `0646f0a` containerized DLQ CLI, `a609b54` Caddy `/health/live` & login docs), merged PR #1 (`27b4b08`: stuck `PAID`/`REFUND_PENDING` order recovery + `chaos/kill-consumer.sh`) via the GitHub plugin after CI passed, and audited docs against code. All claimed test/CI results were actually executed. |
| **Claude** | Planning, report review, and deployment guidance | Helped plan phases and spec overrides, review load/incident/CI reports, run the `2026-12-27` code review and specify fixes (waiting-room ghosts, consumer crash exit, Copilot fixes, containerized DLQ CLI, stuck `PAID`/`REFUND_PENDING` recovery), catch edge cases (lock order, epoch isolation, webhook void/refund, cache recovery), and guide AWS/Caddy deployment steps. |
| **Project owner (human)** | Architecture decisions, AWS deployment, live testing, and approvals | Provisioned AWS Sydney EC2 + Caddy TLS, managed untracked `.env` secrets, executed live k6 runs and incident drills, verified Ops Copilot and restock bonus live, installed the GitHub plugin for PR #1, deployed `27b4b08`, and approved every phase. |
