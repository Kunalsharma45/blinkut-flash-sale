# blinkut-flash-sale

Festival flash-sale core for **Blinkut**: zero-oversell inventory (PostgreSQL authority), transactional outbox + Redpanda, idempotent consumers, saga checkout (Phase 3), CQRS catalog read model (Phase 4), spike protection & observability (Phase 5).

## Live Deployment

- **Live API:** https://blinkut-kunal.duckdns.org
- **API Docs (OpenAPI 3.1):** https://blinkut-kunal.duckdns.org/docs
- **Health Check:** https://blinkut-kunal.duckdns.org/health/ready
- **Repository:** https://github.com/Kunalsharma45/blinkut-flash-sale
- **Submission Details:** [docs/SUBMISSION.md](docs/SUBMISSION.md)

## One-Command Start (from a clean clone)

Requires Docker (running) and Node.js `24.x`:

```bash
node scripts/start.mjs
```

This creates `.env` from `.env.example` if missing, builds and starts Postgres 18, Redis 8, Redpanda v26.3.2, runs one-shot topic init + isolated per-service DB migrations, starts 2 `inventory` replicas and 2 `gateway` replicas, and waits until every service is healthy (avoiding Compose v5's `--wait` error on `restart: "no"` one-shot services).

- Gateway 1: `http://localhost:3000`
- Gateway 2: `http://localhost:3002`
- Stop stack: `docker compose down` (add `-v` to wipe volumes)

## Seed Data

Creates 500 dark stores (`store-001`..`store-500`), 20 hot products (`prod-01`..`prod-20`), and **50,000 total units** (5 units per store-product pair), idempotently:

```bash
pnpm install
pnpm seed
```

Pass `-- --reset` to reset stock with incremented `version` and `epoch`.

With the production overlay (no host port required on Postgres):

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile tools run --rm seed
```

## Tests & Checks

```bash
pnpm typecheck
pnpm lint
pnpm build
pnpm test              # unit tests
pnpm test:integration  # Testcontainers (real Postgres 18, Redis 8, Redpanda)
```

To run Test 1 twenty times consecutively against the live Compose stack (requires `ENABLE_EVAL=true` in `.env` when starting the stack):

```bash
pnpm test:1:20x
```

## Current Phase Status

- **Phase 0 & 1:** Monorepo, `@blinkut/shared` (logger, correlation ID, event envelope, advisory-locked outbox relay, idempotent consumer with `onDuplicate` cache-repair hook, JWT/service-token auth, migrations, Redis versioned sold-out Lua scripts), Compose, CI.
- **Phase 2:** `inventory` (2 replicas, strict reservation-first lock order, epoch isolation, versioned sold-out sentinel, TTL sweeper, invariant auditor, `/api/eval/setup`), minimal `gateway` (2 replicas, JWT auth, raw-body proxy, `correlation_id`, round-robin, bounded upstream queue), 50,000-unit seed script.
  - Note: `POST /api/eval/setup` cannot wait for the `catalog` read model until `catalog` is built in Phase 4.
- **Phase 3:** `checkout` (deterministic `uuidv5` order IDs, idempotent checkout with non-poisoned `503` + circuit breaker, single-file raw-byte HMAC webhook adapter, 60s timeout sweeper emitting `payment.void.requested`, saga event consumers), `payment-mock` (idempotent charges/`VOIDED` tombstones & refunds, durable `pending_webhooks`, `payment.events` outbox, private admin config with `autoWebhooksEnabled` default `ON`), `notification`, `inventory` command consumer, Tests 3–6 (incl. `6e–6g`), `docker-compose.prod.yml` (`ports: !override`, containerized `seed`), crash recovery matrix in `docs/DECISIONS.md`.
- **Phase 4:** `catalog` (2 replicas, CQRS read model, Redis version-guarded cache with single-flight/SWR/jitter/DB fallback, Fix #2 duplicate cache repair, `read_model_lag_seconds`), `eval/setup` synchronous wait for `catalog`, `seed` emitting 10,000 `stock.seeded` events, DLQ CLI (`pnpm dlq list|replay`), catalog offset-0 replay CLI (`pnpm replay:catalog`, Fix #3 clearing `processed_events`), 16 event JSON Schemas in `docs/events/` (incl. `payment.void.requested`), OpenAPI 3.1 in `docs/openapi.yaml` served at `/docs`, Tests 7–10.
- **Phase 5:** Spike protection in `gateway` (auth → sold-out `409` → Redis token bucket per user + high per-IP → FIFO waiting room per `store_id+product_id` above capacity), Prometheus + Loki + Grafana Alloy + provisioned dashboards, `services/ops-copilot` (6 read-only MCP tools + Basic-Auth chat UI in `Asia/Kolkata`, works with or without an LLM key), `scripts/inject-incident.sh`, memory limits & log retention sized for 8 GB RAM / 30 GB disk.

## Incident Drill (Ops Copilot Demo)

```bash
# Default local Compose
./scripts/inject-incident.sh payment-outage 45
./scripts/inject-incident.sh slow-inventory 45

# Production overlay
COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./scripts/inject-incident.sh payment-outage 45
```

Prints exact `Asia/Kolkata` and UTC timestamps and restores settings automatically on exit. Then ask the Ops Copilot (`http://localhost:3008` locally, or `https://<host>/ops/` in prod): `"why did checkout errors spike at <HH:MM>?"`.
