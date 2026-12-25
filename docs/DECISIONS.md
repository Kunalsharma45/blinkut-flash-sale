# Blinkut Design Decisions

Plain-English record of key design choices and approved spec overrides, so every decision can be defended clearly.
These approved overrides take precedence over anything that conflicts in `docs/SPEC.md`.

---

## Approved Overrides & Contract Decisions (2026-12-23)

### Naming
- The project name is **Blinkut** (even though the local workspace folder is `d:\Blinket`).

### Public Repository
- A **public GitHub repository** is mandatory (required by the brief to be created after unlock).

### Public API Contract Decisions
1. **HTTP `200` on mutating endpoints:** `POST /api/cart/reserve`, `POST /api/checkout`, and `POST /api/eval/setup` all return HTTP `200` on success (not `201` or `202`).
2. **Auth boundaries:** `GET /api/stores/:storeId/products` is **public** (no JWT required). `POST /api/cart/reserve`, `POST /api/checkout`, and `GET /api/orders/:id` require `Authorization: Bearer <JWT>`. `POST /api/payments/webhook` authenticates via HMAC-SHA256 `X-Signature` over exact raw request bytes.
3. **Products response shape:** `GET /api/stores/:storeId/products` returns:
   ```json
   {
     "store_id": "string",
     "products": [
       {
         "product_id": "string",
         "name": "string",
         "price_cents": 0,
         "available": 0,
         "sold_out": false,
         "version": 0,
         "updated_at": "ISO-8601 timestamp"
       }
     ]
   }
   ```
4. **Eval setup endpoint:** `POST /api/eval/setup` remains unauthenticated when `ENABLE_EVAL=true`, protected by configurable upper bounds (`EVAL_MAX_STOCK` and `EVAL_MAX_USERS`) so it cannot be abused to allocate unbounded stock or JWT batches.
5. **Payment refund completion event:** Add a dedicated **`payment.events`** topic for `payment.refunded`, published through `payment-mock`'s own outbox table (no hidden internal HTTP callback bypassing the event log).
6. **Automatic webhook toggle:** `payment-mock` exposes an admin-only runtime toggle for automatic webhook delivery, **default `ON`**, so graders that send their own webhooks can disable mock auto-webhooks cleanly without races.

### Concurrency, Consistency & Phasing Fixes
1. **Strict lock order (Reservation first, then Stock):** `confirm`, `release`, and `expiry` always lock the **`reservations` row first**, then lock the **`stock` row**, keeping **one reservation (or one `store_id` + `product_id` pair) per transaction**. Why: the TTL sweeper discovers expiring rows using `FOR UPDATE SKIP LOCKED` on `reservations`. Locking `stock` first on confirm/release while the sweeper locks `reservations` first creates a classic AB-BA deadlock cycle. Phase 2 must include a load test running concurrent confirm and expiry together.
2. **Catalog cache recovery on redelivered events:** When a Kafka event's `event_id` is already present in `catalog`'s `processed_events`, the consumer skips re-applying the DB write **but still runs the version-guarded Redis cache write** before committing the Kafka offset. Why: if `catalog` crashed after committing the Postgres transaction and before updating Redis (or committing the offset), redelivery repairs the stale cache instead of silently leaving Redis behind forever.
3. **Replay clears `processed_events`:** The catalog replay-from-offset-0 script truncates/clears `catalog`'s `processed_events` together with the read model table; otherwise every replayed event would be skipped as already processed.
4. **Versioned "not sold out" sentinel on release:** On stock release, do **not** simply `DEL` the Redis sold-out flag. Write an explicit `"not sold out"` value tagged with the new `stock.version` via a Lua script that only accepts updates with `incoming.version >= stored.version`. Why: deleting the key removes version memory, letting a delayed write from an older `available = 0` reserve resurrect the sold-out flag and trigger false `409`s.
5. **Epoch isolation:** `stock` and `reservations` track an integer `epoch` (incremented on `eval/setup` reset alongside strictly monotonic `stock.version`). `confirm` and `release` verify `reservation.epoch = stock.epoch` and **never** sell or return stock belonging to an older epoch. Historical confirmed rows stay intact for auditability while the invariant auditor checks the active epoch.
6. **Minimal gateway in Phase 2:** Build the minimal `gateway` (routing, JWT auth, raw-body proxy for webhooks, `correlation_id` propagation) in **Phase 2**. Rate limits and waiting room stay in **Phase 5**.
7. **Earlier live deployment:** Perform a basic live deployment right after **Phase 3** (not first in Phase 6), so networking, HTTPS, secrets, and webhook reachability are proven early. Phase 6 hardens, load-tests from a separate machine, profiles, and runs chaos drills.
8. **Scale seed script:** Add a seed script creating **500 dark stores**, **20 hot products**, and **50,000 units total**.

---

## Phase 1 Foundation Decisions

### Runtime & Core Library Choices (pinned versions, verified against npm registry)
- **Node.js `24.x` LTS (`node:24.24.0-slim` in Docker / `.node-version` / CI; local `v24.21.0`):** Node 24 is in Maintenance LTS through April 30, 2028. `.node-version`, `Dockerfile`, and CI are pinned to `24.24.0` as the single source of truth. Node 26 is Active LTS if we upgrade later.
- **TypeScript `5.9.3` (strict mode):** Held on 5.9.x rather than 7.x because `typescript-eslint@8.77.0` currently requires `typescript >=4.8.4 <6.1.0`.
- **pnpm `12.30.1`:** Strict workspace isolation with pinned lockfile (`pnpm-lock.yaml`).
- **Fastify `5.12.10`:** Low overhead, native pino integration, clean schema/plugin lifecycle.
- **`@platformatic/kafka@2.24.0` instead of `kafkajs` or `@confluentinc/kafka-javascript`:**
  - `kafkajs` is unmaintained.
  - `@confluentinc/kafka-javascript` wraps native C++ `librdkafka`, which adds cross-platform binary/Alpine build friction.
  - `@platformatic/kafka` is pure TypeScript/JS, actively maintained, supports manual per-message `message.commit()` when `autocommit: false`, and speaks the standard Kafka protocol to Redpanda.
- **PostgreSQL `18.7-alpine`:** Single instance with **five isolated databases and database users** (`inventory`, `checkout`, `catalog`, `payment_mock`, `notification`). Public schema privileges are revoked so no service user can connect to or read another service's database. Note: Postgres 18 official Docker image mounts `/var/lib/postgresql` (not `/var/lib/postgresql/data`).
- **Redis `8.12.2-trixie` + `ioredis@6.2.0`:** Configured with explicit `protocol: 2` or default v6 legacy reply mapping (we use `protocol: 2` for deterministic wire compatibility across tooling; Redis only ever accelerates rejects/caches, never grants stock).
- **Redpanda `v26.1.22` (or `v26.3.2` pinned in Compose):** Single lightweight Kafka-API broker with per-key ordering (`store_id:product_id`), 3 partitions per topic, and **unlimited retention (`retention.ms=-1`) on `inventory.events`** so catalog replay from offset 0 always works.
- **`zod@4.6.7`:** Runtime validation for environment variables, event envelopes, and request schemas using Zod v4 APIs (`z.uuid()`, `z.iso.datetime()`).
- **`jose@6.3.1`:** Standards-based HS256 JWT signing/verification with zero native dependencies.

### Outbox Relay Design
- One `outbox` table per emitting service with a `topic` column and `BIGSERIAL id`.
- Exactly **one active relay per service** via `pg_try_advisory_lock` held on a **dedicated persistent Postgres connection** (never returned to the query pool). If that connection drops or emits an error, the relay halts publication immediately until it re-acquires the lock.
- Polls `WHERE published_at IS NULL ORDER BY id ASC LIMIT $batch` — **never** a last-ID watermark, because transactions can obtain sequence IDs before committing out of order.
- Events are inserted inside the same transaction as the state change (after locking the target row), and published to Redpanda with key `store_id:product_id`.

### Idempotent Consumer Design
- Uses `autocommit: false` and calls `message.commit()` **only after** the database transaction commits (and any post-commit cache hook finishes).
- Checks and inserts `event_id` into `processed_events` in the **same transaction** as the handler's state change.
- Exposes an `onDuplicate` hook invoked when `event_id` already exists in `processed_events`, specifically to satisfy Fix #2 (Catalog re-applies the version-guarded Redis write before committing the offset).
- Retries transient handler failures with exponential backoff + jitter; after max attempts, publishes the raw payload + failure headers to `<topic>.dlq` and then commits the source offset so a poison message cannot stall the partition forever.

### Correlation ID Propagation
- Every HTTP request gets or keeps a validated `x-correlation-id` header stored in Node `AsyncLocalStorage`, automatically attached to pino JSON logs (`correlation_id`, `service`, `route`, `status`, `duration_ms`), outbound HTTP calls, outbox rows, and Kafka event envelopes.
- Secrets (`authorization`, `x-service-token`, `x-signature`, `cookie`, tokens, passwords) are redacted at the pino logger level.

## Phase 2 Inventory & Minimal Gateway Decisions

### `eval/setup` Read-Model Wait Deferred to Phase 4
- `POST /api/eval/setup` currently resets stock (monotonic `version` and `epoch`), expires old active reservations, inserts `stock.seeded` into `outbox`, updates Redis sold-out state, clears the waiting-room key, and returns JWTs — **it does NOT wait for `catalog`'s read model yet**, because `catalog` is built in Phase 4. The synchronous wait (checking `catalog` via internal HTTP endpoint, never reading catalog's DB) will be added in Phase 4.

### Lock Ordering Across All Inventory Paths
- `confirm`, `release`, `begin-payment`, `expiry sweeper` (`FOR UPDATE SKIP LOCKED`), `eval/setup`, and `seed --reset` ALL lock `reservations` rows first (in deterministic `id` order when multiple) and `stock` second. `reserve` locks `stock` and inserts a brand-new `reservations` row. This eliminates the AB-BA deadlock cycle verified by Test 2b (`deadlocks_total = 0`).

### Minimal Gateway & Replica Load Balancing
- Explicit `inventory-1` and `inventory-2` services sit behind `gateway-1` and `gateway-2`, with round-robin routing over `INVENTORY_URLS` so Node's HTTP keep-alive pool distributes load across both replicas instead of pinning to one IP.
- Gateway uses bounded persistent keep-alive `http.Agent` / `https.Agent` pools (`maxSockets: 128` per upstream origin) so 1,000-request client bursts never slam `inventory` with 500 cold TCP handshakes (which previously triggered 535 HTTP `503`s in Test 1).
- Gateway parses request bodies as raw `Buffer`s so `/api/payments/webhook` forwards exact bytes untouched for HMAC verification in Phase 3, and strips client-supplied internal headers (`x-user-id`, `x-user-role`, `x-service-token`).
- Both `gateway` and `inventory` listen with `backlog: 4096` (up from Node's default `511`), after Test 1 immediately reproduced `ECONNREFUSED` under a 1,000-request burst on Windows loopback.

### Hot-Row Lock-Convoy Stall (`EvalPlanQual`) — Cause and Fix
- **Symptom:** During Run `15/20` of the 500-concurrent no-retry burst (after pool warmup + DB slot queue were added, before the per-key serializer), requests stalled and returned `429` (`ok=100 409=27 429=373`, `shed_causes={"pool_connect_timeout":370,"statement_timeout":3}`).
- **Evidence from Postgres logs (no checkpoint near the timestamp):**
  ```text
  2026-12-23 12:11:49.306 UTC [1323] ERROR:  canceling statement due to statement timeout
  2026-12-23 12:11:49.306 UTC [1323] CONTEXT:  while rechecking updated tuple (8,59) in relation "stock"
  ```
- **Cause:** With `DB_POOL_MAX=20` across 2 `inventory` replicas (minus 2 headroom connections each = **36** concurrent backends), all 36 backends ran `UPDATE stock` on the **exact same single `(store_id, product_id)` row** simultaneously. Postgres serialized them on that row lock and re-evaluated each tuple (`EvalPlanQual`), creating a 36-way lock convoy until 3 backends exceeded `statement_timeout=5s` and the remaining 370 queued callers hit `pool_connect_timeout=2s`.
- **Fix:** Added a bounded **per-`(store_id, product_id)` FIFO serializer** inside each `inventory` replica (1 active DB transaction per hot key per replica; 2 updaters total across 2 replicas; other products keep using the remaining pool connections in parallel). Crucially, the Redis `sold_out` flag is written **after releasing the DB connection** (Rule 5) and **before releasing the per-key turn**, so queued sold-out waiters wake up, read Redis `sold_out`, and return `409` in microseconds without touching Postgres.
- **Measured result:** 500-concurrent no-retry burst went from 19/20 (Run 15 stall) to **20/20** with `ok=100`, `409=400`, `429=0`, `err=0`.

### Gateway Upstream Queue Bounding
- Node's `http.Agent` (`maxSockets: 128`) maintains an **unbounded** internal `requests` queue once sockets are busy. Placed an explicit bounded per-origin semaphore + total in-flight cap (`GATEWAY_MAX_INFLIGHT_UPSTREAM=600` per replica, `GATEWAY_UPSTREAM_QUEUE_TIMEOUT_MS=5000`) directly in front of `http.Agent` so overflow or queue wait timeout returns `429` with `Retry-After: 1` while a 500-request burst still gets zero `429`s (including during a Postgres background checkpoint).
- `perKeyQueue` wait timeout is `5000ms` (matching `statement_timeout`, tagged distinctly as `per_key_queue_timeout`), while `DB_CONNECT_TIMEOUT_MS` and `DB_LOCK_TIMEOUT_MS` remain `2000ms`. (During testing with `2000ms` queue timeouts, a concurrent Postgres checkpoint slowed 71 commits past 2s total, shedding `pool_connect_timeout: 248` and `gateway` queue timeout `181` on Run 16/20.)
- **Retry-After compliance prevents retry storms:** In `inventory.test.ts` Test 1 (1,000 truly concurrent requests hitting a single gateway with `maxTotalInFlight=600`), the test client previously multiplied `Retry-After: 1` by `50ms` instead of `1000ms`, hammering the gateway event loop with ~10,000 HS256 JWT verifications and burning all 31 retries before the first 600 drained (with zero sheds on `inventory-1`/`inventory-2`). Honoring `Retry-After` with small jitter dropped Test 1 to ~3s with 100/900/0.

### Phase 2 Shedding Summary (Measured)
- Baseline (`MAX_CONCURRENT_RESERVES=200`, `DB_POOL_MAX=20`, cold pool, no per-key serializer):
  - 500-concurrent no-retry burst (`client_peak=500`): shed `40` (`pool_connect_timeout`), `47` (`concurrency_gate`), and `53` (`concurrency_gate`). Zero `lock_timeout`, `statement_timeout`, or `deadlock`.
  - 1,000-concurrent Test 1 (`client_peak=1000`): `0`, `499`, and `538` `concurrency_gate` 429 retries.
- Also fixed `docker-compose.yml` Postgres healthcheck to `pg_isready -h 127.0.0.1` so `migrate` never starts against Postgres's temporary initdb Unix socket right before fast shutdown.

### Clean-Clone Start Script
- Docker Compose v5.5.1 `--wait` returns exit code `1` when one-shot `restart: "no"` services (`migrate`, `redpanda-init`) exit `0` during the wait loop. `scripts/start.mjs` (`node scripts/start.mjs` / `pnpm up`) copies `.env.example` to `.env` if absent, runs `docker compose up -d --build`, and waits cleanly until one-shot jobs exit `0` and all running services report `healthy`.

### Secrets Hygiene
- `.env` is gitignored. `.env.example` contains only local-development placeholder values (`replace-with-...`), never the live deployment webhook secret (that stays strictly in untracked `.env` / deployment secrets).

---

## Phase 3 Checkout Saga, Payment Mock & Notification Decisions

### Deterministic Order ID & Non-Poisoned Idempotency
- `checkout` derives `order_id = uuidv5(reservation_id, ORDER_ID_NAMESPACE)`. Concurrent duplicate checkouts with the same `reservation_id` always compute the same `order_id`, making `inventory`'s `POST /internal/reservations/:id/begin-payment` naturally idempotent.
- `begin-payment` is called **outside** any database transaction (Rule 5) with a `1s` timeout and a `CircuitBreaker` (opens for `5s` after `5` consecutive transport/timeout/5xx/429 failures; half-open single probe). Domain `4xx` responses never trip the breaker.
- If `inventory` is unreachable or the circuit is open, `checkout` answers `503` with `Retry-After: 2` **without** inserting into `orders` or `idempotency_keys`, so the client can safely retry with the exact same `Idempotency-Key`.
- Final uniqueness is enforced in PostgreSQL by `PRIMARY KEY (user_id, key)` on `idempotency_keys` and `UNIQUE (reservation_id)` on `orders`. On `23505` unique conflict, the failed transaction rolls back cleanly (zero orphan outbox events) and the handler re-reads `idempotency_keys` / `orders` to return `200` replay, `422` body mismatch, `403` wrong user, or `409` reused reservation.
- **Pre-check TOCTOU fix (caught by Test 3):** If `lookupReservationOrderConflict` sees an existing order row after `lookupIdempotency` returned `null`, it re-checks `lookupIdempotency` before returning `409` (because `orders` and `idempotency_keys` commit atomically, a concurrent identical checkout that committed between the two reads replays `200`).

### Single Webhook Adapter & Raw-Byte HMAC
- All webhook signature verification and payload parsing live in one module: `services/checkout/src/webhookAdapter.ts`.
- Both `gateway` and `checkout` parse incoming webhook payloads as raw `Buffer`s (`parseAs: 'buffer'`) so JSON whitespace or key order is never altered before HMAC-SHA256 verification (`t=<unix>,v1=<hex>` over `<t>.<raw body>`).
- Comparison uses `crypto.timingSafeEqual` on equal-length decoded hex buffers, and timestamps more than `300s` off are rejected with `401`.
- Canonical webhook payload is `{"event_id","type":"payment.succeeded|payment.failed","order_id","payment_id","created_at"}`; the adapter also tolerates alternate provider fields (`status` and nested `data.order_id`, `data.payment_id`, `data.event_id`, `data.status`).
- Every webhook logs and emits downstream events reusing the order's original `correlation_id` (not a brand-new random ID).

### `payment-mock` Outbox & Admin Toggle
- `payment-mock` keeps its own isolated DB (`charges`, `refunds`, `outbox`, `processed_events`), enforces idempotency with `order_id PRIMARY KEY` on both `charges` and `refunds`, and publishes `payment.refunded` to **`payment.events`** through its own `OutboxRelay`.
- **Payment-mock durable webhooks & void/refund on timeout:**
  - `pending_webhooks` is inserted in the **same DB transaction** as `charges` (no dual write, no in-memory `setTimeout` loss on restart). A polling worker leases each due row (`FOR UPDATE SKIP LOCKED`, 10s lease), calls `fetch` **outside** the DB tx with a freshly computed HMAC timestamp (so retries after restarts never go stale), and updates status to `DELIVERED` or backs off up to `max_attempts`.
  - On 60s timeout cancel, `checkout` emits **`payment.void.requested`** to `payment.commands` in the same DB tx as `CANCELLED` and `inventory.release.requested`. `payment-mock` atomically inserts a `VOIDED` tombstone into `charges (order_id PK)` (`ON CONFLICT DO NOTHING`):
    - If not charged yet, the tombstone refuses any delayed `payment.requested` later (no charge, no webhook).
    - If already charged (`SUCCEEDED`), `payment-mock` inserts a single row in `refunds (order_id PK)` and emits `payment.refunded` via its outbox (`payment.events`).
  - `checkout`'s `payment.refunded` consumer accepts transitions from **`REFUND_PENDING` or `CANCELLED`** to `REFUNDED`. Even if a late `payment.succeeded` webhook also arrives, `refunds (order_id PK)` and conditional status checks guarantee exactly **one** refund.
- Admin runtime config (`GET /admin/config`, `PUT /admin/config`) is service-token protected on the private Docker network only (no published host port in Compose). `autoWebhooksEnabled` defaults to **`true`** (`ON`) so end-to-end flows work out of the box, while evaluators sending their own signed webhooks can turn it `false`.

### Saga Crash Recovery Matrix

| # | Crash / Failure Point | State Committed | What Recovers It | Invariant Preserved |
|---|---|---|---|---|
| 1 | `checkout` crashes **before** calling `inventory` `begin-payment` | None (`orders` & `idempotency_keys` empty; reservation still `HELD`) | Client retries `POST /api/checkout` with same `Idempotency-Key`; if client abandons, `inventory` TTL sweeper expires `HELD` after 120s | Zero oversell; no orphan order or charge |
| 2 | `checkout` crashes **after** `begin-payment` succeeds (`PAYMENT_PENDING`), **before** committing `orders` tx | Reservation is `PAYMENT_PENDING` (180s safety deadline); no order row | On client retry with same key, `order_id = uuidv5(reservation_id)` matches and `begin-payment` returns `200` idempotently. If client never retries, `inventory` safety sweeper expires the reservation after 180s and returns stock | Zero stuck stock; idempotent recovery |
| 3 | `inventory` crashes/unreachable during `begin-payment` | No order or `idempotency_keys` row written | `checkout` returns `503` + `Retry-After: 2` (circuit breaker opens after 5 consecutive failures). Client retries cleanly without poisoned key | No partial state; fast failure |
| 4 | `checkout` crashes **after** committing `orders` (`PENDING_PAYMENT`) + `outbox`, **before** returning HTTP `200` | Order, `order_history`, `idempotency_keys`, `order.created`, and `payment.requested` committed atomically | Client retries with same `Idempotency-Key` and receives exact stored `200` replay; `OutboxRelay` delivers `payment.requested` independently | Single order; single charge |
| 5 | `checkout` `OutboxRelay` crashes **after** publishing to Redpanda, **before** setting `published_at` | Message is in Redpanda; `outbox.published_at` still `NULL` | Restarted relay (or standby replica acquiring advisory lock) republishes; downstream `IdempotentConsumer` deduplicates via `processed_events` (`ON CONFLICT DO NOTHING`) | At-least-once delivery with exactly-once effect |
| 6 | Redpanda broker is temporarily down when `checkout` or `inventory` commits | DB state + `outbox` row committed safely in Postgres | `OutboxRelay` retries with exponential backoff; events flow as soon as broker returns. If delay exceeds 180s and reservation expires, late confirm emits `inventory.confirm_rejected` → refund | Zero dual writes; zero oversell |
| 7 | `payment-mock` crashes **after** committing `charges` + `pending_webhooks`, **before** sending webhook (or webhook dropped by network) | Charge (`order_id PK`) and durable `pending_webhooks` row committed atomically | On restart, webhook worker wakes, leases `PENDING` rows (`FOR UPDATE SKIP LOCKED`), re-signs with a fresh timestamp, and delivers. If dropped/delayed past 60s, `checkout`'s timeout sweeper cancels the order and emits `payment.void.requested`: `payment-mock` refunds once if already `SUCCEEDED` (moving order `CANCELLED → REFUNDED`), or tombstones `VOIDED` so a late `payment.requested` refuses to charge. A late `payment.succeeded` cannot create a second refund (`refunds PK`) | Stock released; lost-webhook charges always refunded exactly once |
| 8 | `gateway` crashes while proxying webhook (or `checkout` crashes **after** committing `PAID` + `outbox`, **before** returning `200`) | Either uncommitted (no `processed_webhooks` row) or committed (`PAID`, `processed_webhooks`, `inventory.confirm.requested` in outbox) | Payment provider / `payment-mock` retries webhook with backoff. If uncommitted, processed cleanly; if committed, `processed_webhooks` deduplicates and returns `200` | Single `PAID` transition; single confirm |
| 9 | `inventory` crashes **after** committing `CONFIRMED` + `stock.confirmed` outbox, **before** Kafka offset commit | Reservation `CONFIRMED`, `stock.sold` incremented, `processed_events` committed, `stock.confirmed` in outbox | Redelivered `inventory.confirm.requested` hits `processed_events` (and even direct call sees `CONFIRMED` idempotently). `OutboxRelay` delivers `stock.confirmed` to `checkout` | Stock sold exactly once |
| 10 | `inventory` reservation already expired/released (or reset to newer `epoch`) before `inventory.confirm.requested` arrives | `reservations.status` is `EXPIRED`/`RELEASED` or `reservation.epoch < stock.epoch` | `confirmReservationTx` refuses to touch stock and emits `inventory.confirm_rejected`; `checkout` moves `PAID → REFUND_PENDING`, emits `refund.requested` → `REFUNDED` | Zero oversell across epochs or outages |
| 11 | `payment-mock` crashes **after** committing `refunds` + `payment.refunded` outbox, **before** offset commit | Refund recorded (`order_id PK`), `payment.refunded` in `payment-mock` outbox | Redelivered `refund.requested` skipped via `processed_events` / `refunds PK`; `payment-mock` `OutboxRelay` publishes `payment.refunded` to `payment.events` | Single refund; order reaches `REFUNDED` |
| 12 | `checkout` crashes **after** consuming `stock.confirmed` / `inventory.confirm_rejected` / `payment.refunded` and committing DB, **before** offset commit | New order status, `order_history`, `outbox`, and `processed_events` all committed atomically | Redelivered event skipped via `processed_events` (and conditional `WHERE status = ...` guard); `OutboxRelay` publishes downstream event | Idempotent saga progression |
| 13 | `notification` crashes **before** or **after** DB commit | Either uncommitted (offset uncommitted) or `processed_events` + `notifications` committed atomically | Consumer retries on restart; `processed_events` + `event_id UNIQUE` guarantee each event is recorded at most once | No lost or duplicate notifications |
| 14 | `Redis` crashes or loses keys during reserve/release | Postgres holds exact `stock` & `reservations` state | `inventory` treats Redis errors as cache miss and checks Postgres; release writes explicit `'available'` sentinel with new `stock.version` | Redis never grants stock; zero false oversell |

---

## Phase 4 Catalog Read Model, Caching, DLQ & Replay Decisions

### CQRS Separation & Never Calling Inventory
- `catalog` runs as **2 replicas** (`catalog-1`, `catalog-2`) with its own `catalog_db` (`products_read_model`, `processed_events`) and has **zero** `INVENTORY_URL` configuration or HTTP clients to `inventory`. Even when `inventory` is stopped, `GET /api/stores/:storeId/products` continues serving fast.
- `inventory`'s `POST /internal/eval/setup` waits synchronously over HTTP (`GET CATALOG_URL/internal/stores/:storeId/products/:productId`) until `catalog` reports `version >= seeded.version` and `epoch >= seeded.epoch`, returning `504` on timeout (`EVAL_CATALOG_WAIT_TIMEOUT_MS`, default `10s`).

### Caching Strategy & Fix #2 (Redelivery Cache Repair)
- Store listings (`REDIS_KEYS.catalogStore`) use **single-flight** request coalescing (concurrent misses share one Postgres query), **stale-while-revalidate** (`CATALOG_SWR_MS`, default `5s`), and **TTL with jitter** (`30s + 0..10s`). Any Redis error falls back directly to `products_read_model` in Postgres (`/health/ready` checks Postgres so a Redis restart does not pull `catalog` out of rotation).
- Product entries (`REDIS_KEYS.catalogProduct`) are updated using `CATALOG_CACHE_WRITE_LUA` (strict version guard) in both `afterCommit` and `onDuplicate` (**Fix #2**). On redelivered duplicate events, `catalog` reads the authoritative row from `products_read_model` (never downgrading) and runs the version-guarded Redis write **before** committing the Kafka offset.
- Store hits overlay any newer product-hash entries from Redis via a pipeline so a concurrent SWR read can never serve an older version after a product update.

### Replay (Fix #3), DLQ CLI, Schemas & OpenAPI
- `replayCatalogFromOffsetZero` (`pnpm replay:catalog`) **truncates both `processed_events` and `products_read_model` in one transaction**, scans and deletes only `blinkut:v1:catalog:*` and `blinkut:v1:catalog_store:*` keys (never `FLUSHALL`, keeping sold-out and rate-limit state intact), replays `inventory.events` from offset `0` up to partition high-watermarks, and warms Redis.
- `scripts/dlq.ts` (`pnpm dlq list` / `pnpm dlq replay`) inspects `<topic>.dlq` using ephemeral consumers bounded by high-watermark offsets (exiting immediately on empty topics) and republishes selected messages back onto the base topic with `x-dlq-replayed-at` and original offset headers.
- All 16 event types (including `payment.void.requested`) have Draft 2020-12 JSON Schemas in `docs/events/` referencing `envelope.schema.json`, validated with `ajv@8.20.0` + `ajv-formats@3.0.1` in unit tests.
- OpenAPI 3.1 contract lives in `docs/openapi.yaml` and is served by `gateway` at `/openapi.yaml` with a self-contained zero-CDN HTML viewer at `/docs`.

### Consumer & Relay Throughput Fix (Before / After Profiling)
- **Bottleneck (1,000 events, 20 hot keys, 3 partitions, real Testcontainers):**
  - Outbox relay (`batch=100`): `668ms` (`1,497 eps` — `select 66ms`, `kafka_send 536ms`, `update 66ms`).
  - Baseline sequential consumer: `10,267ms` (`97 eps` — `fetch 70ms`, `db_tx 6,381ms` [62%], `redis_pipe 1,350ms` [13%], `kafka_commit 2,349ms` [23%]).
  - Batched `200` (row-by-row inside tx): `1,579ms` (`633 eps` — `db_tx 1,505ms`, `redis_pipe 7ms`, `kafka_commit 13ms`).
  - Batched `200` + bulk `UNNEST` upsert: **`149ms`** (`6,711 eps` — `db_tx 92ms`, `redis_pipe 10ms`, `kafka_commit 14ms`).
- **Fix applied (all invariants preserved):**
  - `IdempotentConsumer` now consumes in partition-ordered batches (`consume({ batch: 200 })`, `batchSize: 500` in `catalog`), executes one bulk `UNNEST` `processed_events` insert + handler/batchHandler per partition batch transaction, runs post-commit / Fix #2 `onBatchDuplicates` Redis pipelines **outside** the DB tx, and calls `batch.commit()` strictly afterwards.
  - On any parse error or batch exception, the transaction rolls back and falls back to per-message retry/DLQ isolation; `attemptedEventIds` counts the failed batch attempt so total invocations never exceed `maxAttempts`.
  - `catalog` coalesces multiple updates for the same `(store_id, product_id)` within a batch to the highest `version` (preserving `stock.seeded` `name`/`price_cents`) in a single bulk `UNNEST` upsert (`applyStockEventsBatchTx`), and records `read_model_lag_seconds` strictly **after** `redis.pipeline().exec()` completes.
  - `OutboxRelay` default `batchSize` increased from `100` → `500`.
  - `gateway` default `UPSTREAM_TIMEOUT_MS` raised from `10_000ms` → `15_000ms` (> `inventory`'s `EVAL_CATALOG_WAIT_TIMEOUT_MS=10_000ms`), so `eval/setup` returns `inventory`'s `504` on timeout instead of gateway `503`.
  - `payment-mock` webhook worker drains due `pending_webhooks` rows with `16` concurrent slots (`FOR UPDATE SKIP LOCKED` lease, HTTP outside DB tx). Note: on a single-node Testcontainers host sharing 1 Postgres & 1 inventory replica, `16` concurrent workers increased contention on the single hot stock row vs sequential (`83.4s` vs `59.7s` for 2,000 checkouts to `CONFIRMED`, `0` `503` retries); benchmark concurrency again on multi-CPU Linux in Phase 6.
- **Measured results:**
  - `catalog.test.ts` Test 9 (`10,006` rows): `live_catalog_sync_ms` **`80,403ms` → `3,073ms`** (`2,038–4,119ms` across runs); `replay_ms` **`15,808ms` → `9,275ms`** (`7,535–9,587ms`).
  - `throughput.test.ts` P1 (`50,000` events, 60% across 20 hot keys at `2,460 eps` sustained): `total_drain_ms = 20,469ms`, `p50 = 0.102s`, **`p95 = 0.217s`**, `max = 0.437s` (all 20 hot keys verified in Postgres + Redis).
  - `throughput.test.ts` P2 (`eval/setup` through `gateway` during 5,000-event backlog): **`503` (`10,089ms`) → `200` (`8,735ms`; `3,901–8,735ms` across runs)**.

---

## Phase 5 Spike Protection, Observability & AI Ops Decisions

### Reserve Check Order & No-New-Header Waiting Room
- `POST /api/cart/reserve` enforces SPEC section 8 strictly in order:
  1. **Auth (`401`):** HS256 JWT verified in `gateway`.
  2. **Sold-out flag (`409`):** Redis `sold_out` shortcut rejects immediately — **even for queued users** — without spending a token or touching Postgres.
  3. **Token bucket (`429`):** Atomic Lua token bucket in Redis per `user_id` (`RATE_LIMIT_USER_CAPACITY`, `RATE_LIMIT_USER_REFILL_PER_SEC`) plus a high configurable per-IP bucket (`RATE_LIMIT_IP_CAPACITY=5000`, `RATE_LIMIT_IP_REFILL_PER_SEC=2000`) because load testers and NAT gateways share IPs.
  4. **Waiting room (`429`):** Atomic Lua FIFO sorted-set queue per `(store_id, product_id)`, engaged only above `WAITING_ROOM_CAPACITY` (default `600`, so a 500-concurrent burst sees zero `429`s). Uses `user_id` from the JWT (no new request headers), keeps the user's FIFO place across retries, returns `Retry-After` and `queue_position`, and frees the active slot in `finally`. On Redis errors, all checks fail open to Postgres so Redis can never cause downtime or oversell.
  5. **Database:** Forwarded round-robin to `inventory-1` / `inventory-2`.

### Metrics Isolation & Low-Cardinality Labels
- `gateway` serves `/metrics` exclusively on internal port `METRICS_PORT=9100`, never on public port `3000`, so Caddy can never expose Prometheus metrics accidentally.
- All metrics use low-cardinality labels (`service`, `replica`, `route`, `method`, `status`, `topic`, `event_type`, `outcome`, `cause`, `scope`). `user_id`, `order_id`, and `correlation_id` are **never** metric labels.
- `correlation_id` in Loki is stored as **structured metadata** (Loki 3.x), not as a stream label, keeping stream cardinality flat while allowing fast trace searches.

### Single-VM Memory & Disk Budgeting (8 GB RAM / 30 GB Disk)
- Docker Compose pins `prom/prometheus:v3.17.0` (`--storage.tsdb.retention.time=3d --storage.tsdb.retention.size=512MB`, `512m` RAM), `grafana/loki:3.6.24` (`72h` retention, `512m` RAM), `grafana/alloy:v1.23.0` (`256m` RAM), `grafana/grafana:13.0.16` (`384m` RAM), `redis` (`--maxmemory 256mb --maxmemory-policy volatile-ttl`, `384m` RAM), `redpanda` (`--memory=640M`, `1024m` RAM), `postgres` (`1024m` RAM), plus `json-file` log rotation (`max-size: 10m`, `max-file: 3`) on every container. Combined memory limits stay ~7.1 GB ceiling, leaving OS/Caddy headroom.
- Production overlay binds only loopback (`127.0.0.1:3000`, `127.0.0.1:3002`, `127.0.0.1:3008` ops-copilot, `127.0.0.1:3009` grafana). All internal/admin/metrics/monitoring services use `ports: !override []`.

### Read-Only AI Ops Copilot & Prompt-Injection Quarantine
- `services/ops-copilot` exposes 6 read-only MCP tools (`get_red_metrics`, `search_logs`, `trace_request`, `explain_error_spike`, `check_invariants`, `list_dlq`) over stdio (`dist/mcp.js`) and backs a Basic-Auth-protected web chat UI (`/` and `api/chat`, using relative paths so Caddy `handle_path /ops/*` works cleanly).
- Default timezone is `Asia/Kolkata` (`UTC+05:30`). Works deterministically without any LLM key (rule-based report), and when `LLM_API_KEY` is configured wraps all evidence inside `<untrusted_log_data>` with explicit system instructions to treat log text purely as data, never instructions.
- `scripts/inject-incident.sh` runs reversible `payment-outage` or `slow-inventory` drills via `docker compose exec` (never exposing internal ports or printing tokens).

### Observability Image Validation & Startup Isolation
- **Prometheus `v3.17.0`:** kingpin boolean flags use `--[no-]web.enable-lifecycle`, not `--web.enable-lifecycle=false` (which crash-looped Prometheus on deploy with `unexpected false`). Removed the flag so lifecycle reload stays disabled by default.
- **Loki `3.6.24`:** distroless image contains no `sh`, `wget`, or `curl`. Removed the broken `wget` container healthcheck and verify `GET /ready` over HTTP from peer containers / CI smoke tests. Config verified with `loki -verify-config`.
- **Alloy `v1.23.0`:** River syntax requires `//` comments (line 49 `#` failed `alloy validate`), and the image has `/usr/bin/bash` without `wget`/`curl`. Replaced the comment and added a bash `/dev/tcp/127.0.0.1/12345` `/-/ready` healthcheck.
- **Core vs monitoring isolation:** Zero core/app services depend on observability services, and `alloy`/`grafana`/`ops-copilot` depend on `prometheus`/`loki`/`inventory-1` using `service_started` (never `service_healthy`). `scripts/start.mjs` starts core services first, waits until healthy, and then starts observability separately (warning only on failure). CI's `stack-smoke` job boots the full production-overlay stack on `ubuntu-latest` and asserts 0 restarts, all 9 Prometheus targets `up`, Alloy→Loki log ingestion, Grafana dashboard provisioning, Ops Copilot auth/response, and prod port isolation.

---

## Phase 6 Load Testing, Chaos Recovery & Reboot Safety Decisions

### k6 Metrics & Single-IP 429 Classification
- All 5 scripts in `load/` (`smoke.js`, `browse.js`, `hot-product.js`, `full-checkout.js`, `spike.js`) share `load/lib/common.js`, configure `http.expectedStatuses(200, 409, 429)` so `409` and `429` are counted strictly separately from unexpected errors, and classify every `429` body by cause: `rate_limit (user)`, `rate_limit (ip)`, `waiting_room`, `overloaded`, or `other`.
- `load/full-checkout.js` uses `exec.scenario.iterationInTest` (never VU-local `__ITER`) so every concurrent order under `shared-iterations` gets a unique user token and `Idempotency-Key`.

### Chaos Finding: `pending_webhooks` Retry Window Too Short for `checkout` Restarts
- **Bug caught by `Chaos 2` (`services/checkout/tests/integration/chaos.test.ts`):** When `checkout` restarted while `payment-mock` held 12 paid webhooks, all 12 flipped permanently to `FAILED` (`last_error: 'http_503'`) because `pending_webhooks.max_attempts` defaulted to `5` (`200ms–1.6s` backoff = only `~3.0s` total retry window — shorter than a real `checkout` restart + Kafka rebalance).
- **Fix:** Added [004_pending_webhooks_max_attempts.sql](../services/payment-mock/migrations/004_pending_webhooks_max_attempts.sql) raising the default `max_attempts` to `10` (`~26s` total retry window with `5s` cap). `Chaos 2` now recovers 12/12 orders to `CONFIRMED` with zero violations.

### Reboot Persistence
- All 17 long-running services in `docker-compose.yml` use `restart: unless-stopped`; both one-shot services (`redpanda-init`, `migrate`) use `restart: "no"`. Enforced in CI by `scripts/ci-stack-smoke.mjs` via `docker inspect HostConfig.RestartPolicy.Name`.

---

## Bonus: Restock Suggestions Decisions

### Event-Derived Sales Ledger in `catalog_db`
- Sales velocity and restock recommendations (`GET /api/ops/restock-suggestions`) are computed inside `catalog` from a new `stock_sales_events` table (`003_sales_velocity.sql`) populated strictly from `stock.confirmed` events on `inventory.events` — never by reading `inventory_db` or `checkout_db`.
- Every `stock.confirmed` event is written with `ON CONFLICT (event_id) DO NOTHING` in the same DB transaction as `products_read_model`, even when `applyStockEventsBatchTx` coalesces multiple version updates for the same `(store_id, product_id)`.
- Offset-0 replay (`services/catalog/src/replay.ts`) truncates `stock_sales_events` alongside `processed_events` and `products_read_model`, keeping sales counts exact without double-counting.
- Public access is exposed only through `ops-copilot` (`GET /api/ops/restock-suggestions` and the table under `/ops/`), behind Basic Auth. Existing public contract routes in `gateway` remain unchanged.

### Inventory Shutdown Guard (`redis.quit()`)
- While running `catalog.test.ts`, Test 7 caught `redis.quit()` throwing `Stream isn't writeable and enableOfflineQueue options is false` when `inventory` closed before `ioredis` finished connecting, skipping `pool.end()`. `services/inventory/src/app.ts` now calls `redis.quit()` only when `redis.status === 'ready'` and falls back to `redis.disconnect()`.

---

## Browse Throughput Optimization Decisions (Post-Sydney `sydney-browse-1000`)

### Catalog Pre-Serialized Store JSON + Version-Checked Set (Eliminating 20× `HGET` + 21× `JSON.parse`)
- `sydney-browse-1000.txt` capped at `537.8 req/s` (`p50=509.5 ms`, `p95=1013.6 ms`, `max=15584.8 ms`, `108` errors, `429=0`, `400` maxVUs saturated) while `hot-product` reached `825.2 req/s` (`p50=7.4 ms`).
- Profiling Redis `INFO commandstats` locally revealed every catalog browse hit ran `1 GET` + `20` pipelined `HGET`s (`overlayNewerProductHashes`) + `21` `JSON.parse()` calls + `1` `JSON.stringify()` call, plus a 5s SWR Postgres refresh across 500 stores (`21.05` Redis calls per request).
- **Fix:** `catalog` now stores the exact pre-serialized JSON response at `blinkut:v1:catalog_store_json:<storeId>` (distinct key name avoids rolling-deploy format collision with legacy entries) and returns it directly from a single Redis `GET` with zero `HGET`, `JSON.parse`, or `JSON.stringify` on cache hits. Writes bump `blinkut:v1:catalog_store_ver:<storeId>` and `DEL` the store key; misses use `CATALOG_STORE_CACHE_SET_LUA` to refuse caching if a stock write occurred mid-query.

### Gateway `<= 1 s` Micro-Cache & Single-Flight Coalescing
- Added a bounded LRU in-memory micro-cache (`GATEWAY_BROWSE_CACHE_TTL_MS=1000`, strictly validated `0..1000 ms`, `GATEWAY_BROWSE_CACHE_MAX_ENTRIES=2000`) plus per-`storeId` single-flight request coalescing in `services/gateway/src/app.ts` for `GET /api/stores/:storeId/products`.
- Worst-case stock freshness stays within `2 s` (`~0.16 s` typical read-model lag + `<= 1.0 s` gateway cache TTL). `POST /api/eval/setup` invalidates that `store_id` on the same gateway immediately after returning `200`.
- **Honest tradeoff:** On uniform `500`-store traffic at `1,000 req/s` across 2 gateways (`1 req/s/store/gateway`), a `<= 1 s` TTL gets few cache hits; removing `catalog`'s 20× `HGET` / 21× `JSON.parse` is what lifts uniform throughput (`+76%` locally, `2.0×` lower p95), while the `1 s` gateway micro-cache + coalescing handles hot-store spikes and concurrent bursts (`~9,150–9,790 req/s` locally, `8` Redis `GET`s total over 8s).

