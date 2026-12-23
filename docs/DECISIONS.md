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

### Phase 2 Shedding & Hot-Row Contention Fix (Measured)
- Baseline measurement on 2 `inventory` replicas (`MAX_CONCURRENT_RESERVES=200`, `DB_POOL_MAX=20`, cold pool, no per-key serializer):
  - 500-concurrent no-retry burst (`client_peak=500`): shed `40` (`pool_connect_timeout`), `47` (`concurrency_gate`), and `53` (`concurrency_gate`). Zero `lock_timeout`, `statement_timeout`, or `deadlock`.
  - 1,000-concurrent Test 1 (`client_peak=1000`): `0`, `499`, and `538` `concurrency_gate` 429 retries.
- First fix (pool warmup + bounded DB slot queue + `MAX_CONCURRENT_RESERVES=600` + Redis `sold_out` re-check on wake-up) eliminated `concurrency_gate` shedding, but Run 15/20 hit a 36-way Postgres `EvalPlanQual` lock-convoy stall (`statement_timeout: 3`, `pool_connect_timeout: 370`, `CONTEXT: while rechecking updated tuple (8,59) in relation "stock"`).
- Final fix added a bounded **per-`(store_id, product_id)` FIFO serializer** inside each `inventory` replica (1 active DB transaction per hot key per replica; other products remain parallel; Redis `sold_out` written outside the DB connection right before releasing the per-key turn so queued sold-out waiters drain in `409` without touching Postgres). Result: `20/20` 500-way no-retry bursts (`429=0`, `err=0`) and `20/20` 1,000-way Test 1 runs (`429_retries=0`, `err=0`, `srv_peak=128+128` via gateway keep-alive pool).
- Also fixed `docker-compose.yml` Postgres healthcheck to `pg_isready -h 127.0.0.1` so `migrate` never starts against Postgres's temporary initdb Unix socket right before fast shutdown.

### Clean-Clone Start Script
- Docker Compose v5.5.1 `--wait` returns exit code `1` when one-shot `restart: "no"` services (`migrate`, `redpanda-init`) exit `0` during the wait loop. `scripts/start.mjs` (`node scripts/start.mjs` / `pnpm up`) copies `.env.example` to `.env` if absent, runs `docker compose up -d --build`, and waits cleanly until one-shot jobs exit `0` and all running services report `healthy`.

### Secrets Hygiene
- `.env` is gitignored. `.env.example` contains only local-development placeholder values (`replace-with-...`), never the live deployment webhook secret (that stays strictly in untracked `.env` / deployment secrets).
