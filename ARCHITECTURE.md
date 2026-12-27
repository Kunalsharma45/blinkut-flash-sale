# Blinkut Flash Sale — Architecture

System architecture, data model, consistency guarantees, and engineering trade-offs for **Blinkut**. Public API contract lives in [docs/openapi.yaml](docs/openapi.yaml) and [docs/SPEC.md](docs/SPEC.md) (section 4). Design rationale and spec overrides live in [docs/DECISIONS.md](docs/DECISIONS.md).

---

## 1. System Diagram

```mermaid
flowchart LR
  Clients["Clients / k6"] -->|HTTPS :443| Caddy["Caddy TLS"]
  Caddy --> GW1["gateway-1 (:3000)"]
  Caddy --> GW2["gateway-2 (:3002)"]
  Caddy -->|/grafana/*| Grafana["Grafana (:3009)"]
  Caddy -->|/ops/*| Ops["ops-copilot (:3008)"]

  GW1 & GW2 -->|"auth -> sold-out -> RL -> WQ"| Redis[("Redis 8")]
  GW1 & GW2 -->|"<=1s cache + coalesce -> /products"| CAT1["catalog-1 (:3007)"]
  GW1 & GW2 -->|"<=1s cache + coalesce -> /products"| CAT2["catalog-2 (:3007)"]
  GW1 & GW2 -->|"/api/cart/reserve"| INV1["inventory-1 (:3001)"]
  GW1 & GW2 -->|"/api/cart/reserve"| INV2["inventory-2 (:3001)"]
  GW1 & GW2 -->|"/api/checkout, webhook, orders"| CHK["checkout (:3004)"]

  INV1 & INV2 --> PG_INV[("inventory_db")]
  INV1 & INV2 --> Redis
  CHK --> PG_CHK[("checkout_db")]
  CAT1 & CAT2 --> PG_CAT[("catalog_db")]
  CAT1 & CAT2 --> Redis
  PM["payment-mock (:3005)"] --> PG_PM[("payment_mock_db")]
  NTF["notification (:3006)"] --> PG_NTF[("notification_db")]

  INV1 & INV2 -->|"outbox relay"| RP[("Redpanda (Kafka API)")]
  CHK -->|"outbox relay"| RP
  PM -->|"outbox relay"| RP

  RP -->|"inventory.events"| CAT1 & CAT2
  RP -->|"inventory.commands"| INV1 & INV2
  RP -->|"inventory.events / payment.events"| CHK
  RP -->|"payment.commands"| PM
  RP -->|"checkout.events"| NTF
  PM -->|"signed HMAC webhook"| GW1

  PROM["Prometheus"] -->|scrape /metrics| GW1 & GW2 & INV1 & INV2 & CAT1 & CAT2 & CHK & PM & NTF
  ALLOY["Grafana Alloy"] -->|Docker JSON logs| LOKI[("Loki")]
  Grafana --> PROM & LOKI
  Ops -->|read-only MCP| PROM & LOKI & INV1 & CAT1 & RP
```

### Reserve & Checkout Saga Flow

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant G as Gateway
  participant R as Redis
  participant I as Inventory
  participant RP as Redpanda
  participant X as Checkout
  participant P as Payment Mock
  participant Cat as Catalog

  C->>G: POST /api/cart/reserve (JWT)
  G->>R: sold-out -> user/IP bucket -> waiting room
  G->>I: POST /internal/cart/reserve
  I->>I: TX: lock/update stock (available>=qty) + reservation + outbox
  I-->>C: 200 { reservation_id }
  I->>RP: stock.reserved (outbox relay)
  RP->>Cat: update read model + stock_sales_events + cache

  C->>G: POST /api/checkout (JWT + Idempotency-Key)
  G->>X: POST /internal/checkout
  X->>I: POST /internal/reservations/:id/begin-payment (1s timeout, CB)
  X->>X: TX: orders(PENDING_PAYMENT) + order_history + idempotency_keys + outbox
  X-->>C: 200 { id, status: PENDING_PAYMENT }

  X->>RP: payment.requested
  RP->>P: charge (idempotent) + insert pending_webhooks in one TX
  P->>G: POST /api/payments/webhook (HMAC X-Signature over raw body)
  G->>X: raw bytes forwarded untouched
  X->>X: TX: verify HMAC/300s -> orders(PAID) + processed_webhooks + outbox
  X->>RP: inventory.confirm.requested
  RP->>I: TX: lock reservation then stock -> CONFIRMED + outbox(stock.confirmed)
  I->>RP: stock.confirmed
  RP->>X: orders(CONFIRMED) + order.confirmed
  RP->>Cat: update read model + stock_sales_events
```

### Service Boundaries & Deployment Isolation
- **7 application services**, **2 replicas** each of `gateway`, `inventory`, and `catalog` (17 long-running containers total including Postgres, Redis, Redpanda, Prometheus, Loki, Alloy, Grafana, and `ops-copilot`, plus one-shot `redpanda-init`, `migrate`, and `tools`-profile `seed`/`dlq`).
- **Private Docker network (`blinkut_net`)**: `docker-compose.prod.yml` uses `ports: !override []` on `postgres`, `redis`, `redpanda`, `inventory-1`, `inventory-2`, `prometheus`, and `loki`, while `checkout`, `payment-mock`, `notification`, `catalog-1`, `catalog-2`, and `alloy` expose no host ports in either Compose file. Only loopback ports for Caddy (`3000`, `3002`, `3008`, `3009`) are published.
- **No monitoring blast radius**: zero core services depend on observability services; monitoring starts in a separate stage in `scripts/start.mjs`.

---

## 2. Data Model

One PostgreSQL `18.7-alpine` instance hosts **5 isolated logical databases**, each with its own role (`*_svc`) and zero cross-service DB queries. Every schema migration lives under `services/<name>/migrations/`.

### `inventory_db` (`inventory`)
| Table | Key Columns & Constraints | Purpose |
|---|---|---|
| `stock` | PK `(store_id, product_id)`, `total`, `available`, `held`, `sold` (`>= 0`), `CHECK (available + held + sold = total)`, `version BIGINT`, `epoch BIGINT` | Single source of truth for inventory |
| `reservations` | PK `id UUID`, FK `(store_id, product_id)`, `user_id`, `qty > 0`, `status IN (HELD, PAYMENT_PENDING, CONFIRMED, RELEASED, EXPIRED)`, `expires_at`, `order_id`, `epoch` | TTL holds & epoch-isolated state machine |
| `outbox` | PK `id BIGSERIAL`, `event_id UNIQUE`, `topic`, `key`, `event_type`, `payload JSONB`, `correlation_id`, `published_at` (partial index `WHERE published_at IS NULL`) | Transactional outbox |
| `processed_events` | PK `event_id UUID`, `topic`, `event_type`, `processed_at` | Consumer idempotency ledger |

### `checkout_db` (`checkout`)
| Table | Key Columns & Constraints | Purpose |
|---|---|---|
| `orders` | PK `id UUID` (`uuidv5(reservation_id)`), `reservation_id UNIQUE`, `user_id`, `store_id`, `product_id`, `qty`, `status IN (PENDING_PAYMENT, PAID, CONFIRMED, CANCELLED, REFUND_PENDING, REFUNDED)`, `payment_id`, `correlation_id`, `version`, `payment_deadline_at`, `recovery_attempts`, `next_recovery_at` | Order saga state + recovery backoff scheduling |
| `order_history` | PK `id BIGSERIAL`, FK `order_id`, `from_status`, `to_status`, `reason`, `correlation_id`, `created_at` | Immutable state transition audit log |
| `idempotency_keys` | PK `(user_id, key)`, `request_hash`, `response_status`, `response_body JSONB`, FK `order_id` | Request replay / mismatch (`422`) enforcement |
| `processed_webhooks` | PK `event_id TEXT`, `order_id`, `event_type`, `received_at` | Webhook deduplication |
| `outbox`, `processed_events` | Same pattern as `inventory_db` | Transactional outbox & consumer dedup |

### `catalog_db` (`catalog`)
| Table | Key Columns & Constraints | Purpose |
|---|---|---|
| `products_read_model` | PK `(store_id, product_id)`, `name`, `price_cents`, `available >= 0`, `sold_out`, `version >= 1`, `epoch >= 1`, `updated_at` | CQRS read model updated by `EXCLUDED.version > current.version` |
| `stock_sales_events` | PK `event_id UUID`, `store_id`, `product_id`, `qty > 0`, `occurred_at` | Confirmed-sales ledger for restock velocity (truncated on offset-0 replay) |
| `processed_events` | PK `event_id UUID`, `topic`, `event_type`, `processed_at` | Consumer idempotency (truncated on replay) |

### `payment_mock_db` (`payment-mock`)
| Table | Key Columns & Constraints | Purpose |
|---|---|---|
| `charges` | PK `order_id UUID`, `payment_id UNIQUE`, `status IN (SUCCEEDED, FAILED, PENDING, VOIDED)`, `outcome_event_id`, `correlation_id` | Idempotent charge & timeout-void tombstone |
| `refunds` | PK `order_id UUID`, `refund_id UNIQUE`, `payment_id`, `reason`, `correlation_id` | Single-refund guarantee |
| `pending_webhooks` | PK `id BIGSERIAL`, FK `order_id`, `event_id`, `payload JSONB`, `attempts`, `max_attempts DEFAULT 10`, `next_attempt_at`, `status IN (PENDING, DELIVERED, FAILED)`, `last_error` | Crash-safe webhook delivery (~26 s retry window) |
| `outbox`, `processed_events` | Same pattern as `inventory_db` | Transactional outbox & consumer dedup |

### `notification_db` (`notification`)
| Table | Key Columns & Constraints | Purpose |
|---|---|---|
| `notifications` | PK `id BIGSERIAL`, `event_id UNIQUE`, `order_id`, `event_type`, `correlation_id`, `payload JSONB` | Recorded customer notification log |
| `processed_events` | PK `event_id UUID`, `topic`, `event_type`, `processed_at` | Consumer idempotency |

### Redis 8 Keyspace (Never Authority on Stock)
| Key Pattern | TTL / Structure | Purpose |
|---|---|---|
| `blinkut:v1:soldout:<store>:<product>` | Hash `{state, version}`, `1 s` for `sold_out`, `60 s` for `available` | Version-guarded early `409` rejection |
| `blinkut:v1:catalog:<store>:<product>` | Hash `{payload, version}`, `30–40 s` jittered | Per-product cache (version-guarded Lua write) |
| `blinkut:v1:catalog_store_json:<store>` | Pre-serialized JSON string, `30–40 s` jittered | Single-`GET` store response body |
| `blinkut:v1:catalog_store_ver:<store>` | Monotonic integer counter | Prevents stale Postgres read overwriting newer stock write |
| `blinkut:v1:rl:user:<userId>` / `blinkut:v1:rl:ip:<ip>` | Hash `{tokens, ts}` | Atomic Lua token-bucket rate limiter |
| `blinkut:v1:wq:<store>:<product>:{active,queue,queue_seen,seq}` | Sorted sets + seq counter (`15 s` heartbeat TTL on `queue_seen`) | FIFO waiting room (engaged above `WAITING_ROOM_CAPACITY=600`; prunes idle ghost entries) |

### Redpanda Topics & Event Contracts
3 partitions per topic, message key = `store_id:product_id` for per-SKU ordering, **17 event JSON Schemas** + `envelope.schema.json` (18 files total in [docs/events/](docs/events/)):

| Topic | Events | DLQ Topic |
|---|---|---|
| `inventory.events` (`retention.ms=-1`) | `stock.seeded`, `stock.reserved`, `stock.released`, `stock.confirmed`, `inventory.already_confirmed`, `inventory.confirm_rejected` | `inventory.events.dlq` |
| `inventory.commands` | `inventory.confirm.requested`, `inventory.release.requested` | `inventory.commands.dlq` |
| `checkout.events` | `order.created`, `order.paid`, `order.confirmed`, `order.cancelled`, `order.refunded` | `checkout.events.dlq` |
| `payment.commands` | `payment.requested`, `payment.void.requested`, `refund.requested` | `payment.commands.dlq` |
| `payment.events` | `payment.refunded` | `payment.events.dlq` |

---

## 3. Consistency Model & Invariants

1. **Zero oversell (strong consistency in PostgreSQL):**
   - `stock` CHECK constraints enforce `available >= 0`, `held >= 0`, `sold >= 0`, and `available + held + sold = total`.
   - Reserve executes a single conditional `UPDATE ... WHERE available >= $qty RETURNING *`, inserts the reservation, and inserts the outbox row inside one transaction.
   - An in-process **keyed serializer** queues concurrent same-`(store_id, product_id)` reserves before Postgres to prevent `EvalPlanQual` lock convoys (see [docs/DECISIONS.md](docs/DECISIONS.md)).
   - Background invariant auditor exports `oversell_violations_total`.
2. **Deadlock-free lock order & epoch isolation:**
   - `confirm`, `release`, and `expiry` always lock **`reservations` first, then `stock`**, one reservation per transaction — preventing deadlocks with the `FOR UPDATE SKIP LOCKED` TTL sweeper.
   - `eval/setup` increments `epoch`; `confirm` and `release` verify `reservation.epoch = stock.epoch` so stale holds never modify newer stock.
3. **No dual writes (transactional outbox):**
   - Every state change and event envelope are written in the same DB transaction.
   - One active `OutboxRelay` per service (PostgreSQL advisory lock) selects `WHERE published_at IS NULL ORDER BY id` — never a last-ID watermark, so out-of-order commits are never skipped.
   - Zero network calls happen inside any database transaction.
4. **End-to-end idempotency & saga compensation:**
   - `Idempotency-Key` on `POST /api/checkout` (missing `400`, same body replays `200`, different body `422`, reused reservation `409`).
   - `order_id = uuidv5(reservation_id)` ensures deterministic order identity across retries.
   - Webhooks verify HMAC-SHA256 over raw bytes (`X-Signature`), enforce a `300 s` timestamp window, compare in constant time, and deduplicate by `event_id`.
   - If payment fails or times out (`60 s`), `checkout` emits `order.cancelled`, `inventory.release.requested`, and `payment.void.requested`; `payment-mock` records a `VOIDED` tombstone if uncharged or refunds once if already charged (and refuses to double-refund if a late success arrives).
   - **Stuck `PAID` / `REFUND_PENDING` recovery (merged on `main` at `27b4b08`, integration-tested and deployed, NOT triggered live):** `checkout` runs a `FOR UPDATE SKIP LOCKED` recovery sweeper (`ORDER_RECOVERY_AGE_MS=30000`, batch size `10`, exponential backoff `15 s` base capped at `120 s`, max `8` attempts, logs `checkout_order_recovery_exhausted` on the 8th attempt, never touching `updated_at` or `status`) that re-emits `inventory.confirm.requested` or `refund.requested` (reusing the latest `REFUND_PENDING` reason from `order_history`, defaulting to `refund_recovery`) through the outbox. `inventory` replies with `inventory.already_confirmed` (no stock change, no duplicate `stock.confirmed` sales row) when already `CONFIRMED` for the matching `order_id`, and `payment-mock` re-emits `payment.refunded` with the same `refund_id` (no second refund or metric increment) when already refunded.
   - **DLQ inspection & replay:** Operators inspect/replay via `scripts/dlq.ts` or the containerized `dlq` CLI (`packages/shared/src/cli/dlq.ts`, `tools` profile in `docker-compose.prod.yml`); **DLQ replay has not been tried live**.
5. **Eventual consistency for reads (target ≤ 2 s):**
   - Catalog applies events in batches (`UNNEST` upsert guarded by `EXCLUDED.version > current.version`). Redelivered duplicates already in `processed_events` still re-run the version-guarded Redis write before committing the Kafka offset.
   - Offset-0 replay truncates `processed_events`, `products_read_model`, and `stock_sales_events` together so all rows and restock counts rebuild accurately.
   - Store reads hit `blinkut:v1:catalog_store_json:<store>` (1 Redis `GET`), with `gateway` adding a bounded LRU micro-cache (`GATEWAY_BROWSE_CACHE_TTL_MS <= 1000`) and single-flight coalescing. Worst-case normal freshness = read-model lag (`~0.16 s` measured p95 under moderate load) + `≤ 1.0 s` gateway TTL = **`≤ 2.0 s`**.
   - On Redis failure, `gateway` protection fails open to Postgres and `catalog` falls back to `catalog_db`.

---

## 4. Key Trade-Offs

| Choice | What We Gained | Cost / Limitation |
|---|---|---|
| Single Postgres instance with 5 logical DBs + isolated roles | Fits 8 GB RAM / 30 GB disk VM cleanly while enforcing service data isolation | Shared CPU/I/O and single point of failure (no multi-AZ HA) |
| Single Redpanda broker (`RF=1`, `3` partitions/topic) | Low memory (`640M`), Kafka-compatible ordering per `store:product` | Broker outage pauses async flows (writes still commit to outbox) |
| Asynchronous checkout saga + webhooks | Checkout never holds DB locks across payment network calls | Orders stay `PENDING_PAYMENT` briefly; higher per-order hop count (`47 ops/s` on single local box on `5780441` vs `157 ops/s` on `ubuntu-latest`, measured before `27b4b08`) |
| `catalog` pre-serialized JSON + `≤ 1 s` gateway micro-cache | Eliminated `20 HGET + 21 JSON.parse` per read; hot-store bursts absorb inside gateway | Reads may lag stock up to `~1–2 s`; uniform 500-store load across 2 gateways sees low `1 s` cache hit rate (relies on catalog single-`GET` optimization) |
| Durable `pending_webhooks` polling (`100 ms`, `max_attempts=10`) | Survives `payment-mock` crashes and `checkout` restarts (`~26 s` retry window) | Adds DB polling overhead and slight delivery jitter |
| `pino` JSON logging on every HTTP request | Full correlation-ID tracing in Loki + Ops Copilot | Consumes noticeable CPU/disk I/O on a 2-vCPU VM at `500–1,000+ req/s` |
| Rule-based Ops Copilot (optional LLM) | Deterministic, zero-key, prompt-injection-quarantined incident triage | Less flexible free-form Q&A than an LLM when no `LLM_API_KEY` is set |
| Docker Compose + Caddy instead of Kubernetes | Fast, low-overhead single-VM deployment with automatic TLS | Manual scaling/deploys; Helm chart bonus not built |
