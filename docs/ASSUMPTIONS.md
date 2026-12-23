# Blinkut Assumptions

Every assumption made where the specification leaves a detail open. Items that could affect the public contract are flagged and resolved in `docs/DECISIONS.md`.

| Area | Assumption | Notes / Impact |
|---|---|---|
| **Auth / JWT** | HS256 JWT signed with `JWT_SECRET` from env. Claims: `sub` (user ID string), `role` (`"user"` \| `"admin"`), `iat`, `exp` (default 24h for eval/issued tokens). | Confirmed in Phase 2 `gateway` + `eval/setup`. |
| **Internal Service Auth** | Service-to-service HTTP calls use `x-service-token` verified with `crypto.timingSafeEqual` against `INTERNAL_SERVICE_TOKEN` from env. | Used on private Docker network only. |
| **Eval Setup Limits** | Default `EVAL_MAX_STOCK=1000000`, `EVAL_MAX_USERS=5000`, configurable via env. | Prevents accidental/abusive memory or DB blowup while `ENABLE_EVAL=true`. |
| **Reserve Quantity Max** | `MAX_RESERVE_QTY=10` (configurable via env). `qty` must be a positive integer `1..MAX_RESERVE_QTY`. | Enforced in Phase 2 `inventory`. |
| **Reservation & Saga Timers** | `RESERVATION_TTL_SECONDS=120`, checkout payment timeout `60s`, inventory `begin-payment` safety deadline `180s`. | Checkout timeout always fires before inventory safety deadline. |
| **UUIDv5 Namespace** | Fixed UUID namespace supplied via `ORDER_ID_NAMESPACE` env var (with a documented non-secret default UUID in `.env.example` so `order_id = uuidv5(reservation_id)` is identical across all replicas). | Changing it in prod would alter derived order IDs. |
| **Event Schema Version** | `schema_version: 1` for all initial events. | Envelope validated at runtime via Zod v4 and in tests via JSON Schema (Phase 4). |
| **Causation ID** | `causation_id` is the triggering `event_id` for event-driven emissions, or `null` for HTTP/timer-initiated events. | Preserved alongside `correlation_id`. |
| **Kafka Topic Partitions** | 3 partitions per topic, replication factor 1 (single Redpanda broker in local & single-VM live Compose). | Per-key ordering holds via `key = store_id:product_id`. |
| **DLQ Topics** | One `<topic>.dlq` per consumed topic (`inventory.events.dlq`, `inventory.commands.dlq`, `checkout.events.dlq`, `payment.commands.dlq`, `payment.events.dlq`). | Retention 7 days by default; `inventory.events` itself has `retention.ms=-1` (unlimited). |
| **Outbox Relay Tuning** | Poll interval `100ms` when idle, batch size `100`, advisory lock key derived deterministically per service name (64-bit signed int). | Will be profiled and tuned in Phase 6 load tests. |
| **Consumer Retry Policy** | Max 5 attempts (1 initial + 4 retries) with exponential backoff starting at `200ms`, capped at `5000ms` + jitter before DLQ routing. | Configurable per consumer instance. |
| **Database Timeouts** | Bounded `pg.Pool` (`max: 20` default, configurable per service), `lock_timeout = '2s'`, `statement_timeout = '5s'`, `connectionTimeoutMillis = 2000`. | Inventory will map timeout/pool exhaustion to HTTP `429` in Phase 2. |
| **Redis Protocol** | `ioredis@6.2.0` configured with `protocol: 2` to keep wire protocol behavior identical to RESP2 tooling and avoid unexpected RESP3 reply differences. | Can opt into RESP3 after profiling if beneficial. |
| **Redis Sold-Out TTL** | Sold-out state (`available = 0`) uses a 1-second TTL (`PX 1000`) alongside `version`. Release writes an explicit `"not_sold_out"` sentinel with the newer `version` and a short retention TTL (e.g., 60s) so late older `sold_out` writes are rejected by Lua comparison. | Never grants stock; Postgres remains the sole authority. |
| **Seed Scale Target** | Seed script (Phase 2) creates 500 stores (`store-001`..`store-500`), 20 hot products (`prod-01`..`prod-20`), totalling exactly 50,000 units. | Distribution: 5 units per store-product pair (500 × 20 × 5 = 50,000), or configurable override. |
| **Specs Directory** | `docs/SPEC.md` will be added by the user directly (not transcribed by the agent). | Overrides live in `docs/DECISIONS.md`; mirror into `docs/SPEC.md` once added. |
| **Eval Setup Users Field** | `POST /api/eval/setup` expects `users` as a non-negative integer count (`0..EVAL_MAX_USERS`) and returns that many generated `{ id, token }` JWTs. | `stock` is `0..EVAL_MAX_STOCK`. |
| **Eval Setup Read-Model Wait** | Deferred until Phase 4 because the `catalog` service does not exist in Phase 2. | Phase 4 adds the internal HTTP wait check against `catalog`. |
| **Gateway Inventory Replica Header** | `inventory` sets `x-inventory-replica` HTTP header (forwarded by `gateway`) to prove multi-replica distribution without altering any JSON contract body. | Does not affect SPEC section 4 fields or status codes. |
| **Seed Script Distribution** | 500 stores (`store-001`..`store-500`) × 20 hot products (`prod-01`..`prod-20`) × 5 units each = exactly 50,000 units. | Re-running `pnpm seed` is idempotent; `--reset` increments `version` and `epoch`. |
| **Local Node Runtime** | Using Node 24 LTS (`24.24.0` pinned in `.node-version`, `Dockerfile`, and CI; local host is `v24.21.0`). | Node 24 is Maintenance LTS until 2028-04-30. |
| **Webhook Secret Handling** | `.env.example` contains only a placeholder (`replace-with-webhook-secret`). The live/test secret is injected only via untracked `.env` or runtime secret store. | Complies with AGENTS rule 10. |
