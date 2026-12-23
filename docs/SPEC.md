# Blinkut Flash Sale: Antigravity build kit

Master spec and prompts · 22 December 2026

## How to use this

1. Create a new **public** GitHub repo (the brief requires it to be created after unlock) and open the folder in Antigravity.
2. Download this doc as Markdown and save it as `docs/SPEC.md`.
3. Copy the block in section 1 into `AGENTS.md` at the repo root. It is kept short because Antigravity can cut off long rule files.
4. Send the prompts in section 13 one at a time, in Planning mode. Move on only when the phase's tests pass.
5. Add your own feature ideas in section 10.

## Approved Overrides (2026-12-23)

These approved decisions from `docs/DECISIONS.md` override anything that conflicts below:

1. **Lock order:** `confirm`, `release`, and `expiry` lock the **`reservations` row first**, then the **`stock` row**, using one reservation (or one `store_id` + `product_id` pair) per transaction (avoids deadlocking with the `FOR UPDATE SKIP LOCKED` sweeper). Phase 2 includes a load test running confirm and expiry together.
2. **Catalog cache recovery on redelivered events:** If a redelivered event's `event_id` is already in `catalog`'s `processed_events`, still run the version-guarded Redis cache write before committing the Kafka offset.
3. **Replay clears `processed_events`:** Catalog replay from offset 0 clears `catalog`'s `processed_events` together with the read model table so replayed events are not skipped.
4. **Versioned sold-out flag release:** On release, do not just `DEL`. Write an explicit `"not sold out"` sentinel (`available`) with the new `stock.version` via a version-guarded Lua script so an older `available = 0` write cannot resurrect the flag.
5. **Epoch isolation:** `stock` and `reservations` carry an integer `epoch` (incremented on `eval/setup`). `confirm` and `release` never sell or return stock belonging to an older epoch.
6. **Minimal gateway in Phase 2:** Build the minimal `gateway` (routing, auth, raw-body proxy, `correlation_id`) in Phase 2; rate limits and waiting room stay in Phase 5.
7. **Earlier live deployment:** Perform a basic live deployment right after Phase 3 (not first in Phase 6).
8. **Public GitHub repo:** Required (not optional).
9. **Scale seed script:** Add a seed script for 500 stores, 20 hot products, and 50,000 units total.
10. **HTTP status codes:** Return `200` for `POST /api/cart/reserve`, `POST /api/checkout`, and `POST /api/eval/setup`.
11. **Auth boundaries:** `GET /api/stores/:storeId/products` is public; reserve, checkout, and orders require a Bearer JWT.
12. **Products response shape:** `{"store_id": string, "products": [{"product_id": string, "name": string, "price_cents": number, "available": number, "sold_out": boolean, "version": number, "updated_at": string}]}`.
13. **Eval setup limits:** Unauthenticated behind `ENABLE_EVAL=true`, with configurable upper limits (`EVAL_MAX_STOCK`, `EVAL_MAX_USERS`). Read-model wait is added in Phase 4 once `catalog` exists.
14. **Refund completion event:** Add a `payment.events` topic for `payment.refunded`, published through `payment-mock`'s outbox.
15. **Automatic webhook toggle:** Add an admin toggle for `payment-mock` automatic webhooks, default `ON`.
16. **Project name:** Blinkut.

## 1. AGENTS.md

```
# Blinkut Flash Sale - agent rules
Read docs/SPEC.md fully before planning or coding. It is the source of truth.

Non-negotiable
1. Never oversell. PostgreSQL is the only authority on stock. Redis may reject early, never grant stock.
2. Never change the public contract in SPEC section 4 (paths, fields, status codes).
3. No dual writes. State change and event go in one DB transaction (outbox).
4. Every consumer, webhook and mutating endpoint is idempotent.
5. No network calls inside a database transaction.
6. A service never reads another service's database.
7. No fake results. Never write load numbers, screenshots or "tests pass" without running them.
8. No stubs or TODOs presented as finished work.
9. Check current official docs before using a library API. Pin versions.
10. No secrets in git. Use .env and keep .env.example updated.

Working style
- Plan first and wait for approval. One phase at a time.
- Write the failing test before fixing a concurrency or saga bug.
- After each phase: run all tests, update docs, commit with a clear message.
- Record every guess in docs/ASSUMPTIONS.md. If a guess could break the contract, ask me.
- Explain key design choices in docs/DECISIONS.md in plain English, so I can defend them.
```

## 2. Goal and scoring

Blinkut has 500 dark stores. At 8 PM on a festival night it drops 50,000 units of 20 hot products. Last year it oversold 9%, checkout fell over at 3,000 requests per second, and app stock lagged shelves by minutes. Rebuild the core so it survives.

| Area | What graders look for | Points |
| --- | --- | --- |
| Architecture and contracts | Clear boundaries, documented events | 10 |
| Inventory correctness | Zero oversell under concurrent test | 20 |
| Saga and idempotency | Compensation, retries, no double charge or confirm | 15 |
| Outbox and consumers | No dual writes, idempotent, replayable | 15 |
| Spike protection and caching | Limits, waiting room, degradation | 10 |
| Load test evidence | Credible, reproducible numbers | 10 |
| Observability and AI ops | Correlated logs, metrics, useful AI answers | 10 |
| Engineering | Docs, tests, deployment | 10 |
| Bonus | Any bonus feature working live | +30 |

Build in this order of value: correctness, saga, events, protection, evidence, observability, bonus.

## 3. Stack and architecture

- TypeScript on the current Node LTS, Fastify, strict mode, monorepo with pnpm workspaces.
- PostgreSQL (one instance, separate database and user per service), Redis, Redpanda (Kafka API).
- Docker Compose for local and live, Caddy or nginx for HTTPS, Helm chart for Kubernetes.
- Prometheus, Grafana, Loki with Grafana Alloy, k6.

| Service | Owns |
| --- | --- |
| gateway | Auth, rate limits, waiting room, correlation ID, routing |
| catalog | CQRS read model and cache. Never calls inventory synchronously |
| inventory | Stock and reservations with TTL. Source of truth |
| checkout | Orders, saga orchestrator, payment webhook |
| payment-mock | Delayed, signed, sometimes failing webhooks and refunds |
| notification | Consumes order events, records and logs notifications |
| ops-copilot | MCP server and chat page over metrics and logs |

Layout: `services/*`, `packages/shared` (logger, event envelope, outbox relay, auth), `web/`, `load/`, `chaos/`, `scripts/`, `deploy/`, `docs/`. Run at least two replicas of gateway, catalog and inventory.

## 4. Public contract (keep exactly)

- `GET /api/stores/:storeId/products` (public; no JWT required). Returns `{"store_id": string, "products": [{"product_id": string, "name": string, "price_cents": number, "available": number, "sold_out": boolean, "version": number, "updated_at": string}]}`.
- `POST /api/cart/reserve` with `{"store_id","product_id","qty"}` returns `200` with `{"reservation_id"}`. 409 when sold out. 429 with `Retry-After` when shedding load.
- `POST /api/checkout` with `{"reservation_id"}` and `Idempotency-Key` returns `200` with the order including `id` and `status`.
- `GET /api/orders/:id` returns `status`, which is `CONFIRMED` once paid.
- `POST /api/payments/webhook` with `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Secret comes from `PAYMENT_WEBHOOK_SECRET` in env (never committed to git).
- `POST /api/eval/setup` with `{"store_id","product_id","stock","users"}` seeds stock and returns `200` with `{"users":[{"id","token"}]}`. Enabled only by `ENABLE_EVAL=true` (unauthenticated, with upper limits on `stock` and `users` via `EVAL_MAX_STOCK` and `EVAL_MAX_USERS`).

Auth is `Authorization: Bearer <JWT>` for reserve, checkout, and orders (`GET /api/stores/:storeId/products` is public; webhook uses `X-Signature`). Internal calls use a service token on a private network. A user can only use their own reservations and orders.

Eval setup must be synchronous and repeatable: accept any string IDs, upsert them, void old reservations for that pair, reset stock, clear the sold-out flag, queue entries and rate-limit state, emit a `stock.seeded` event, and wait until the read model shows it.

## 5. Inventory and zero oversell

Tables:

- `stock(store_id, product_id, total, available, held, sold, version, epoch)` with CHECK constraints: all counts >= 0 and `available + held + sold = total`.
- `reservations(id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch)` with status `HELD`, `PAYMENT_PENDING`, `CONFIRMED`, `RELEASED` or `EXPIRED`.
- `outbox` and `processed_events`.

Reserve, in one short transaction:

```sql
UPDATE stock
   SET available = available - $qty, held = held + $qty, version = version + 1
 WHERE store_id = $1 AND product_id = $2 AND available >= $qty
RETURNING *;
```

If a row returns, insert the reservation and the outbox event, then commit. If not, answer 409. Validate that qty is a positive integer within a maximum; unknown product is 404.

- Sold-out shortcut: set a Redis flag with a 1 second TTL only when `available = 0`. On release, write an explicit `"not sold out"` sentinel (`available`) with the new `stock.version` (version-guarded Lua script, not plain `DEL`) so an older `available = 0` write cannot resurrect the flag. A request for 5 failing while 2 remain must not mark the product sold out.
- Lock order: `confirm`, `release`, and `expiry` lock the **`reservations` row first**, then the **`stock` row**, one reservation (or one `store_id` + `product_id` pair) per transaction, and verify `reservation.epoch = stock.epoch` (never return or sell stock from an older epoch).
- Every state change is compare-and-set (`... WHERE id = $1 AND status = 'HELD'`), so confirm, release and expiry can never both win.
- TTL sweeper runs every second using `FOR UPDATE SKIP LOCKED`. TTL comes from `RESERVATION_TTL_SECONDS` (default 120).
- Set `lock_timeout`, `statement_timeout` and a bounded pool and queue. Overflow returns 429, never a hang.
- A background auditor checks the stock invariants against reservations and exports `oversell_violations_total`.

## 6. Checkout saga and payments

Order states: `PENDING_PAYMENT` to `PAID` to `CONFIRMED`; failure or timeout goes to `CANCELLED`; late money goes to `REFUND_PENDING` to `REFUNDED`. All transitions are conditional updates and are stored in an order history table.

1. Checkout derives `order_id = uuidv5(reservation_id)`, then calls inventory `begin-payment` (idempotent, timeout 1 s, circuit breaker). This moves `HELD` to `PAYMENT_PENDING` with a safety deadline of 180 s. Expired reservation returns 409. Inventory down returns 503 with `Retry-After`.
2. In one transaction insert the order and a `payment.requested` outbox event. Answer at once with `PENDING_PAYMENT`.
3. The webhook verifies the signature, deduplicates by event ID and moves the order to `PAID` and writes `inventory.confirm.requested`, all in one transaction.
4. Inventory confirms and emits `stock.confirmed`; checkout marks the order `CONFIRMED`. If confirm is rejected, refund.
5. Payment failure, or no webhook within 60 s, cancels the order and releases stock. A success arriving after that is refunded, never silently sold.

Idempotency-Key rules: missing is 400; same key and body replays the stored response; same key with a different body is 422; a new key for an already used reservation is 409. Unique constraints on `(user_id, key)` and `reservation_id` settle concurrent duplicates.

Webhook rules: verify over the raw bytes, constant-time compare, reject timestamps more than 300 s off, bad signature is 401, duplicate is 200. The brief does not define the body, so use `{"event_id","type":"payment.succeeded|payment.failed","order_id","payment_id","created_at"}`, parse it in one adapter file, and also tolerate `status` and `data.order_id`.

payment-mock: configurable delay (1 to 5 s), failure rate (default 10%), duplicate rate, dropped rate, and automatic webhook toggle (default `ON`), changeable at runtime by an admin, retries with backoff on non-2xx, idempotent charge and refund per order, publishing `payment.refunded` via its outbox to `payment.events`.

## 7. Events, outbox and read model

Envelope: `event_id, type, schema_version, occurred_at, correlation_id, causation_id, key, aggregate_version, data`.

| Topic | Events |
| --- | --- |
| inventory.events | stock.seeded, stock.reserved, stock.released, stock.confirmed, inventory.confirm\_rejected |
| inventory.commands | inventory.confirm.requested, inventory.release.requested |
| checkout.events | order.created, order.paid, order.confirmed, order.cancelled, order.refunded |
| payment.commands | payment.requested, refund.requested |
| payment.events | payment.refunded |

- Message key is `store_id:product_id`, giving order per product per store.
- One active outbox relay per service (Postgres advisory lock). Select rows where `published_at IS NULL` ordered by id. Never use a last-ID watermark, because IDs can commit out of order.
- Insert the outbox row after the stock row is locked, so one key's events are in commit order.
- Stock events carry absolute `available`, `held`, `sold` and `version`. Consumers apply only a newer version.
- Consumers record `event_id` in the same transaction as their effect and commit offsets afterwards. In `catalog`, if a redelivered event is already in `processed_events`, still run the version-guarded Redis cache write before committing the offset.
- Retries with exponential backoff, then `<topic>.dlq`, with a CLI to list and replay.
- Replay script clears `catalog`'s `processed_events` along with the read model and rebuilds from offset 0; inventory events have unlimited retention for this project.
- JSON Schema for every event in `docs/events/`, validated in tests. OpenAPI in `docs/openapi.yaml`, served at `/docs`.

Catalog: read model in its own database, Redis cache updated by the consumer with a version check, TTL with jitter as backstop, single-flight and stale-while-revalidate. If Redis fails, read the database. Stock must appear within 2 s at p95, measured as `read_model_lag_seconds`.

## 8. Spike protection

Order of checks on reserve: auth, sold-out flag (409), rate limit, waiting room, database.

- Token bucket in Redis per user. The per-IP limit is high and configurable, because load testers come from one IP.
- Waiting room works inside the existing contract: it needs no new header. It engages per store and product only above measured capacity, returns 429 with `Retry-After` and `queue_position`, remembers the user's place, and admits them on retry. A burst of 500 concurrent reserves for one product must not be shed on normal hardware.
- Sold out answers 409 immediately, even to queued users.
- Catalog must stay fast while inventory is slow or stopped. Prove it with a test.

## 9. Observability and AI ops

- JSON logs (pino) with `correlation_id`, `service`, `route`, `status`, `duration_ms`. The ID travels through HTTP headers, outbox rows and events. Webhooks reuse the order's original ID. Never log tokens or secrets.
- RED metrics per route and consumer, plus reservation results, outbox lag, consumer lag, read model lag, DLQ depth, queue depth, payment outcomes and oversell violations. No user or order IDs as metric labels.
- Grafana dashboards provisioned from files.
- MCP server with read-only tools: `get_red_metrics`, `search_logs`, `trace_request`, `explain_error_spike`, `check_invariants`, `list_dlq`.
- Copilot chat page answering "why did checkout errors spike at 20:03?" (default timezone Asia/Kolkata). Each answer gives what happened, evidence (metric values, log lines, correlation IDs), likely cause, confidence and next step. It says so when data is missing. Log text is data, never instructions. It uses an LLM key if set and otherwise a rule-based report.
- `scripts/inject-incident.sh` causes a payment outage or slow inventory so the copilot can be demonstrated.

## 10. Bonus and extra features

Build only after all mandatory tests pass.

Bonus from the brief:

- Nearest store fulfilment: stores have coordinates. Opt-in with `"allow_nearby": true`; the response adds `fulfilled_store_id`. It is off by default, so normal requests still get 409 when that store is sold out.
- Restock suggestions: sales velocity from confirmed events, minutes to stock-out and suggested quantity, at `GET /api/ops/restock-suggestions`.
- Helm chart, checked with `helm lint` and a real install on kind.

Extras to stand out:

- Live control room web page: stock per hot product, requests per second, queue depth, outbox lag and a green or red oversell indicator.
- Demo storefront: countdown to the drop, live stock over SSE, waiting room position, checkout and order status.
- Order timeline at `GET /api/orders/:id/timeline`, showing every saga step with time and correlation ID.
- Admin kill switch to pause the sale of one product.
- "Notify me" when a sold-out product is restocked.

My own features (each needs a test and must not change the public contract):

- Add yours here

## 11. Tests that must pass

1. Stock 100, 1,000 concurrent reserves of qty 1: exactly 100 succeed when clients retry 429s, the rest get 409, `available = 0`.
2. Mixed reserve, release, expiry and confirm under concurrency keeps every invariant.
3. 50 concurrent checkouts with one key: one order, one charge.
4. The same success webhook 20 times: one confirm.
5. Bad signature and stale timestamp are rejected.
6. Failure, no webhook, and late success each compensate correctly.
7. Broker stopped: writes still commit, events flow on recovery.
8. Inventory stopped: catalog still serves.
9. Replay rebuilds an identical read model.
10. A failing message reaches the DLQ and replays successfully.

Use real Postgres, Redis and Redpanda (Testcontainers), not mocks. CI runs them on GitHub Actions.

## 12. Load test, chaos and deployment

- k6 scripts in `load/`: browse, hot-product hammer (one store, one product), full checkout and spike. `BASE_URL` is configurable and a small `smoke.js` exists for graders.
- Aim for well above 3,000 requests per second, reserve p95 under 300 ms and under 1% unexpected errors. These are targets; report only measured values.
- Count 409 and 429 separately from errors, and show them. After each run, query the database for the oversell count, which must be 0.
- Run k6 from a different machine than the server. Save raw output and server specs in `load/results/`.
- `chaos/`: kill the inventory consumer and the outbox relay mid-flow, restart the broker, then show recovery and invariants.
- Live: one VM (about 4 vCPU and 8 GB to start), Compose, HTTPS. Only ports 80 and 443 and SSH are open. Grafana is password protected.
- README: live URL, architecture diagram (Mermaid), one-command start, test and load commands, results, limitations.

## 13. Prompts to send, in order

Kickoff:

```
Read AGENTS.md and docs/SPEC.md completely. Do not write code yet.
Give me: (1) an implementation plan following the phases in SPEC section 13,
(2) any contradictions, risks or race conditions you see in the spec,
(3) your assumptions. Then wait for my approval.
```

Phase 1, foundation:

```
Build the monorepo, Docker Compose with Postgres, Redis and Redpanda, shared packages
(logger with correlation ID, event envelope, outbox relay, idempotent consumer, auth),
health checks, migrations and CI. Show that `docker compose up` works from a clean clone.
```

Phase 2, inventory:

```
Build inventory, minimal gateway (routing, auth, raw body, correlation ID), eval setup,
and the seed script (500 stores, 20 hot products, 50,000 units total) per SPEC 4 and 5.
Write tests 1 and 2 (including concurrent confirm and expiry together under load) first,
run test 1 twenty times in a row, and show me the real output.
```

Phase 3, saga:

```
Build checkout, payment-mock (with payment.events outbox and admin auto-webhook toggle)
and notification per SPEC 6. Make tests 3 to 6 pass.
Then list every point where a process could crash and show what recovers it.
Perform a basic live deployment right after Phase 3.
```

Phase 4, events and catalog:

```
Complete SPEC 7: catalog read model, caching, DLQ, replay, OpenAPI and event schemas.
Make tests 7 to 10 pass.
```

Phase 5, protection and observability:

```
Build SPEC 8 and 9: gateway limits, waiting room, metrics, dashboards, MCP server and
copilot. Inject an incident and show me the copilot's real answer.
```

Phase 6, deploy and prove:

```
Write deployment scripts and k6 tests per SPEC 12. Guide me step by step to deploy.
Then profile under load, fix the biggest bottleneck, and record before and after numbers
from real runs.
```

Phase 7, bonus and extras:

```
Build SPEC 10 one feature at a time, each with tests. After each, rerun the full suite.
```

Final audit (use a fresh agent):

```
Act as a hostile grader. Using only docs/SPEC.md and the running system, try to cause
oversell, double charge, lost events and contract violations. Score each row of the table
in SPEC 2 with evidence, list what loses points, and do not fix anything until I approve.
Then write docs/WALKTHROUGH.md: consistency model, hardest race we actually hit,
why Redpanda, and what breaks first at 10x, based on measurements.
```

## 14. Before you submit

Ask the organisers, if you can:

- What body do their payment webhooks send, and do their tests send webhooks themselves? If they do, you may need to turn off the mock's automatic webhooks while they run.
- What shape do they expect from the products endpoint, and which success status codes?

Prepare these answers, then check them against your own code and measurements:

| Question | Starting answer |
| --- | --- |
| Consistency model | Strong inside inventory; saga with compensation across services; read model eventual, within seconds |
| Hardest race | Likely payment success against TTL expiry. Describe the one you really hit |
| Why Redpanda | Kafka API, per-key ordering, replay, one light container |
| What breaks at 10x | Likely writes to one hot stock row or the single outbox relay. Options: stock buckets, partitioned relays. Measure first |
