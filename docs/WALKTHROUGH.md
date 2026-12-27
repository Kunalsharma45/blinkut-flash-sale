# Blinkut Flash Sale — Plain-English Walkthrough

This guide explains how Blinkut works in simple English, without jargon where it is not needed. You can use it to walk someone through the system in about 5 minutes.

## What Problem Does It Solve?

Imagine 500 neighborhood stores dropping 50,000 units of popular festival items at 8:00 PM. Everyone taps **Buy** at once. Last year's design had three big problems:

1. **Overselling** — two people bought the last item because stock checks were not strict.
2. **Checkout crashes** — slow or failing payment calls piled up and knocked the API over.
3. **Stale app stock** — shelves sold out, but the app still showed items available for minutes.

Blinkut fixes all three by making **PostgreSQL the only boss of stock**, separating **browsing** from **buying**, and passing updates through a **durable event log (Redpanda)**.

---

## Follow One Order Step by Step

1. **Browse (`GET /api/stores/:storeId/products`)**
   - Public (no login needed).
   - Goes to `gateway` → short `≤ 1 s` in-memory cache (combines identical concurrent requests) → `catalog` → single Redis lookup returning ready-made JSON.
   - `catalog` **never** calls `inventory` directly, so browsing stays fast even if checkout or inventory is slow or stopped.

2. **Reserve (`POST /api/cart/reserve`)**
   - Checks happen in strict order:
     1. Valid login token (`401` if missing/bad).
     2. Is it already marked sold out in Redis? (`409` immediately, even for queued users.)
     3. Rate limits (per user, plus a high per-IP cap so test traffic from one IP is not unfairly blocked).
     4. Waiting room per store + product — **only kicks in above capacity (`600`)**. Users keep their spot on retry, with no extra headers needed; idle queued users who stop retrying are pruned after `15 s` (`queue_seen` heartbeat TTL).
     5. `inventory` DB transaction: subtracts from `available`, adds to `held`, saves the reservation, and records a `stock.reserved` event in the **same transaction** (outbox).
   - If not enough stock is left, it returns `409`. Because Postgres checks `available >= qty` atomically, two buyers can **never** grab the last unit.

3. **Checkout (`POST /api/checkout`)**
   - Requires a login token and an `Idempotency-Key`.
   - Re-sending the same key returns the exact same order (`200`). Re-sending the same key with a different body returns `422`.
   - Marks the reservation `PAYMENT_PENDING` (180 s safety timer), saves the order as `PENDING_PAYMENT`, and writes `payment.requested` to `checkout`'s outbox. Returns right away — no waiting on the payment provider.

4. **Payment & Webhook (`POST /api/payments/webhook`)**
   - `payment-mock` records the charge and saves a **pending webhook** in its own database so nothing is lost if it restarts.
   - After a simulated 1–5 s delay, it signs the exact raw JSON body with HMAC-SHA256 (`X-Signature`) and calls the gateway.
   - Gateway forwards the **exact untouched bytes** to `checkout`.
   - `checkout` rejects bad signatures and timestamps older than 5 minutes (`401`), ignores duplicates (`200`), moves the order to `PAID`, and sends `inventory.confirm.requested`.

5. **Confirm (Happy Path)**
   - `inventory` locks the **reservation first, then stock** (prevents deadlocks), checks the `epoch` (so old reset holds cannot touch new stock), moves `held` → `sold`, marks the reservation `CONFIRMED`, and emits `stock.confirmed`.
   - `checkout` marks the order `CONFIRMED`.
   - `notification` records the notification.
   - `catalog` updates the store listing **and** logs the sale in `stock_sales_events` for restock suggestions.

6. **When Payment Fails, Times Out, or Arrives Late**
   - **Failed payment or no webhook within 60 s:** `checkout` cancels the order, asks `inventory` to release the stock back to `available`, and sends `payment.void.requested` to `payment-mock`.
   - **If `payment-mock` had already charged the card (lost webhook):** it automatically refunds once (`payment.refunded`) instead of keeping the money.
   - **If `payment-mock` had not charged yet:** it saves a `VOIDED` tombstone and refuses to charge later.
   - **If a late success webhook arrives after cancel:** it triggers a refund, never a silent oversell.

---

## What Happens When Something Breaks?

- **Redpanda (broker) restarts:** Purchases still commit safely to PostgreSQL's `outbox` table. When Redpanda comes back, the outbox relay sends the waiting events and everything catches up.
- **`inventory` stops:** `catalog` still serves product pages from Redis or its own `catalog_db`.
- **`checkout` restarts mid-payment:** `payment-mock` retries saved webhooks (`~26 s` retry window with backoff) until `checkout` is back.
- **Stuck `PAID` or `REFUND_PENDING` orders (lost confirm command, `stock.confirmed`, or `payment.refunded`):** A `checkout` recovery sweeper (`ORDER_RECOVERY_AGE_MS=30000`, exponential backoff `15–120 s`, stops after `8` attempts and logs `checkout_order_recovery_exhausted`) re-sends `inventory.confirm.requested` or `refund.requested` through the outbox. `inventory` replies with `inventory.already_confirmed` (no stock change, no double-counted sale in `catalog`) if already confirmed for that order, and `payment-mock` re-emits `payment.refunded` with the same `refund_id` (no second refund). **This recovery is integration-tested and deployed (`27b4b08`), but NOT triggered live.**
- **Consumer crashes or hangs:** In production, if a consumer stream dies unexpectedly, `IdempotentConsumer` exits with code `1` so Docker restarts it (`1d6dc4a`). In our local kill test (`chaos/kill-consumer.sh`, saved in [kill-consumer-output.txt](../chaos/kill-consumer-output.txt)), **all 20 orders ended `REFUNDED`**, with at most 1 refund per order and `0` oversell violations.
- **Bad message / bug in a consumer:** Retries with backoff, then moves to `<topic>.dlq`. Operators inspect and replay it with `scripts/dlq.ts` or the containerized `dlq` tool on the Compose network (`--profile tools run --rm dlq ...`). **DLQ replay has not been tried live.**
- **Corrupted cache or read model:** Offset-0 replay clears `products_read_model`, `processed_events`, and `stock_sales_events`, then rebuilds everything identically from `inventory.events` (infinite retention).
- **Server reboots:** All 17 long-running containers use `restart: unless-stopped`.

---

## How We Monitor & Debug It

- **Structured JSON logs (`pino`)** carry one `correlation_id` across HTTP, outbox rows, events, and webhooks (tokens/secrets redacted).
- **Prometheus + Grafana** track request rate/errors/latency, outbox lag, consumer lag, read-model lag, DLQ depth, waiting-room depth, and `oversell_violations_total`.
- **Loki + Alloy** collect container logs with `72 h` retention sized for the 30 GB disk.
- **Ops Copilot (`/ops/`)** is a read-only chat assistant (works with or without an LLM key) with 6 MCP tools that explains spikes in plain English using `-2m` to `+5m` windows in `Asia/Kolkata`, ignoring healthy `200s` and `/health` noise.
- **Restock Suggestions (`/ops/` table & `GET /api/ops/restock-suggestions`)** turn recent `stock.confirmed` sales into sales/min, minutes to stock-out, and suggested restock quantity. (Verified live: `10` sales → `available=5`, `minutes_to_stockout=30`, `suggested_qty=5`.)

---

## Key Numbers & Honest Limits

- **Zero oversell** across every concurrency test, chaos test, and live load run.
- **Same-region Sydney load tests** (2 vCPU, 8 GB VM; **all saved load numbers were measured before the order recovery change `27b4b08`**):
  - `browse` at `500 req/s` target (before browse fix): **`441.1 req/s`**, `p50=20.8 ms`, `p95=277.9 ms`, `0` errors (`PASS`).
  - `browse` at `1,000 req/s` target (before → after `5780441`): improved from **`537.8 req/s`**, `p95=1013.6 ms`, `108` errors (`0.50%`, hit `400` VU cap) to **`879.4 req/s`**, `p50=16.0 ms`, **`p95=264.8 ms`**, `0` errors (`PASS`). At `2,000 req/s` target after the fix, it reached **`960.2 req/s`**, `p95=1487.2 ms`, `0` errors (`FAIL`, hit `1000` VU cap).
  - `hot-product` at `1,000 req/s` target: before `5780441` it measured **`825.2 req/s`**, `p50=7.4 ms`, `p95=275.8 ms`, `0` errors, `500/500` sold (`PASS`). After `5780441`, `p95` worsened to **`1329.4 ms`** (`759` waiting-room `429`s, `1000` VU cap) and **`518.0 ms`** on rerun (`0` `429`s, `600` VU cap), both **`FAIL`** on latency. Server oversell audit after the `1,000/s` runs was **`0`**.
- **Not tested / not tried live:** **`3,000 req/s` is not tested**, **stuck-order recovery (`27b4b08`) is not triggered live**, and **DLQ replay is not tried live**.
- **Main limits:** single VM (single Postgres, single Redpanda broker, no multi-AZ HA), single-replica `checkout`/`payment-mock`/`notification`, `checkout` calling `inventory-1` directly, checkout end-to-end throughput depends on hot-row contention (`47 ops/s` local on `5780441` / `157 ops/s` CI), and India → Sydney runs were bounded by `~287–290 ms` cross-continent RTT.
