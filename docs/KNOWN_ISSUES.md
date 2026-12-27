# Blinkut Known Issues

Open issues observed during testing whose root cause is not yet conclusively proven.

## 1. Intermittent `read ECONNRESET` on early runs of 500/1,000-way bursts against Docker Desktop

- **Observed:**
  - `run-test1-20x.mjs` (first run after per-key serializer, before `err_detail` logging): Run `01/20` reported `ok=100 409=877 429_retries=0 err=23 replicas={"inventory-2":489,"inventory-1":488}`; Runs `02/20`–`20/20` passed with `err=0`.
  - `run-test1-20x.mjs` (follow-up 20 runs, with `err_detail` logging): `20/20` passed with `err=0`.
  - `run-test1-20x.mjs` (50-run reproduction, 50,000 requests total):
    - Run `01/50`: `ok=100 409=899 429_retries=0 err=1 err_detail={"-1:read ECONNRESET":1} client_peak=1000 srv_peak=128+128 avail=0 held=100 sold=0 viol=0 shed_causes={} replicas={"inventory-2":499,"inventory-1":500}`.
    - Runs `02/50`–`50/50`: all 49 passed with `err=0`.
  - `task-585` (after adding bounded gateway queue, `5000ms` queue timeout):
    - `run-burst-500-20x.mjs`: Run `01/20` reported `ok=100 409=392 429=0 err=8 replicas={"inventory-2":246,"inventory-1":246}`; Runs `02/20`–`20/20` passed with `429=0 err=0`.
    - `run-test1-20x.mjs`: Run `01/20` had `err=94 err_detail={"-1:read ECONNRESET":94}` (`replicas=452+454`), Run `02/20` had `err=16 err_detail={"-1:read ECONNRESET":16}` (`replicas=493+491`); Runs `03/20`–`20/20` passed with `err=0`.
- **Server logs checked across all 4 containers (`gateway-1`, `gateway-2`, `inventory-1`, `inventory-2`):**
  - During the 50-run reproduction: **0 warnings, 0 errors, 0 HTTP 5xx** across all 4 containers.
  - During `task-585`: **0 errors, 0 HTTP 5xx** across all 4 containers; `gateway-1` logged only expected `gateway_upstream_shed_429` (`queue_error: "OVERFLOW"`) warnings during the 1,000-way burst.
- **Data correctness impact:** None (`available=0`, `held=100`, `sold=0`, `oversell_violations_total=0` on every run).
- **Mitigation applied:** Set `keepAliveTimeout = 65_000` and `headersTimeout = 66_000` on `gateway` and `inventory` servers (above Node's 5s default) so idle pre-opened connections are not closed during `eval/setup`.
- **Status / root cause:** **Still unproven** without packet capture — do not classify as strictly client-side. It clusters on Run 01–02 right after pre-opening 500–1,000 raw TCP sockets across the Windows host <-> Docker Desktop TCP proxy <-> `gateway-1`, and `replicas` sums to `< 1000` / `< 500` on those runs. Not yet re-tested with packet capture on the Linux live VM.

## 2. Slow checkout end-to-end throughput (`24–33 ops/s`) on single-box hot-product bursts

- **Observed (`services/catalog/tests/integration/throughput.test.ts` P3, 2,000 checkouts → `CONFIRMED` on 1 hot stock row):**
  - Phase 4.5 (`16` concurrent `payment-mock` webhook workers): **`83,440ms` (`24 ops/s`)**, `retries_503 = 0`.
  - Phase 4.5 sequential webhook delivery (`task-1149`, interrupted later): **`59,722ms` (`33 ops/s`)**.
  - Phase 5 (`task-1404`, `16` concurrent workers + consumer metrics callbacks): **`64,103ms` (`31 ops/s`)**, **`retries_503 = 79`** (recovered cleanly on retry).
  - Later local run on `5780441` (measured before `27b4b08`): **`42,727ms` (`47 ops/s`)**, `retries_503 = 0` (vs **`12,710ms` / `157 ops/s`** on CI `ubuntu-latest` run `51563545946`).
- **Probable causes (not yet profiled per hop on multi-vCPU Linux):**
  - All 2,000 checkouts contended on **one hot `stock` row** inside a single Testcontainers Postgres instance shared with `checkout`, `payment-mock`, `inventory`, `catalog`, and `notification`.
  - Each checkout crosses multiple hops synchronously/asynchronously (`reserve` → `begin-payment` → `orders` tx → `outbox` → Redpanda → `payment-mock` → `pending_webhooks` polling → `gateway` HMAC webhook → `checkout` tx → `outbox` → Redpanda → `inventory` confirm → `outbox` → Redpanda → `checkout` `CONFIRMED`).
  - `16` concurrent webhook workers worsened single-row contention compared to sequential delivery on the single-host test box.
  - Note: `inventory` and `checkout` consumers currently process one row inside the batch transaction (unlike `catalog`'s coalesced `UNNEST` `batchHandler`).
- **Data correctness impact:** None (`0` oversell, `0` duplicate charges, `2,000/2,000` reached `CONFIRMED`).
- **Next step:** Profile per-hop latency under k6 on the AWS VM before changing webhook worker concurrency or adding batched `confirm`/`order` handlers.

## 3. Additional Code & Load Review Findings (2026-12-27)

Deferred intentionally before the submission deadline to avoid risky changes:

- **Post-`5780441` hot-product `p95` regression:** `sydney-hot-1000-after.txt` (`1000` maxVUs, `759` waiting-room `429`s) hit reserve `p95=1329.4 ms` and `sydney-hot-1000-rerun.txt` (`600` maxVUs, `0` `429`s) hit `p95=518.0 ms`, worse than pre-fix `sydney-hot-1000.txt` (`p95=275.8 ms`), despite `p50` improving (`7.4 → 6.2–6.4 ms`). Not yet profiled on the 2-vCPU VM. All saved load test numbers predate the recovery change (`27b4b08`), and **`3,000 req/s` is not tested**.
- **Consumer exit-on-fatal tradeoff during long broker outages:** `IdempotentConsumer` now exits with code `1` in `NODE_ENV=production` if `consumeLoop` throws or ends unexpectedly (so Docker restarts dead consumers instead of leaving silent zombies). During an extended Redpanda outage, services with consumers will restart with Docker backoff until Redpanda returns.
- **Single-point-of-failure dependencies:** `checkout` calls `http://inventory-1:3001` directly for synchronous `begin-payment` (no load balancer to `inventory-2`); `checkout`, `payment-mock`, and `notification` run single replicas; single Postgres instance and single Redpanda broker (no multi-AZ HA).
- **Orders stuck in `PAID` or `REFUND_PENDING`:** Previously unrecovered without manual DLQ replay. Merged on `main` (`27b4b08`, PR #1) and deployed, `checkout` migration `003_order_recovery.sql` adds `recovery_attempts`/`next_recovery_at` and a `FOR UPDATE SKIP LOCKED` recovery sweeper (`ORDER_RECOVERY_AGE_MS=30000`, exponential backoff `15–120 s`, stops after `8` attempts and logs `checkout_order_recovery_exhausted`). Recovery is **integration-tested; a separate consumer-kill test used `chaos/kill-consumer.sh` (all 20 orders ended `REFUNDED`, max 1 refund per order, 0 oversell), but NOT triggered live**. Orders that still exhaust all `8` attempts remain in `PAID` or `REFUND_PENDING` for operator investigation and DLQ replay (`docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile tools run --rm dlq list`; **DLQ replay is not tried live**).
- **`outbox.ts` advisory-lock drop window (at-least-once):** if the advisory-lock socket drops between checking `this.hasLock` and `producer.send()`, two relays can briefly emit duplicate events. Safe because all consumers deduplicate via `processed_events`.
- **Stale `waiting_room_queue_depth` gauge & single-gateway `eval/setup` invalidation:** the queue depth gauge updates only during `/api/cart/reserve` requests; `POST /api/eval/setup` invalidates `store_id` only on the gateway replica that served it (the peer replica refreshes within `GATEWAY_BROWSE_CACHE_TTL_MS <= 1000 ms`).
- **Legacy waiting-room entries across rolling deploy:** any `:queue` member written before `:queue_seen` existed expires naturally within the `60 s` queue TTL (or immediately on `eval/setup`).
- **Unused `CATALOG_SWR_MS` env var:** still parsed in `services/catalog/src/config.ts` for env compatibility after `5780441` replaced the 5 s SWR loop with raw pre-serialized JSON caching (`30–40 s` jittered TTL + active invalidation).
- **Per-request `pino` JSON logging overhead:** every `200 OK` writes a JSON line on both `gateway` and `catalog`, consuming CPU/I/O on the 2-vCPU VM at `1,000+ req/s`.
- **Readiness checks do not probe Kafka:** `/health/ready` checks Postgres and Redis on `inventory`; Postgres on `checkout`, `catalog`, `payment-mock`, and `notification`; `inventory` `/health/live` on `gateway`; and no external dependencies on `ops-copilot` — so transient broker blips do not fail HTTP readiness while outbox buffering runs. Dead consumer streams now trigger container restart in production via `IdempotentConsumer` (`exitOnFatal`, `1d6dc4a`).
- **Published demo logins in `README.md`:** read-only Grafana `judge` login and Ops Copilot demo login are intentionally published per owner approval for grading; rotate them after evaluation.
