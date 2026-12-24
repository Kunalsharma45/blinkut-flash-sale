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
- **Status / root cause:** **Still unproven** without packet capture — do not classify as strictly client-side. It clusters on Run 01–02 right after pre-opening 500–1,000 raw TCP sockets across the Windows host <-> Docker Desktop TCP proxy <-> `gateway-1`, and `replicas` sums to `< 1000` / `< 500` on those runs. Re-test on the Linux live VM in Phase 3/6 and update with evidence.

## 2. Slow checkout end-to-end throughput (`24–33 ops/s`) on single-box hot-product bursts

- **Observed (`services/catalog/tests/integration/throughput.test.ts` P3, 2,000 checkouts → `CONFIRMED` on 1 hot stock row):**
  - Phase 4.5 (`16` concurrent `payment-mock` webhook workers): **`83,440ms` (`24 ops/s`)**, `retries_503 = 0`.
  - Phase 4.5 sequential webhook delivery (`task-1149`, interrupted later): **`59,722ms` (`33 ops/s`)**.
  - Phase 5 (`task-1404`, `16` concurrent workers + consumer metrics callbacks): **`64,103ms` (`31 ops/s`)**, **`retries_503 = 79`** (recovered cleanly on retry).
- **Probable causes (to be profiled in Phase 6 on multi-vCPU Linux):**
  - All 2,000 checkouts contended on **one hot `stock` row** inside a single Testcontainers Postgres instance shared with `checkout`, `payment-mock`, `inventory`, `catalog`, and `notification`.
  - Each checkout crosses multiple hops synchronously/asynchronously (`reserve` → `begin-payment` → `orders` tx → `outbox` → Redpanda → `payment-mock` → `pending_webhooks` polling → `gateway` HMAC webhook → `checkout` tx → `outbox` → Redpanda → `inventory` confirm → `outbox` → Redpanda → `checkout` `CONFIRMED`).
  - `16` concurrent webhook workers worsened single-row contention compared to sequential delivery on the single-host test box.
  - Note: `inventory` and `checkout` consumers currently process one row inside the batch transaction (unlike `catalog`'s coalesced `UNNEST` `batchHandler`).
- **Data correctness impact:** None (`0` oversell, `0` duplicate charges, `2,000/2,000` reached `CONFIRMED`).
- **Next step:** Profile per-hop latency under k6 on the AWS VM in Phase 6 before changing webhook worker concurrency or adding batched `confirm`/`order` handlers.
