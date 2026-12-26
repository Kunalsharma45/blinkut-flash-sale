# Blinkut Load Test Results

All load tests must be executed from a **separate machine** than the server, with raw k6 stdout saved here alongside the server specifications. Never write unmeasured or estimated numbers.

## Target Server Specs (Live)
- **URL:** `https://blinkut-kunal.duckdns.org`
- **Cloud / Region:** AWS Sydney (`ap-southeast-2`)
- **Instance:** `m7i-flex.large` (2 vCPU, 8 GB RAM, 30 GB disk)
- **Stack:** Docker Compose (`docker-compose.yml` + `docker-compose.prod.yml`) + Caddy HTTPS

## Saving Raw Results
```powershell
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org load/smoke.js | Tee-Object load/results/smoke-live.txt
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org load/browse.js | Tee-Object load/results/browse-live.txt
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org load/hot-product.js | Tee-Object load/results/hot-product-live.txt
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org load/full-checkout.js | Tee-Object load/results/full-checkout-live.txt
k6 run -e BASE_URL=https://blinkut-kunal.duckdns.org load/spike.js | Tee-Object load/results/spike-live.txt
```

> **Note for single-IP load tests:** `gateway` defaults to `RATE_LIMIT_IP_CAPACITY=5000`, `RATE_LIMIT_IP_REFILL_PER_SEC=2000`. If you push above `2,000 req/s` from one client IP, excess requests will show up under `429 rate_limit (ip)`. Adjust those env vars temporarily in `.env` on the server if you want to measure raw backend capacity above 2,000 req/s from one IP, and restore them afterwards.

## Recorded Results

### Live AWS Sydney VM (`m7i-flex.large`, 2 vCPU, 8 GB RAM, 30 GB disk) — Load from India

- **Origin:** India → AWS Sydney (`ap-southeast-2`), single client IP (~`287–290 ms` baseline RTT across TLS).
- **Mock payment failure rate during these runs:** **10%** (`CANCELLED=11` out of `100` in `full-checkout`). The live server now uses **2%**.
- **Files:** [smoke-live.txt](smoke-live.txt), [browse-live.txt](browse-live.txt), [hot-product-live.txt](hot-product-live.txt), [full-checkout-live.txt](full-checkout-live.txt) (converted from UTF-16LE to UTF-8 verbatim; `spike-live.txt` not yet run).
- **Note on `Total HTTP requests` vs `200 + 409 + 429`:** k6's `http_reqs` includes the 1 `POST /api/eval/setup` call inside `setup()`, whereas `classifyResponse()` runs inside `default()`.

| Script | Total HTTP Reqs | Throughput | Overall p50 / p95 / max | Endpoint p95 | 200 OK | 409 Sold Out | 429 Shed | Unexpected Errors | Latency Threshold |
|---|---|---|---|---|---|---|---|---|---|
| `smoke.js` | `8` | `1.1 req/s` | `295.3` / `474.7` / `539.2 ms` | reserve `297.2 ms`, checkout `341.3 ms`, browse `286.9 ms` | `7` | `0` | `0` | `0` (`0.00%`) | **PASS** (`474.7 ms < 2000 ms`) |
| `browse.js` (`300 req/s`, `30s`, 500 stores) | `10641` | `265.3 req/s` | `287.3` / `361.9` / `996.7 ms` | browse `361.9 ms` | `10641` | `0` | `0` | `0` (`0.00%`) | **FAIL** (`blinkut_browse_duration p(95)=361.9 ms >= 300 ms`) |
| `hot-product.js` (`300 req/s`, `20s`, stock `500`, users `1000`) | `7273` | `220.4 req/s` | `290.0` / `1900.5` / `2630.9 ms` | reserve `1900.6 ms` | `500` | `6772` | `0` | `0` (`0.00%`) | **FAIL** (`blinkut_reserve_duration p(95)=1900.6 ms >= 300 ms`) |
| `full-checkout.js` (`100` orders, stock `100`, VUs `20`) | `480` | `17.6 req/s` | `291.0` / `429.9` / `1011.3 ms` | reserve `399.5 ms`, checkout `547.9 ms`, terminal `6068.1 ms` | `479` | `0` | `0` | `0` (`0.00%`) | **FAIL** (`blinkut_reserve_duration p(95)=399.5 ms >= 300 ms`) |

- **`hot-product.js` client oversell check:** `PASS (500 <= 500 stock)`.
- **`full-checkout.js` order outcomes (10% mock failure rate):** `CONFIRMED=89`, `CANCELLED=11`, `REFUNDED=0`, `STILL_PENDING=0`.
- **Thresholds that failed (3 of 4 scripts):** `browse.js` (`361.9 ms` vs `300 ms`), `hot-product.js` (`1900.6 ms` vs `300 ms`), and `full-checkout.js` (`399.5 ms` vs `300 ms`). All runs had **`0` (`0.00%`) unexpected errors** and **`0` HTTP `429` sheds**. (Note: DB oversell audit count was not included in the uploaded `*-live.txt` files; always record it alongside future runs.)

### Live AWS Sydney VM — Same-Region Load (Second Sydney EC2 Instance)

All 8 raw k6 outputs committed **unchanged**:
- **Before browse fix (`5780441`):** [sydney-browse-500.txt](sydney-browse-500.txt), [sydney-browse-1000.txt](sydney-browse-1000.txt), [sydney-hot-500.txt](sydney-hot-500.txt), [sydney-hot-1000.txt](sydney-hot-1000.txt)
- **After browse fix (`5780441` deployed live):** [sydney-browse-1000-after.txt](sydney-browse-1000-after.txt), [sydney-browse-2000.txt](sydney-browse-2000.txt), [sydney-hot-1000-after.txt](sydney-hot-1000-after.txt), [sydney-hot-1000-rerun.txt](sydney-hot-1000-rerun.txt)

| Run / File | Total HTTP Reqs | Throughput | Overall p50 / p95 / max | Endpoint p95 | 200 OK | 409 Sold Out | 429 Shed | Unexpected Errors | Latency Threshold |
|---|---|---|---|---|---|---|---|---|---|
| `sydney-browse-500.txt` (`500 req/s`, `30s`, before) | `17644` | `441.1 req/s` | `20.8` / `277.9` / `1878.2 ms` | browse `277.9 ms` | `17644` | `0` | `0` | `0` (`0.00%`) | **PASS** (`277.9 ms < 300 ms`) |
| `sydney-browse-1000.txt` (`1000 req/s`, `30s`, before) | `21511` | `537.8 req/s` | `509.5` / `1013.6` / `15584.8 ms` | browse `1013.6 ms` | `21403` | `0` | `0` | `108` (`0.50%`) | **FAIL** (`blinkut_browse_duration`) |
| `sydney-browse-1000-after.txt` (`1000 req/s`, `30s`, **after**) | `35178` | `879.4 req/s` | `16.0` / `264.8` / `1211.8 ms` | browse `264.8 ms` | `35178` | `0` | `0` | `0` (`0.00%`) | **PASS** (`264.8 ms < 300 ms`) |
| `sydney-browse-2000.txt` (`2000 req/s`, `30s`, **after**) | `38409` | `960.2 req/s` | `883.9` / `1487.2` / `2407.7 ms` | browse `1487.2 ms` | `38409` | `0` | `0` | `0` (`0.00%`) | **FAIL** (`blinkut_browse_duration`) |
| `sydney-hot-500.txt` (`500 req/s`, `30s`, before) | `17321` | `432.9 req/s` | `1.5` / `338.7` / `2413.9 ms` | reserve `338.8 ms` | `500` | `16820` | `0` | `0` (`0.00%`) | **FAIL** (`blinkut_reserve_duration`) |
| `sydney-hot-1000.txt` (`1000 req/s`, `30s`, before) | `33345` | `825.2 req/s` | `7.4` / `275.7` / `3454.5 ms` | reserve `275.8 ms` | `500` | `32844` | `0` | `0` (`0.00%`) | **PASS** (`275.8 ms < 300 ms`) |
| `sydney-hot-1000-after.txt` (`1000 req/s`, `30s`, **after**) | `32885` | `818.4 req/s` | `6.4` / `1329.3` / `4758.4 ms` | reserve `1329.4 ms` | `500` | `31625` | `759` (`waiting_room: 759`) | `0` (`0.00%`) | **FAIL** (`blinkut_reserve_duration`) |
| `sydney-hot-1000-rerun.txt` (`1000 req/s`, `30s`, **after**) | `33239` | `821.4 req/s` | `6.2` / `517.9` / `3210.1 ms` | reserve `518.0 ms` | `500` | `32738` | `0` | `0` (`0.00%`) | **FAIL** (`blinkut_reserve_duration`) |

- **Oversell audit & untested target:** All hot-product runs passed client oversell check (`500 <= 500 stock`), and the **server oversell audit after the `1,000/s` runs was `0`**. **`3,000 req/s` was not tested.**
- **Post-fix browse gain:** At `1,000 req/s` target, `browse` improved from `537.8 req/s` / `p50=509.5 ms` / `p95=1013.6 ms` / `108` errors (`0.50%`) to **`879.4 req/s` / `p50=16.0 ms` / `p95=264.8 ms` / `0` errors (`PASS`)**, with no VU cap warning. At `2,000 req/s` target, it topped out at `960.2 req/s` (`p95=1487.2 ms`, `0` errors, hit `1000` active VUs).
- **Worse hot-product p95 after fix:** `sydney-hot-1000-after.txt` (with `1000` maxVUs) spiked to reserve **`p95=1329.4 ms`** (`max=4758.4 ms`, `759` waiting-room `429`s, `p50=6.4 ms`), and `sydney-hot-1000-rerun.txt` (with `600` maxVUs, `0` `429`s) still measured reserve **`p95=518.0 ms`** (`max=3210.1 ms`, `p50=6.2 ms`) — both worse than the pre-fix `sydney-hot-1000.txt` reserve `p95=275.8 ms`, even though median (`p50`) dropped slightly (`7.4 → 6.2–6.4 ms`) and throughput stayed near `~820 req/s`.
- **VU cap warnings:** `sydney-browse-1000.txt` hit `400` active VUs; `sydney-hot-1000.txt` and `sydney-hot-1000-rerun.txt` hit `600` active VUs; `sydney-hot-1000-after.txt` and `sydney-browse-2000.txt` hit `1000` active VUs.
- **What caused the `108` errors in pre-fix `sydney-browse-1000.txt`:** That file does not record individual HTTP status codes because the old `load/lib/common.js` collapsed all non-`200/409/429` outcomes into `blinkut_unexpected_errors` (now broken out by `503/502/504/500/404/net(0)/other`). Because `429` was `0` (not the `5 s` gateway queue timeout) and `max=15584.8 ms` sits directly above `UPSTREAM_TIMEOUT_MS=15000`, the evidence strongly points to upstream timeouts returning `503 upstream_unavailable` when `catalog` saturated the 2-vCPU VM. All 4 post-fix runs had `0` errors across every category (`503=0, 502=0, 504=0, 500=0, 404=0, net/timeout(0)=0, other=0`).
- **Root bottleneck found:** Unlike `hot-product` (`~820–825 req/s`, `p50=6.2–7.4 ms` via one Redis sold-out check), every `catalog` browse hit previously executed `1 GET` + **`20 HGET` pipelined calls** + **`21 JSON.parse()`** + **`1 JSON.stringify()`** plus a 5-second SWR Postgres refresh across 500 stores.

### Local Browse Benchmark — Before vs After (1 Gateway + 1 Catalog, Redis 8, Postgres 18, `logLevel: silent`, 64 conc, 8s)

| Scenario | Throughput | p50 / p95 / max | Redis Calls | Calls/Req |
|---|---:|---|---|---:|
| **BEFORE** `uniform_500_stores` | `1,337.9 req/s` | `39.49` / `92.54` / `165.55 ms` | `214,400 HGET`, `10,720 GET`, `500 SET` | `21.05` |
| **AFTER** `uniform_500_stores` (catalog raw JSON only, `gw_cache=0ms`) | `2,355.6 req/s` | `23.25` / `46.25` / `152.96 ms` | `18,961 GET` (`0 HGET`, `0 SET`) | `1.00` |
| **AFTER** `uniform_500_stores` (catalog + `gw_cache=1000ms`, run 1 / run 2) | `6,384.8` / `6,947.0 req/s` | `7.53/26.40` / `7.11/23.36 ms` | `3,585` / `3,716 GET`, `2 SET`, `2 EVAL` | `0.07` |
| **BEFORE** `hot_1_store` | `1,806.2 req/s` | `33.73` / `48.86` / `93.52 ms` | `289,840 HGET`, `14,492 GET`, `2 SET` | `21.00` |
| **AFTER** `hot_1_store` (catalog + `gw_cache=1000ms`, run 1 / run 2) | `9,794.2` / `9,146.6 req/s` | `6.15/9.62` / `6.38/11.13 ms` | `8 GET` (`1/s`) | `0.0001` |

*(Local desktop micro-benchmarks with `logLevel: silent` — NOT live Sydney VM numbers.)*
