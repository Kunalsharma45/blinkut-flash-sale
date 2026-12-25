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
