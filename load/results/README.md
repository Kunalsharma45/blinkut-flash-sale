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
*(No live Sydney VM k6 runs have been performed yet — the agent did not load the live server. Run the commands above from Windows and commit the raw `*-live.txt` outputs plus DB oversell counts here.)*
