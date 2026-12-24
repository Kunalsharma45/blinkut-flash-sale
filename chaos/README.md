# Blinkut Chaos Tests

- **Automated Testcontainers suite (runs in CI via `pnpm test:integration`):** [services/checkout/tests/integration/chaos.test.ts](../services/checkout/tests/integration/chaos.test.ts)
  1. Stops the `inventory` command consumer mid-flow, asserts `PAID` orders accumulate safely, restarts consumer, verifies all orders reach `CONFIRMED` and `oversell_violations_total === 0`.
  2. Stops the `checkout` outbox relay mid-flow, asserts writes commit with unpublished `outbox` rows, restarts relay, verifies queue drains to `0` and all orders reach `CONFIRMED`.
  3. Pauses/unpauses the real Redpanda broker container mid-flow (preserving Testcontainers' dynamic host port), submits remaining checkouts during outage, verifies recovery and zero invariant violations.
- **CI full-stack broker restart:** `.github/workflows/ci.yml` (`stack-smoke` job) also runs `docker compose restart redpanda` (fixed `redpanda:9092` DNS), executes `load/smoke.js` end-to-end afterwards, and asserts `oversell_violations_total === 0`.
- **Live Compose chaos script:** [chaos/run-chaos.sh](run-chaos.sh)
  ```bash
  COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./chaos/run-chaos.sh
  ```
