# Blinkut Flash Sale — Submission

## Links (Verified 2026-12-24)

| Item | URL | Status |
| --- | --- | --- |
| Live base URL | https://blinkut-kunal.duckdns.org | Running (AWS Sydney, `m7i-flex.large`, 2 vCPU, 8 GB RAM, Docker Compose + Caddy HTTPS) |
| Repository | https://github.com/Kunalsharma45/blinkut-flash-sale | HTTP `200` |
| API Docs (OpenAPI 3.1) | https://blinkut-kunal.duckdns.org/docs | HTTP `200` |
| OpenAPI YAML | https://blinkut-kunal.duckdns.org/openapi.yaml | HTTP `200` |
| Health Check | https://blinkut-kunal.duckdns.org/health/ready | HTTP `200` |

## Public Endpoints

- `GET /api/stores/:storeId/products` (public)
- `POST /api/cart/reserve` (`Authorization: Bearer <JWT>`)
- `POST /api/checkout` (`Authorization: Bearer <JWT>`, `Idempotency-Key`)
- `GET /api/orders/:id` (`Authorization: Bearer <JWT>`)
- `POST /api/payments/webhook` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(PAYMENT_WEBHOOK_SECRET, "<t>.<raw body>")>`)
- `POST /api/eval/setup` (unauthenticated behind `ENABLE_EVAL=true`, with `EVAL_MAX_STOCK` and `EVAL_MAX_USERS` limits)

> Note: `PAYMENT_WEBHOOK_SECRET`, DB/Redis passwords, JWT secret, internal service token, Grafana password, and copilot auth password are stored only in the untracked server `.env` (never committed to git).

## Observability & AI Ops (HTTPS Only, Password Protected)

- Grafana dashboards: `https://blinkut-kunal.duckdns.org/grafana/` (password via `GRAFANA_ADMIN_PASSWORD` in `.env`)
- Ops Copilot chat UI: `https://blinkut-kunal.duckdns.org/ops/` (basic auth via `OPS_COPILOT_PASSWORD` in `.env`)
- Internal `/metrics`, `/internal/*`, and `/admin/*` endpoints are kept strictly on the private Docker network and are not exposed publicly.

## Bonus Features (Verified Live)

- **Restock suggestions** (`GET /api/ops/restock-suggestions` and `/ops/` table, Basic Auth protected, derived strictly from `stock.confirmed` events in `catalog_db`): verified live on `https://blinkut-kunal.duckdns.org` with `10` confirmed sales producing `available=5`, `minutes_to_stockout=30`, `suggested_qty=5`.

## Key Documents & Live Contract Check (2026-12-26)

- [README.md](../README.md) — setup, `.env.example`, placeholder test logins, feature status, and AI usage log
- [ARCHITECTURE.md](../ARCHITECTURE.md) — Mermaid diagrams, all 5 DB schemas, Redis keyspace, Redpanda topics, consistency model, and trade-offs
- [docs/WALKTHROUGH.md](WALKTHROUGH.md) — plain-English system walkthrough
- [load/results/README.md](../load/results/README.md) — India → Sydney and Sydney → Sydney k6 results (raw files unchanged)
- **Live contract & signed webhook check (`2026-12-26`):** `GET /health/ready` (`200`), `GET /docs` (`200`), `GET /openapi.yaml` (`200`), `GET /metrics` / `/internal/audit` / `/admin/config` (`404`), `GET /ops/` unauth (`401`), `GET /grafana/api/health` (`200`), `POST /api/eval/setup` (`200`), `GET /api/stores/:id/products` (`200`, exact schema), `POST /api/cart/reserve` (no auth `401`, valid `200`, insufficient `409`), `POST /api/checkout` (no `Idempotency-Key` `400`, valid `200`, replay `200` same ID, diff body `422`), `POST /api/payments/webhook` (bad sig `401`, stale ts `401`, valid signed `200`, duplicate `200`), `GET /api/orders/:id` (`CONFIRMED`, wrong user `403`).
