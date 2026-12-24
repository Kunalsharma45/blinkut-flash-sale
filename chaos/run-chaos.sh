#!/usr/bin/env bash
set -euo pipefail

# Runs live Compose chaos checks without exposing any database or broker host ports:
# 1. Restarts inventory replicas (consumer interruption)
# 2. Restarts checkout (outbox relay interruption)
# 3. Restarts Redpanda broker
# 4. Audits stock/reservation invariants in PostgreSQL (must be 0 violations)
#
# Usage:
#   COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./chaos/run-chaos.sh

COMPOSE_ARGS="${COMPOSE_ARGS:--f docker-compose.yml -f docker-compose.prod.yml}"

echo "=== 1. Restarting inventory consumer replicas ==="
# shellcheck disable=SC2086
docker compose ${COMPOSE_ARGS} stop inventory-1 inventory-2
sleep 3
# shellcheck disable=SC2086
docker compose ${COMPOSE_ARGS} start inventory-1 inventory-2

echo "=== 2. Restarting checkout outbox relay ==="
# shellcheck disable=SC2086
docker compose ${COMPOSE_ARGS} stop checkout
sleep 3
# shellcheck disable=SC2086
docker compose ${COMPOSE_ARGS} start checkout

echo "=== 3. Restarting Redpanda broker ==="
# shellcheck disable=SC2086
docker compose ${COMPOSE_ARGS} restart redpanda

echo "=== Waiting for services to recover ==="
sleep 10
# shellcheck disable=SC2086
docker compose ${COMPOSE_ARGS} ps

echo "=== 4. Auditing PostgreSQL oversell invariants ==="
# shellcheck disable=SC2086
docker compose ${COMPOSE_ARGS} exec -T inventory-1 node -e \
  "fetch('http://127.0.0.1:3001/internal/audit',{headers:{'x-service-token':process.env.INTERNAL_SERVICE_TOKEN}}).then(async r=>{const b=await r.json();console.log(JSON.stringify(b,null,2));if(!r.ok||b.oversell_violations_total!==0)process.exit(1);})"
