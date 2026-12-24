#!/usr/bin/env bash
set -euo pipefail

# Injects a temporary reversible incident for demonstrating the Ops Copilot & Grafana dashboards.
# Usage:
#   ./scripts/inject-incident.sh payment-outage [seconds]
#   ./scripts/inject-incident.sh slow-inventory [seconds]
#
# For production Compose overlay:
#   COMPOSE_ARGS="-f docker-compose.yml -f docker-compose.prod.yml" ./scripts/inject-incident.sh payment-outage 45

MODE="${1:-payment-outage}"
DURATION="${2:-45}"
COMPOSE_ARGS="${COMPOSE_ARGS:--f docker-compose.yml}"

timestamp_pair() {
  local utc ist
  utc="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  ist="$(TZ=Asia/Kolkata date '+%Y-%m-%d %H:%M:%S IST')"
  echo "${ist} (UTC: ${utc})"
}

restore() {
  case "${MODE}" in
    payment-outage)
      echo "[$(timestamp_pair)] Restoring payment-mock defaults..."
      # Read INTERNAL_SERVICE_TOKEN inside the container so secrets never appear on the host CLI.
      # shellcheck disable=SC2086
      docker compose ${COMPOSE_ARGS} exec -T payment-mock node -e \
        "fetch('http://127.0.0.1:3005/admin/config',{method:'PUT',headers:{'content-type':'application/json','x-service-token':process.env.INTERNAL_SERVICE_TOKEN},body:JSON.stringify({failureRate:0.1,droppedRate:0,delayMinMs:1000,delayMaxMs:5000})}).then(r=>console.log('restore_status',r.status))" \
        || true
      ;;
    slow-inventory)
      echo "[$(timestamp_pair)] Unpausing inventory-1 and inventory-2..."
      # shellcheck disable=SC2086
      docker compose ${COMPOSE_ARGS} unpause inventory-1 inventory-2 >/dev/null 2>&1 || true
      ;;
  esac
  echo "[$(timestamp_pair)] Incident '${MODE}' restored."
}

trap restore EXIT INT TERM

case "${MODE}" in
  payment-outage)
    echo "[$(timestamp_pair)] Injecting payment-outage (failureRate=1.0, droppedRate=1.0) for ${DURATION}s..."
    # shellcheck disable=SC2086
    docker compose ${COMPOSE_ARGS} exec -T payment-mock node -e \
      "fetch('http://127.0.0.1:3005/admin/config',{method:'PUT',headers:{'content-type':'application/json','x-service-token':process.env.INTERNAL_SERVICE_TOKEN},body:JSON.stringify({failureRate:1,droppedRate:1,delayMinMs:100,delayMaxMs:200})}).then(r=>{if(!r.ok)process.exit(1);console.log('inject_status',r.status)})"
    echo "[$(timestamp_pair)] Ask Ops Copilot: why did checkout errors spike at $(TZ=Asia/Kolkata date '+%H:%M')?"
    sleep "${DURATION}"
    ;;
  slow-inventory)
    echo "[$(timestamp_pair)] Injecting slow-inventory (pausing inventory-1 and inventory-2) for ${DURATION}s..."
    # shellcheck disable=SC2086
    docker compose ${COMPOSE_ARGS} pause inventory-1 inventory-2
    echo "[$(timestamp_pair)] Catalog GET /api/stores/:storeId/products remains fast; checkout begin-payment fails."
    echo "[$(timestamp_pair)] Ask Ops Copilot: why did checkout errors spike at $(TZ=Asia/Kolkata date '+%H:%M')?"
    sleep "${DURATION}"
    ;;
  *)
    echo "Unknown mode: ${MODE}. Use 'payment-outage' or 'slow-inventory'." >&2
    exit 1
    ;;
esac
