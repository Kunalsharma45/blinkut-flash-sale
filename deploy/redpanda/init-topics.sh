#!/usr/bin/env bash
set -euo pipefail

BROKERS="${KAFKA_BROKERS:-redpanda:9092}"
PARTITIONS="${KAFKA_PARTITIONS:-3}"
REPLICAS="${KAFKA_REPLICAS:-1}"

existing_topics="$(rpk topic list --brokers="${BROKERS}" | tail -n +2 | awk '{print $1}')"

create_topic() {
  local topic="$1"
  shift
  if printf '%s\n' "${existing_topics}" | grep -Fxq "${topic}"; then
    echo "Topic '${topic}' already exists, skipping."
    return 0
  fi
  echo "Creating topic '${topic}'..."
  rpk topic create "${topic}" \
    --brokers="${BROKERS}" \
    --partitions="${PARTITIONS}" \
    --replicas="${REPLICAS}" \
    "$@"
}

# Unlimited retention on inventory.events so catalog replay from offset 0 always works
create_topic "inventory.events" -c "retention.ms=-1"
create_topic "inventory.commands"
create_topic "checkout.events"
create_topic "payment.commands"
create_topic "payment.events"

# Dead-letter queues (7 day retention)
create_topic "inventory.events.dlq" -c "retention.ms=604800000"
create_topic "inventory.commands.dlq" -c "retention.ms=604800000"
create_topic "checkout.events.dlq" -c "retention.ms=604800000"
create_topic "payment.commands.dlq" -c "retention.ms=604800000"
create_topic "payment.events.dlq" -c "retention.ms=604800000"

echo "Redpanda topics initialized."
rpk topic list --brokers="${BROKERS}"
