#!/usr/bin/env bash
# Create and verify the topics the CDC slice needs. Safe to re-run: an existing topic whose
# settings differ is reported as an error instead of being silently changed.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP_SERVERS:-kafka:9092}"
PREFIX="${TOPIC_PREFIX:-tohaku.oltp}"
KAFKA_TOPICS=/opt/kafka/bin/kafka-topics.sh
RETENTION_MS=604800000

# ensure_topic <name> <cleanup.policy> [extra config=value ...]
ensure_topic() {
  local name="$1" policy="$2"
  shift 2
  local settings=("cleanup.policy=${policy}" "$@")
  local args=()
  for setting in "${settings[@]}"; do args+=(--config "$setting"); done

  "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions 1 --replication-factor 1 "${args[@]}"

  local described
  described="$("$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" --describe --topic "$name")"
  grep -q "PartitionCount: 1" <<<"$described" \
    || { echo "ERROR: $name must have exactly 1 partition" >&2; exit 1; }
  grep -q "ReplicationFactor: 1" <<<"$described" \
    || { echo "ERROR: $name must have replication factor 1" >&2; exit 1; }
  for setting in "${settings[@]}"; do
    grep -q "$setting" <<<"$described" \
      || { echo "ERROR: $name is missing config $setting" >&2; exit 1; }
  done
  echo "ok: $name"
}

for topic in tohaku-connect-configs tohaku-connect-offsets tohaku-connect-status; do
  ensure_topic "$topic" compact
done

for topic in \
  "${PREFIX}.public.payment_intent" \
  "${PREFIX}.public.payment_attempt" \
  "${PREFIX}.cdc.heartbeat" \
  "${PREFIX}.transaction" \
  "__debezium-heartbeat.${PREFIX}"; do
  ensure_topic "$topic" delete "retention.ms=${RETENTION_MS}"
done
