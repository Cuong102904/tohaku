#!/bin/bash
set -euo pipefail
cli=/opt/kafka/bin/kafka-topics.sh
configs=/opt/kafka/bin/kafka-configs.sh
ensure_topic() {
  local topic=$1 policy=$2
  local extra=()
  if [[ $policy == delete ]]; then extra=(--config retention.ms=604800000); fi
  "$cli" --bootstrap-server kafka:9092 --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1 --config cleanup.policy="$policy" "${extra[@]}"
  local description actual partitions replicas
  description=$("$cli" --bootstrap-server kafka:9092 --describe --topic "$topic")
  partitions= replicas=
  if [[ $description =~ [[:space:]]PartitionCount:[[:space:]]+([0-9]+)([[:space:]]|$) ]]; then partitions=${BASH_REMATCH[1]}; fi
  if [[ $description =~ [[:space:]]ReplicationFactor:[[:space:]]+([0-9]+)([[:space:]]|$) ]]; then replicas=${BASH_REMATCH[1]}; fi
  [[ $partitions == 1 && $replicas == 1 ]] || { echo "Topic topology mismatch: $topic" >&2; exit 1; }
  actual=$("$configs" --bootstrap-server kafka:9092 --entity-type topics --entity-name "$topic" --describe)
  [[ $actual == *"cleanup.policy=$policy "* ]] || { echo "Topic policy mismatch: $topic" >&2; exit 1; }
  if [[ $policy == delete ]]; then [[ $actual == *"retention.ms=604800000 "* ]] || { echo "Topic retention mismatch: $topic" >&2; exit 1; }; fi
}
for topic in tohaku-connect-configs tohaku-connect-offsets tohaku-connect-status; do ensure_topic "$topic" compact; done
for topic in tohaku.oltp.public.payment_intent tohaku.oltp.public.payment_attempt tohaku.oltp.public.merchant_account tohaku.oltp.public.business_profile tohaku.oltp.public.merchant_connector_account tohaku.oltp.public.gateway_status_map tohaku.oltp.public.captures tohaku.oltp.public.refund tohaku.oltp.public.dispute tohaku.oltp.public.customers tohaku.oltp.public.address tohaku.oltp.public.blocklist tohaku.oltp.public.fraud_check tohaku.oltp.cdc.heartbeat tohaku.oltp.transaction __debezium-heartbeat.tohaku.oltp; do ensure_topic "$topic" delete; done
# Control topic of the Iceberg sink (lake slice). Kept off the line above: that line must list
# exactly the Debezium output topics (checked by the debezium unit tests).
ensure_topic tohaku-iceberg-control delete
