#!/usr/bin/env bash
# Export the Avro schemas a real Debezium connector registered into the Apicurio registry
# (Confluent-compatible API) as formatted .avsc files under tests/fixtures/avro/.
#
# The schemas must come from a registry populated by the real connector, never hand-written.
# Source flow (see tests/fixtures/avro/README.md for the full recipe):
#   1. start the simulator OLTP (simulator/compose.yml), migrations applied to oltp_test;
#   2. tohaku-cdc bootstrap, then register the connector with topic.prefix tohaku.oltp.<run_id>;
#   3. wait until the snapshot reached both tables, then run this script.
#
# Usage: export-avro-fixtures.sh <topic-prefix>     e.g. tohaku.oltp.fxexport
# Env:   TOHAKU_REGISTRY_URL (default http://127.0.0.1:18081)
set -euo pipefail

prefix=${1:?Usage: export-avro-fixtures.sh <topic-prefix>}
registry=${TOHAKU_REGISTRY_URL:-http://127.0.0.1:18081}
out="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/tests/fixtures/avro"
mkdir -p "$out"

# subject -> fixture file name
declare -A files=(
  ["$prefix.public.payment_intent.Value"]="payment_intent.Value.avsc"
  ["$prefix.public.payment_attempt.Value"]="payment_attempt.Value.avsc"
  ["$prefix.public.payment_intent-value"]="payment_intent-value.avsc"
  ["$prefix.public.payment_attempt-value"]="payment_attempt-value.avsc"
  ["$prefix.public.payment_intent-key"]="payment_intent-key.avsc"
  ["$prefix.public.payment_attempt-key"]="payment_attempt-key.avsc"
  ["io.debezium.connector.postgresql.Source"]="Source.avsc"
  ["event.block"]="event.block.avsc"
)

for subject in "${!files[@]}"; do
  curl -fsS "$registry/apis/ccompat/v7/subjects/$subject/versions/latest" |
    python3 -c '
import json, sys
# The ccompat answer carries the schema as a JSON string; store it as formatted JSON.
print(json.dumps(json.loads(json.load(sys.stdin)["schema"]), indent=2, sort_keys=False))
' > "$out/${files[$subject]}"
  echo "exported $subject -> ${files[$subject]}"
done
