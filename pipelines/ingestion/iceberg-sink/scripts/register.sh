#!/usr/bin/env bash
# Register (create or update) the Iceberg sink on Kafka Connect. Idempotent: PUT /config.
#   register.sh [topic-prefix] [namespace] [connector-suffix] [control-topic]
# Same arguments as render.sh; COMMIT_MS (env) overrides the commit interval.
# CONNECT_URL (env) defaults to the host port of the compose stack.
# TOHAKU_SKIP_SECRET_CHECK=1 skips the secret-mount check (Connect not run by local compose).
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
connect_url=${CONNECT_URL:-http://127.0.0.1:18083}
suffix=${3:-cdc}
name="tohaku-iceberg-$suffix"
secret=/run/secrets/iceberg-sink.properties

# Fail loudly now: without the lake overlay the secret is not mounted and the task would only
# fail later, on the unresolved ${file:...} placeholder. A bind mount of a missing file shows up
# as a directory, which `test -f` also rejects.
if [[ ${TOHAKU_SKIP_SECRET_CHECK:-0} != 1 ]]; then
  if ! (cd "$repo" && docker compose exec -T connect test -f "$secret") 2>/dev/null; then
    cat >&2 <<EOF
register: $secret is not mounted as a file in the connect container.
  1. Create .secrets/iceberg-sink.properties (two lines: access-key=..., secret-key=...), mode 600.
  2. Recreate connect with the overlay in the compose file set:
     docker compose -f docker-compose.yml -f infra/services/kafka-connect/lake.compose.yml up -d connect
     (or set COMPOSE_FILE=docker-compose.yml:infra/services/kafka-connect/lake.compose.yml in .env)
EOF
    exit 1
  fi
fi

body=$(bash "$here/render.sh" "$@")
# The name lives in the URL; the config map itself must not carry it.
config=$(python3 -c 'import json,sys; c=json.load(sys.stdin); c.pop("name", None); print(json.dumps(c))' <<<"$body")

response=$(mktemp)
trap 'rm -f "$response"' EXIT
status=$(curl -sS -o "$response" -w '%{http_code}' -X PUT \
  -H 'Content-Type: application/json' --data "$config" \
  "$connect_url/connectors/$name/config")
if [[ $status != 200 && $status != 201 ]]; then
  echo "register: HTTP $status" >&2
  cat "$response" >&2
  exit 1
fi
echo "register: $name ($status)"
