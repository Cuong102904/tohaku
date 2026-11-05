#!/usr/bin/env bash
# Register (create or update) the Iceberg sink on Kafka Connect. Idempotent: PUT /config.
#   register.sh [topic-prefix] [namespace] [connector-suffix] [control-topic]
# Same arguments as render.sh; COMMIT_MS (env) overrides the commit interval.
# CONNECT_URL (env) defaults to the host port of the compose stack.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
connect_url=${CONNECT_URL:-http://127.0.0.1:18083}
suffix=${3:-cdc}
name="tohaku-iceberg-$suffix"

body=$(bash "$here/render.sh" "$@")
# The name lives in the URL; the config map itself must not carry it.
config=$(python3 -c 'import json,sys; c=json.load(sys.stdin); c.pop("name", None); print(json.dumps(c))' <<<"$body")

status=$(curl -sS -o /tmp/register-sink.$$ -w '%{http_code}' -X PUT \
  -H 'Content-Type: application/json' --data "$config" \
  "$connect_url/connectors/$name/config")
if [[ $status != 200 && $status != 201 ]]; then
  echo "register: HTTP $status" >&2
  cat /tmp/register-sink.$$ >&2
  rm -f /tmp/register-sink.$$
  exit 1
fi
rm -f /tmp/register-sink.$$
echo "register: $name ($status)"
