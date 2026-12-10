#!/bin/sh
# Idempotent Lakekeeper bootstrap: server bootstrap, warehouse "tohaku" on RustFS, namespace(s).
# Usage: bootstrap.sh [--namespace <name>]...   (default namespaces raw, events, core, marts: always ensured)
# Runs inside curlimages/curl (no bash, no jq), e.g.:
#   docker compose --profile lake run --rm lakekeeper-init --namespace test_abc123_raw
set -eu
LK=${TOHAKU_LAKEKEEPER_URL:-http://lakekeeper:8181}
WAREHOUSE=tohaku
BUCKET=tohaku-lake
creds=/run/secrets/rustfs-root

namespaces="raw events core marts"
while [ $# -gt 0 ]; do
  case $1 in
    --namespace) [ $# -ge 2 ] || { echo "--namespace needs a value" >&2; exit 2; }
                 namespaces="$namespaces $2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
for ns in $namespaces; do
  case $ns in *[!a-z0-9_]*|'') echo "invalid namespace: $ns" >&2; exit 2 ;; esac
done

key=$(sed -n 's/^access-key=//p' "$creds")
secret=$(sed -n 's/^secret-key=//p' "$creds")
[ -n "$key" ] && [ -n "$secret" ] || { echo "rustfs-root must contain access-key= and secret-key= lines" >&2; exit 1; }

body=$(mktemp)
# post <url> <json> <label>: 2xx or 409 (already exists) is success; anything else fails.
post() {
  code=$(curl -sS -o "$body" -w '%{http_code}' -X POST "$1" -H 'content-type: application/json' -d "$2")
  case $code in
    2??|409) echo "$3: http $code" ;;
    *) echo "$3: unexpected http $code" >&2; cat "$body" >&2; echo >&2; exit 1 ;;
  esac
}

# The server bootstrap is single-use: a repeat call is rejected, so ask whether it is done first.
info=$(curl -sS "$LK/management/v1/info")
case $info in
  *'"bootstrapped":true'*) echo "server bootstrap: already done" ;;
  *) post "$LK/management/v1/bootstrap" '{"accept-terms-of-use": true}' "server bootstrap" ;;
esac

# Table paths are readable: s3://tohaku-lake/warehouse/<namespace>/<table>/ (data/ + metadata/), with no uuid
# (storage-layout full-hierarchy, Lakekeeper >= 0.13). The layout applies only to namespaces and tables created
# after it is set, so changing it on an existing warehouse needs the rebuild runbook. Without a uuid in the path,
# a table renamed or recreated with soft delete on would collide with its old path; the warehouse uses hard delete.
# A repeat create is rejected with 400 (storage profile overlap), so check for the warehouse first.
warehouses=$(curl -sSf "$LK/management/v1/warehouse")
case $warehouses in
  *"\"name\":\"$WAREHOUSE\""*) echo "warehouse $WAREHOUSE: already exists" ;;
  *) post "$LK/management/v1/warehouse" "{
  \"warehouse-name\": \"$WAREHOUSE\",
  \"storage-profile\": {
    \"type\": \"s3\", \"bucket\": \"$BUCKET\", \"key-prefix\": \"warehouse\",
    \"endpoint\": \"http://rustfs:9000\", \"region\": \"us-east-1\",
    \"path-style-access\": true, \"flavor\": \"s3-compat\", \"sts-enabled\": false,
    \"storage-layout\": {\"type\": \"full-hierarchy\", \"namespace\": \"{name}\", \"tabular\": \"{name}\"}
  },
  \"storage-credential\": {
    \"type\": \"s3\", \"credential-type\": \"access-key\",
    \"aws-access-key-id\": \"$key\", \"aws-secret-access-key\": \"$secret\"
  },
  \"delete-profile\": {\"type\": \"hard\"}
}" "warehouse $WAREHOUSE" ;;
esac

prefix=$(curl -sSf "$LK/catalog/v1/config?warehouse=$WAREHOUSE" | sed -n 's/.*"prefix"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')
[ -n "$prefix" ] || { echo "cannot resolve warehouse prefix" >&2; exit 1; }

for ns in $namespaces; do
  post "$LK/catalog/v1/$prefix/namespaces" "{\"namespace\": [\"$ns\"]}" "namespace $ns"
done
rm -f "$body"
