#!/usr/bin/env bash
# Render connectors/cdc-oltp.json to stdout.
#   render.sh [topic-prefix] [raw-namespace] [connector-suffix] [control-topic]
# Defaults are the production names. COMMIT_MS (env) sets the commit interval, default 300000.
# Endpoints (env, defaults = the local compose network): REGISTRY_URL, CATALOG_URI, S3_ENDPOINT,
# KAFKA_BOOTSTRAP. CATALOG_CREDENTIAL_KEY (env, default empty = no catalog authentication) names
# the key of /run/secrets/iceberg-sink.properties that holds the OAuth2 client credential of the
# REST catalog. Going live changes these variables, never the template (spec 2026-11-12 5.1).
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
template="$here/../connectors/cdc-oltp.json"

prefix=${1:-tohaku.oltp}
namespace=${2:-raw}
suffix=${3:-cdc}
control=${4:-tohaku-iceberg-control}
commit_ms=${COMMIT_MS:-300000}
registry_url=${REGISTRY_URL:-http://registry:8080}
catalog_uri=${CATALOG_URI:-http://lakekeeper:8181/catalog}
s3_endpoint=${S3_ENDPOINT:-http://rustfs:9000}
kafka_bootstrap=${KAFKA_BOOTSTRAP:-kafka:9092}
credential_key=${CATALOG_CREDENTIAL_KEY:-}

# Values are substituted into JSON and sed: allow plain identifiers, URLs and host:port lists only.
for value in "$prefix" "$namespace" "$suffix" "$control" "$commit_ms"; do
  [[ $value =~ ^[A-Za-z0-9._-]+$ ]] || { echo "render: unsafe value rejected" >&2; exit 2; }
done
[[ $commit_ms =~ ^[0-9]+$ ]] || { echo "render: COMMIT_MS must be a number" >&2; exit 2; }
for url in "$registry_url" "$catalog_uri" "$s3_endpoint"; do
  [[ $url =~ ^https?://[A-Za-z0-9._:-]+(/[A-Za-z0-9._/-]*)?$ ]] \
    || { echo "render: unsafe URL rejected" >&2; exit 2; }
done
[[ $kafka_bootstrap =~ ^[A-Za-z0-9._-]+:[0-9]+(,[A-Za-z0-9._-]+:[0-9]+)*$ ]] \
  || { echo "render: KAFKA_BOOTSTRAP must be host:port[,host:port...]" >&2; exit 2; }
[[ -z $credential_key || $credential_key =~ ^[A-Za-z0-9._-]+$ ]] \
  || { echo "render: unsafe CATALOG_CREDENTIAL_KEY rejected" >&2; exit 2; }

# Dots of the prefix are escaped for the route-regex: the JSON text needs two backslashes (one
# JSON-escaped backslash), and each must itself be doubled for the sed replacement.
prefix_regex=${prefix//./\\\\\\\\.}

rendered=$(sed \
  -e "s|{{TOPIC_PREFIX_REGEX}}|$prefix_regex|g" \
  -e "s|{{TOPIC_PREFIX}}|$prefix|g" \
  -e "s|{{NAMESPACE}}|$namespace|g" \
  -e "s|{{CONNECTOR_SUFFIX}}|$suffix|g" \
  -e "s|{{CONTROL_TOPIC}}|$control|g" \
  -e "s|{{COMMIT_MS}}|$commit_ms|g" \
  -e "s|{{REGISTRY_URL}}|$registry_url|g" \
  -e "s|{{CATALOG_URI}}|$catalog_uri|g" \
  -e "s|{{S3_ENDPOINT}}|$s3_endpoint|g" \
  -e "s|{{KAFKA_BOOTSTRAP}}|$kafka_bootstrap|g" \
  "$template")

# The template has one property per line: the credential goes right after the warehouse line.
if [[ -n $credential_key ]]; then
  line="  \"iceberg.catalog.credential\": \"\${file:/run/secrets/iceberg-sink.properties:$credential_key}\","
  awk -v extra="$line" '{ print } /"iceberg.catalog.warehouse":/ { print extra }' <<<"$rendered"
else
  printf '%s\n' "$rendered"
fi
