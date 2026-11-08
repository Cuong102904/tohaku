#!/usr/bin/env bash
# Render connectors/cdc-oltp.json to stdout.
#   render.sh [topic-prefix] [raw-namespace] [connector-suffix] [control-topic]
# Defaults are the production names. COMMIT_MS (env) sets the commit interval, default 300000.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
template="$here/../connectors/cdc-oltp.json"

prefix=${1:-tohaku.oltp}
namespace=${2:-raw}
suffix=${3:-cdc}
control=${4:-tohaku-iceberg-control}
commit_ms=${COMMIT_MS:-300000}

# Values are substituted into JSON and sed: allow plain identifiers only.
for value in "$prefix" "$namespace" "$suffix" "$control" "$commit_ms"; do
  [[ $value =~ ^[A-Za-z0-9._-]+$ ]] || { echo "render: unsafe value rejected" >&2; exit 2; }
done
[[ $commit_ms =~ ^[0-9]+$ ]] || { echo "render: COMMIT_MS must be a number" >&2; exit 2; }

# Dots of the prefix are escaped for the route-regex: the JSON text needs two backslashes (one
# JSON-escaped backslash), and each must itself be doubled for the sed replacement.
prefix_regex=${prefix//./\\\\\\\\.}

sed \
  -e "s|{{TOPIC_PREFIX_REGEX}}|$prefix_regex|g" \
  -e "s|{{TOPIC_PREFIX}}|$prefix|g" \
  -e "s|{{NAMESPACE}}|$namespace|g" \
  -e "s|{{CONNECTOR_SUFFIX}}|$suffix|g" \
  -e "s|{{CONTROL_TOPIC}}|$control|g" \
  -e "s|{{COMMIT_MS}}|$commit_ms|g" \
  "$template"
