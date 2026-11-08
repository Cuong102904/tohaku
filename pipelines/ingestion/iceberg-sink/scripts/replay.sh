#!/usr/bin/env bash
# Runbook "reload from Kafka": move a sink connector back to an earlier offset of one topic
# partition, so _raw receives those records again (events keeps the duplicates, core.stg_<table> collapses them).
#   replay.sh <connector> <topic> <partition> <offset>
# Steps (Kafka Connect >= 3.6, KIP-875): stop the connector, wait STOPPED, PATCH its offsets,
# resume, wait RUNNING. CONNECT_URL (env) defaults to the host port; REPLAY_TIMEOUT_S to 180.
set -euo pipefail

usage="usage: replay.sh <connector> <topic> <partition> <offset>"
connector=${1:?$usage}
topic=${2:?$usage}
partition=${3:?$usage}
offset=${4:?$usage}
connect_url=${CONNECT_URL:-http://127.0.0.1:18083}
timeout_s=${REPLAY_TIMEOUT_S:-180}

[[ $connector =~ ^[A-Za-z0-9._-]+$ && $topic =~ ^[A-Za-z0-9._-]+$ ]] \
  || { echo "replay: connector and topic must be plain names" >&2; exit 2; }
[[ $partition =~ ^[0-9]+$ && $offset =~ ^[0-9]+$ ]] \
  || { echo "replay: partition and offset must be non-negative integers" >&2; exit 2; }

base="$connect_url/connectors/$connector"

# call METHOD PATH [BODY]: fail on any non-2xx answer, print the answer body.
call() {
  local method=$1 path=$2 body=${3:-} out status
  out=$(mktemp)
  if [[ -n $body ]]; then
    status=$(curl -sS -o "$out" -w '%{http_code}' -X "$method" -H 'Content-Type: application/json' \
      --data "$body" "$base$path")
  else
    status=$(curl -sS -o "$out" -w '%{http_code}' -X "$method" "$base$path")
  fi
  if [[ $status != 2?? ]]; then
    echo "replay: $method $path -> HTTP $status" >&2
    cat "$out" >&2
    rm -f "$out"
    exit 1
  fi
  cat "$out"
  rm -f "$out"
}

# state: "<connector state> <task states...>"
state() {
  curl -sS "$base/status" | python3 -c '
import json, sys
s = json.load(sys.stdin)
print(" ".join([s["connector"]["state"]] + [t["state"] for t in s.get("tasks", [])]))'
}

wait_for() {
  local wanted=$1 current deadline=$((SECONDS + timeout_s))
  while ((SECONDS < deadline)); do
    current=$(state) || current=UNKNOWN
    if [[ $wanted == STOPPED && $current == STOPPED ]]; then return 0; fi
    if [[ $wanted == RUNNING && $current =~ ^RUNNING( RUNNING)+$ ]]; then return 0; fi
    if [[ $current == *FAILED* ]]; then
      echo "replay: $connector is FAILED: $current" >&2
      exit 1
    fi
    sleep 2
  done
  echo "replay: $connector not $wanted after ${timeout_s}s (state: $current)" >&2
  exit 1
}

before=$(call GET /offsets)
echo "replay: offsets before: $before"
call PUT /stop >/dev/null
wait_for STOPPED
echo "replay: $connector STOPPED"

body=$(python3 -c '
import json, sys
topic, partition, offset = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
print(json.dumps({"offsets": [{
    "partition": {"kafka_topic": topic, "kafka_partition": partition},
    "offset": {"kafka_offset": offset},
}]}))' "$topic" "$partition" "$offset")
patched=$(call PATCH /offsets "$body")
echo "replay: PATCH offsets -> $patched"

call PUT /resume >/dev/null
wait_for RUNNING
echo "replay: $connector RUNNING"
after=$(call GET /offsets)
echo "replay: offsets after: $after"
