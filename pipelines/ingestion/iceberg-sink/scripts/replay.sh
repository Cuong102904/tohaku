#!/usr/bin/env bash
# Runbook "reload from Kafka": move a sink connector back to an earlier offset of one topic
# partition, so raw receives those records again (events keeps the duplicates, core.stg_<table> collapses them).
#   replay.sh <connector> <topic> <partition> <offset> [--force]
# Steps (Kafka Connect >= 3.6, KIP-875): stop the connector, wait STOPPED, PATCH its offsets,
# resume, wait RUNNING. CONNECT_URL (env) defaults to the host port; REPLAY_TIMEOUT_S to 180.
#
# Moving forward skips records, so (spec 2026-11-12 section 5.1 item 5):
# - every skipped record is first copied byte for byte to the quarantine (QUARANTINE_CMD, default
#   `python -m tohaku_lake.quarantine` of pipelines/orchestration/dagster; QUARANTINE_ROOT, default
#   <repo>/.data/lake/quarantine), in one consumer session. With no committed offset the range
#   starts at the partition's first record. If any record cannot be copied, nothing is skipped.
# - skipping more than one record (target > current + 1) needs --force: a typo must not drop data.
# - once the connector is stopped, any failure tries to resume it before exiting.
set -euo pipefail

usage="usage: replay.sh <connector> <topic> <partition> <offset> [--force]"
connector=${1:?$usage}
topic=${2:?$usage}
partition=${3:?$usage}
offset=${4:?$usage}
force=${5:-}
[[ -z $force || $force == --force ]] || { echo "$usage" >&2; exit 2; }
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
quarantine_root=${QUARANTINE_ROOT:-$repo/.data/lake/quarantine}
if [[ -n ${QUARANTINE_CMD:-} ]]; then
  read -r -a quarantine_cmd <<<"$QUARANTINE_CMD"
else
  quarantine_cmd=(uv run --project "$repo/pipelines/orchestration/dagster" python -m tohaku_lake.quarantine)
fi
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
    if [[ $wanted == STOPPED ]]; then
      # A stopped or stopping connector may still report a FAILED task (e.g. poison record
      # recovery): only abort if the connector itself is FAILED.
      if [[ ${current%% *} == STOPPED ]]; then return 0; fi
      if [[ ${current%% *} == FAILED ]]; then
        echo "replay: $connector is FAILED: $current" >&2
        exit 1
      fi
    else
      if [[ $wanted == RUNNING && $current =~ ^RUNNING( RUNNING)+$ ]]; then return 0; fi
      if [[ $current == *FAILED* ]]; then
        echo "replay: $connector is FAILED: $current" >&2
        exit 1
      fi
    fi
    sleep 2
  done
  echo "replay: $connector not $wanted after ${timeout_s}s (state: $current)" >&2
  exit 1
}

before=$(call GET /offsets)
echo "replay: offsets before: $before"
# Committed offset of this topic partition (next record the sink reads); "none" when never committed.
current=$(python3 -c '
import json, sys
offsets, topic, partition = json.loads(sys.argv[1]), sys.argv[2], int(sys.argv[3])
for entry in offsets.get("offsets", []):
    p = entry.get("partition", {})
    if p.get("kafka_topic") == topic and int(p.get("kafka_partition", -1)) == partition:
        print(entry["offset"]["kafka_offset"]); break
else:
    print("none")' "$before" "$topic" "$partition")

# Records the move skips: [skip_from, offset). With no committed offset the sink would start at
# the partition's first record ("earliest"), so everything below the target is skipped.
skip_from=
if [[ $current == none ]]; then
  [[ $force == --force ]] || { echo "replay: no committed offset for $topic[$partition]; use --force" >&2; exit 2; }
  ((offset > 0)) && skip_from=earliest
elif ((offset > current)); then
  if ((offset > current + 1)) && [[ $force != --force ]]; then
    echo "replay: $offset skips $((offset - current)) records from $current; rerun with --force if intended" >&2
    exit 2
  fi
  skip_from=$current
fi
if [[ -n $skip_from ]]; then
  # One consumer session for the whole range; offsets without a committed record (transaction
  # markers) are reported, not refused.
  copied=$("${quarantine_cmd[@]}" "$topic" "$partition" "$skip_from" --end "$offset" --root "$quarantine_root") \
    || { echo "replay: cannot quarantine $topic[$partition] $skip_from..$((offset - 1)); nothing skipped" >&2; exit 1; }
  read -r q_start q_end q_count <<<"$copied"
  echo "replay: quarantined $q_count records of offsets $q_start..$((q_end - 1)) under $quarantine_root/$topic"
fi

# From here the connector is stopped: on any failure, try to bring it back before exiting.
finished=0
resume_on_error() {
  ((finished)) && return 0
  echo "replay: failed after stop; trying PUT /resume" >&2
  curl -sS -X PUT "$base/resume" >/dev/null || true
  echo "replay: state now: $(state 2>/dev/null || echo UNKNOWN)" >&2
}
trap resume_on_error EXIT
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
finished=1
echo "replay: offsets after: $after"
