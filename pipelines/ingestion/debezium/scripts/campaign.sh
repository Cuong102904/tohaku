#!/usr/bin/env bash
# CDC campaign on the simulator source oltp_test (docs/superpowers/specs/2026-10-20-cdc-real-source-design.md).
# Usage: campaign.sh up | backfill <from> <to> [--resume] | register
#                    | segment <to> <none|pg-restart|connect-kill|kafka-outage|reregister>
#                    | reconcile <label> <changes-from> <changes-to> | reset
# Evidence: .data/cdc/campaign/$TOHAKU_CAMPAIGN_RUN/ (timeline.jsonl, wal.jsonl, answers/, <label>/).
set -euo pipefail

usage() { sed -n 3,6p "$0" >&2; exit 2; }
date_re='^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
label_re='^[a-z0-9_-]{1,40}$'

# Every argument is checked before any Docker or database command runs.
cmd=${1:-}
[[ $# -gt 0 ]] && shift
case "$cmd" in
  up|register|reset) [[ $# -eq 0 ]] || usage ;;
  backfill)
    [[ ($# -eq 2 || ($# -eq 3 && ${3:-} == --resume)) && $1 =~ $date_re && $2 =~ $date_re ]] || usage ;;
  segment)
    [[ $# -eq 2 && $1 =~ $date_re ]] || usage
    case "$2" in none|pg-restart|connect-kill|kafka-outage|reregister) ;; *) usage ;; esac ;;
  reconcile) [[ $# -eq 3 && $1 =~ $label_re && $2 =~ $date_re && $3 =~ $date_re ]] || usage ;;
  *) usage ;;
esac

run=${TOHAKU_CAMPAIGN_RUN:-}
[[ $run =~ $label_re ]] || { echo "Set TOHAKU_CAMPAIGN_RUN (a-z0-9_-)" >&2; exit 2; }
fault_seconds=${TOHAKU_FAULT_SECONDS:-60}
[[ $fault_seconds =~ ^[0-9]{1,4}$ ]] || { echo "Invalid TOHAKU_FAULT_SECONDS" >&2; exit 2; }

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
[[ -f $root/.env ]] || { echo "BLOCKED: missing $root/.env (simulator/scripts/prepare_cdc_source.sh)" >&2; exit 3; }
set -a; source "$root/.env"; set +a
[[ $TOHAKU_SOURCE_DATABASE == oltp_test ]] || { echo "Campaign source must be oltp_test" >&2; exit 2; }
ev="$root/.data/cdc/campaign/$run"
mkdir -p "$ev"

compose=(docker compose --project-directory "$root" -f "$root/docker-compose.yml"
  -f "$root/infra/services/kafka-connect/source-network.compose.yml")
source_compose=(docker compose -f "$root/simulator/compose.yml")
step="$cmd${1:+_$1}${2:+_$2}"

mark() { printf '{"step":"%s","action":"%s","ns":%s}\n' "$step" "$1" "$(date +%s%N)" >> "$ev/timeline.jsonl"; }
pg() { "${source_compose[@]}" exec -T oltp psql -U tohaku -d "$TOHAKU_SOURCE_DATABASE" -Atc "$1"; }
wal() { printf '{"step":"%s","label":"%s","lsn":"%s","ns":%s}\n' "$step" "$1" \
  "$(pg 'select pg_current_wal_lsn()')" "$(date +%s%N)" >> "$ev/wal.jsonl"; }
tools() { "${compose[@]}" run --rm -T cdc-tools "$@"; }
# Epoch seconds of the newest simulated event in the source (0 when empty).
last_event() { pg "select coalesce(extract(epoch from greatest((select max(modified_at) from payment_intent),
  (select max(modified_at) from payment_attempt)))::bigint, 0)"; }

sim() {
  TOHAKU_OLTP_DSN="postgresql://tohaku:$(cat "$TOHAKU_ADMIN_PASSWORD_FILE")@localhost:55432/$TOHAKU_SOURCE_DATABASE" \
    uv run --project "$root/simulator" tohaku-sim "$@"
}

backfill() {  # backfill <from> <to> [--resume]
  wal "before"
  mark "backfill_start"
  local rc=0
  sim backfill --answers-dir "$ev/answers" --from "$1" --to "$2" ${3:+"$3"} || rc=$?
  mark "backfill_end_rc$rc"
  wal "after"
  [[ $rc -eq 0 ]] && printf '%s\n' "$2" > "$ev/last_to"
  return $rc
}

wait_ready() { tools wait-ready --timeout 600; }

register() {
  mark "bootstrap"
  tools bootstrap
  tools preflight --phase ready
  # No writes run between this count and the snapshot: the campaign is sequential.
  printf '{"public.payment_intent": %s, "public.payment_attempt": %s, "stream_from": "%s"}\n' \
    "$(pg 'select count(*) from payment_intent')" "$(pg 'select count(*) from payment_attempt')" \
    "$(cat "$ev/last_to")" > "$ev/snapshot_rows.json"
  mark "register"
  tools register
  wait_ready
  mark "ready"
}

wait_slot_caught_up() {  # every change up to now is committed to Kafka by the connector
  local target deadline
  target=$(pg 'select pg_current_wal_lsn()')
  deadline=$(( $(date +%s) + 1800 ))
  until [[ $(pg "select coalesce(confirmed_flush_lsn >= '$target'::pg_lsn, false) from pg_replication_slots
               where slot_name = '$TOHAKU_SLOT_NAME'") == t ]]; do
    (( $(date +%s) < deadline )) || { echo "slot did not reach $target in 30 minutes" >&2; return 4; }
    sleep 5
  done
}

reconcile() {  # reconcile <label> <changes-from> <changes-to>
  local out="$ev/$1"
  mkdir -p "$out"
  mark "wait_slot"
  wait_slot_caught_up
  sim count --answers-dir "$ev/answers" --from "$2" --to "$3" > "$out/changes.json"
  uv run --project "$root/pipelines/ingestion/debezium" python - "$ev/snapshot_rows.json" "$out/changes.json" \
    > "$out/expect.json" <<'PYCODE'
import json, sys
snapshot = json.load(open(sys.argv[1]))
reads = {k: v for k, v in snapshot.items() if k.startswith("public.")}
print(json.dumps({"reads": reads, "changes": json.load(open(sys.argv[2]))}, indent=2))
PYCODE
  # The final-state maps of a year of data need more than the 512m tools limit.
  printf 'services:\n  cdc-tools:\n    mem_limit: 4g\n' > "$ev/reconcile.compose.yml"
  mark "reconcile_start"
  local rc=0
  "${compose[@]}" -f "$ev/reconcile.compose.yml" run --rm -T --user "$(id -u):$(id -g)" \
    -v "$ev:/evidence" cdc-tools reconcile --expect "/evidence/$1/expect.json" --output "/evidence/$1" \
    | tee "$out/reconcile.txt" || rc=$?
  mark "reconcile_end_rc$rc"
  return $rc
}

inject() {  # fixed fault commands; nothing here is built from input
  mark "fault_$1_start"
  case "$1" in
    pg-restart)
      "${source_compose[@]}" stop oltp; sleep "$fault_seconds"; "${source_compose[@]}" up -d --wait oltp ;;
    connect-kill)
      docker kill -s KILL "$("${compose[@]}" ps -q connect)"; sleep "$fault_seconds"; "${compose[@]}" start connect ;;
    kafka-outage)
      "${compose[@]}" stop kafka; sleep "$fault_seconds"; "${compose[@]}" start kafka ;;
    reregister)
      curl -fsS -X DELETE "http://127.0.0.1:${TOHAKU_CONNECT_PORT:-18083}/connectors/$TOHAKU_CONNECTOR_NAME"
      sleep "$fault_seconds"; tools register ;;
  esac
  mark "fault_$1_end"
}

segment() {  # segment <to> <fault>
  local to=$1 fault=$2 from start rc=0
  from=$(sim_from)
  start=$(last_event)
  backfill "$from" "$to" --resume > "$ev/$step.log" 2>&1 &
  local pid=$!
  if [[ $fault != none ]]; then
    # Strike once at least one simulated hour has been committed in this segment.
    while kill -0 "$pid" 2>/dev/null && (( $(last_event) < start + 3600 )); do sleep 2; done
    inject "$fault"
  fi
  wait "$pid" || rc=$?
  for attempt in 1 2 3; do  # pg-restart kills the backfill on purpose; resume until <to> is reached
    [[ $rc -eq 0 ]] && break
    mark "backfill_retry_$attempt"
    rc=0; backfill "$from" "$to" --resume >> "$ev/$step.log" 2>&1 || rc=$?
  done
  [[ $rc -eq 0 ]] || { echo "backfill to $to failed; see $ev/$step.log" >&2; return 1; }
  wait_ready
  reconcile "seg-$to" "$(stream_from)" "$to"
}

sim_from() { uv run --project "$root/pipelines/ingestion/debezium" python -c \
  'import json,sys; print(json.load(open(sys.argv[1]))["run_from"])' "$ev/answers/run_identity.json"; }
stream_from() { uv run --project "$root/pipelines/ingestion/debezium" python -c \
  'import json,sys; print(json.load(open(sys.argv[1]))["stream_from"])' "$ev/snapshot_rows.json"; }

case "$cmd" in
  up)
    mark "up"
    "${compose[@]}" --profile monitoring up -d --build
    tools check-config ;;
  backfill) backfill "$@" ;;
  register) register ;;
  segment) segment "$@" ;;
  reconcile) reconcile "$@" ;;
  reset)
    read -r -p "Type the source database name to reset it: " typed
    [[ $typed == "$TOHAKU_SOURCE_DATABASE" ]] || { echo "Not confirmed" >&2; exit 2; }
    mark "reset"
    tools reset --confirm "$typed"
    rm -f "$ev/last_to" "$ev/snapshot_rows.json" ;;
esac
