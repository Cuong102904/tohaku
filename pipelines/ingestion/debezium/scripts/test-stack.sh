#!/usr/bin/env bash
# Host wrapper for the CDC integration suites. It proves the target is a test namespace, then runs
# pytest inside the cdc-tools container. For the fault suites it also stops and starts the Kafka or
# Connect service of the TEST project, because the tests cannot reach Docker (no socket is mounted).
# It holds no business logic and never touches the source database or its Docker resources.
#
#   test-stack.sh source     the functional suite (CDC-01..05, 08..10, 13)
#   test-stack.sh recovery   worker restart, broker outage, snapshot restarts, tooling re-run (CDC-06, 07, 11)
#   test-stack.sh wal-loss   CDC-14; needs a dedicated instance, see below
#   test-stack.sh monitoring CDC-12: the optional monitoring profile on, then off (core must keep working)
#
# Exit codes: 0 passed | 1 tests failed | 2 refused (unsafe target or bad usage) | 3 BLOCKED (no handoff)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../../../.." && pwd)"
MODE="${1:-}"
PROJECT="${TOHAKU_COMPOSE_PROJECT:-}"
EVIDENCE="${TOHAKU_EVIDENCE_DIR:-$REPO/.data/cdc/tests}"
RUN_ID="${TOHAKU_TEST_RUN_ID:-}"

refuse() { echo "REFUSED: $*" >&2; exit 2; }
blocked() {
  local dir="$EVIDENCE/${RUN_ID:-unknown}"
  mkdir -p "$dir"
  echo "BLOCKED: $*" > "$dir/STATUS"
  echo "BLOCKED: $*" >&2
  exit 3
}

case "$MODE" in
  source)   TESTS=(tests/integration/test_source_bootstrap.py tests/integration/test_registration.py \
                   tests/integration/test_snapshot.py tests/integration/test_streaming.py \
                   tests/integration/test_privacy.py) ;;
  monitoring) TESTS=(tests/integration/test_monitoring.py) ;;
  recovery) SCENARIOS=(rerun_tooling restart_after_snapshot worker_restart snapshot_restart broker_outage)
            TEST_FILE=tests/integration/test_recovery.py ;;
  wal-loss) SCENARIOS=(wal_loss); TEST_FILE=tests/integration/test_wal_loss.py ;;
  *) refuse "unknown mode '${MODE}' (expected: source, recovery, wal-loss or monitoring)" ;;
esac

# TOHAKU_SCENARIOS="a b" re-runs only those scenarios of the chosen mode.
if [[ -n "${TOHAKU_SCENARIOS:-}" && "$MODE" != "source" ]]; then
  for wanted in $TOHAKU_SCENARIOS; do
    [[ " ${SCENARIOS[*]} " == *" $wanted "* ]] \
      || refuse "scenario '$wanted' is not part of mode '$MODE' (available: ${SCENARIOS[*]})"
  done
  read -r -a SCENARIOS <<< "$TOHAKU_SCENARIOS"
fi

[[ "$PROJECT" =~ ^tohaku-cdc-test-[a-z0-9-]+$ ]] \
  || refuse "TOHAKU_COMPOSE_PROJECT must look like tohaku-cdc-test-<name>, got '${PROJECT}'"

for var in TOHAKU_TEST_RUN_ID TOHAKU_SOURCE_NETWORK TOHAKU_SOURCE_HOST TOHAKU_SOURCE_DATABASE TOHAKU_ADMIN_USER; do
  [[ -n "${!var:-}" ]] || blocked "no test source handed over: $var is not set"
done
[[ "$TOHAKU_SOURCE_DATABASE" == *_test ]] || refuse "TOHAKU_SOURCE_DATABASE must end with _test, got '${TOHAKU_SOURCE_DATABASE}'"
if [[ "$MODE" == "wal-loss" ]]; then
  [[ "${TOHAKU_ALLOW_WAL_FAULT:-}" == "1" && -n "${TOHAKU_WAL_FAULT_INSTANCE:-}" ]] \
    || blocked "CDC-14 needs a dedicated WAL-fault instance: set TOHAKU_ALLOW_WAL_FAULT=1 and TOHAKU_WAL_FAULT_INSTANCE=<id confirmed by the source owner>"
fi
SECRETS=(source-password admin-password cdc.properties)
[[ "$MODE" != "monitoring" ]] || SECRETS+=(grafana-password monitor-user monitor-password)
for secret in "${SECRETS[@]}"; do
  [[ -f "$REPO/.secrets/$secret" ]] || blocked ".secrets/$secret is missing"
done
docker network inspect "$TOHAKU_SOURCE_NETWORK" >/dev/null 2>&1 \
  || blocked "Docker network '$TOHAKU_SOURCE_NETWORK' does not exist"

export TOHAKU_SOURCE_USER="${TOHAKU_SOURCE_USER:-tohaku_${RUN_ID}}"
export TOHAKU_SLOT_NAME="${TOHAKU_SLOT_NAME:-tohaku_${RUN_ID}_cdc}"
export TOHAKU_PUBLICATION_NAME="${TOHAKU_PUBLICATION_NAME:-tohaku_${RUN_ID}_pub}"
export TOHAKU_CONNECTOR_NAME="${TOHAKU_CONNECTOR_NAME:-tohaku-${RUN_ID}-cdc}"
export TOHAKU_TOPIC_PREFIX="${TOHAKU_TOPIC_PREFIX:-tohaku.${RUN_ID}}"
export TOHAKU_UID="${TOHAKU_UID:-$(id -u)}" TOHAKU_GID="${TOHAKU_GID:-$(id -g)}"

COMPOSE=(docker compose -p "$PROJECT")
[[ "$MODE" != "monitoring" ]] || COMPOSE+=(--profile monitoring)
COMPOSE+=(-f "$REPO/docker-compose.yml" -f "$REPO/infra/services/kafka-connect/source-network.compose.yml")
ENV_FLAGS=(-e TOHAKU_SOURCE_HOST -e TOHAKU_SOURCE_PORT -e TOHAKU_SOURCE_DATABASE -e TOHAKU_SOURCE_USER \
           -e TOHAKU_ADMIN_USER -e TOHAKU_TEST_RUN_ID -e TOHAKU_SLOT_NAME -e TOHAKU_PUBLICATION_NAME \
           -e TOHAKU_CONNECTOR_NAME -e TOHAKU_TOPIC_PREFIX -e TOHAKU_ALLOW_WAL_FAULT)
OUT="$EVIDENCE/$RUN_ID"
mkdir -p "$OUT"

wait_healthy() {
  local service="$1"
  for _ in $(seq 1 60); do
    [[ "$("${COMPOSE[@]}" ps --format '{{.Health}}' "$service")" == "healthy" ]] && return 0
    sleep 3
  done
  echo "FAILED: $service did not become healthy" >&2
  return 1
}

STOPPED=""
restore() { [[ -z "$STOPPED" ]] || "${COMPOSE[@]}" start "$STOPPED" >/dev/null 2>&1 || true; }
trap restore EXIT

# fault <stop|start> <kafka|connect>: the only place that touches Docker services of the test project.
fault() {
  local action="$1" service="$2"
  [[ "$action" =~ ^(stop|start)$ && "$service" =~ ^(kafka|connect)$ ]] || refuse "fault '$action $service' is not allowed"
  echo "$(date -u +%FT%TZ) ${SCENARIO:-} $action $service" >> "$OUT/faults.log"
  if [[ "$action" == "stop" ]]; then STOPPED="$service"; fi
  "${COMPOSE[@]}" "$action" "$service" >/dev/null
  if [[ "$action" == "start" ]]; then STOPPED=""; wait_healthy "$service"; fi
}

phase() {  # phase <phase-name>
  local log="$OUT/pytest.log"
  set +e
  "${COMPOSE[@]}" --profile tools run --rm -T "${ENV_FLAGS[@]}" -e TOHAKU_SCENARIO="$SCENARIO" -e TOHAKU_PHASE="$1" \
    cdc-tools pytest "$TEST_FILE" -k "${SCENARIO}__${1}" -m recovery -rs -p no:cacheprovider 2>&1 | tee -a "$log" > "$OUT/phase.last"
  local code=${PIPESTATUS[0]}
  set -e
  [[ $code -eq 0 ]] || return $code
  grep -q " passed" "$OUT/phase.last" || { echo "FAILED: phase $1 of $SCENARIO ran nothing (skipped or not collected)" >&2; return 1; }
}

run_scenario() {
  SCENARIO="$1"
  phase prepare || return 1
  case "$SCENARIO" in
    worker_restart|wal_loss)
      fault stop connect; phase during || return 1; fault start connect ;;
    broker_outage)
      fault stop kafka; local t0; t0=$(date +%s)
      phase during || return 1
      local left=$(( 60 - ($(date +%s) - t0) )); (( left > 0 )) && sleep "$left"
      fault start kafka ;;
    snapshot_restart|restart_after_snapshot)
      fault stop connect; fault start connect ;;
    rerun_tooling) ;;
  esac
  phase assert
}

SERVICES=(kafka kafka-init connect)
[[ "$MODE" != "monitoring" ]] || SERVICES+=(prometheus grafana postgres-exporter)
"${COMPOSE[@]}" up -d --build "${SERVICES[@]}"
"${COMPOSE[@]}" --profile tools build cdc-tools  # bakes the connector template and tooling under test
wait_healthy connect

failed=0
if [[ "$MODE" == "source" || "$MODE" == "monitoring" ]]; then
  set +e
  "${COMPOSE[@]}" --profile tools run --rm -T "${ENV_FLAGS[@]}" cdc-tools \
    pytest "${TESTS[@]}" -m source -rs -p no:cacheprovider 2>&1 | tee "$OUT/pytest.log"
  [[ ${PIPESTATUS[0]} -eq 0 ]] || failed=1
  if [[ "$MODE" == "monitoring" ]]; then
    # CDC-12: switch the profile off; the core must still capture changes.
    "${COMPOSE[@]}" stop prometheus grafana postgres-exporter >/dev/null
    "${COMPOSE[@]}" --profile tools run --rm -T "${ENV_FLAGS[@]}" cdc-tools \
      pytest tests/integration/test_streaming.py -k tombstone -m source -rs -p no:cacheprovider 2>&1 | tee -a "$OUT/pytest.log"
    [[ ${PIPESTATUS[0]} -eq 0 ]] || { echo "FAILED: core CDC does not work with monitoring off" >&2; failed=1; }
  fi
  set -e
else
  for scenario in "${SCENARIOS[@]}"; do
    if run_scenario "$scenario"; then echo "SCENARIO $scenario: PASSED" | tee -a "$OUT/scenarios.log"
    else echo "SCENARIO $scenario: FAILED" | tee -a "$OUT/scenarios.log"; failed=1; fi
  done
fi

if [[ $failed -eq 0 ]]; then echo "PASSED" > "$OUT/STATUS"; exit 0; fi
echo "FAILED" > "$OUT/STATUS"
exit 1
