#!/usr/bin/env bash
set -euo pipefail
mode=${1:-unit}
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
module="$root/pipelines/ingestion/debezium"
case "$mode" in
  unit) exec uv run --project "$module" pytest "$module/tests/unit" -q ;;
  source|recovery|benchmark|registry) ;;
  wal-loss)
    # CDC-14 needs a dedicated source instance whose owner allows WAL exhaustion.
    if [[ ${TOHAKU_ALLOW_WAL_FAULT:-} != 1 ]]; then
      echo "BLOCKED: CDC-14 requires TOHAKU_ALLOW_WAL_FAULT=1 on a dedicated fault instance" >&2
      exit 3
    fi ;;
  *) echo "Usage: test-stack.sh unit|source|recovery|registry|wal-loss|benchmark" >&2; exit 2 ;;
esac
if [[ -z ${TOHAKU_SOURCE_HANDOFF_FILE:-} || ! -f ${TOHAKU_SOURCE_HANDOFF_FILE:-} ]]; then
  echo "BLOCKED: missing source handoff; no substitute database is allowed" >&2
  exit 3
fi
if [[ ! ${COMPOSE_PROJECT_NAME:-} =~ ^tohaku-cdc-test-[a-z0-9_-]+$ ]]; then
  echo "Refusing Compose project outside tohaku-cdc-test-*" >&2
  exit 2
fi
for name in TOHAKU_ADMIN_PASSWORD_FILE TOHAKU_SOURCE_PASSWORD_FILE TOHAKU_CONNECT_SECRET_FILE TOHAKU_SOURCE_NETWORK; do
  if [[ -z ${!name:-} ]]; then echo "BLOCKED: missing $name" >&2; exit 3; fi
done
fault_seconds=${TOHAKU_FAULT_SECONDS:-60}
if [[ ! $fault_seconds =~ ^[0-9]{1,4}$ ]]; then echo "Invalid TOHAKU_FAULT_SECONDS" >&2; exit 2; fi
# Validate endpoint identity and database namespace before invoking Docker.
TOHAKU_TEST_MODE=$mode uv run --project "$module" python - "$module/tests" <<'PYCODE'
import os, sys
sys.path.insert(0, sys.argv[1])
from tohaku_cdc.settings import load_settings, CdcError
from support import validate_handoff
try:
    settings = load_settings(os.environ)
    handoff = validate_handoff(settings, os.environ["TOHAKU_SOURCE_HANDOFF_FILE"])
    if not settings.source_database.endswith("_test"):
        raise CdcError("OWNERSHIP", "Test requires a _test database")
    if os.environ["TOHAKU_TEST_MODE"] == "wal-loss" and handoff.get("wal_fault") is not True:
        raise CdcError("DEPENDENCY", "BLOCKED: handoff does not mark a dedicated WAL fault instance")
except CdcError as error:
    print(error.public_message, file=sys.stderr)
    sys.exit(3 if error.code == "DEPENDENCY" else 2)
PYCODE
# Pin service DNS independently of endpoint values in .env.
export TOHAKU_CONNECT_URL="http://${COMPOSE_PROJECT_NAME}-connect:8083"
export TOHAKU_KAFKA_BOOTSTRAP=kafka:9092
export TOHAKU_REGISTRY_URL="http://registry:8080"
export TOHAKU_REGISTRY_PORT=${TOHAKU_REGISTRY_PORT:-28081}   # test registry port, never the main 18081
compose=(docker compose --project-directory "$root" -p "$COMPOSE_PROJECT_NAME"
  -f "$root/docker-compose.yml" -f "$root/infra/services/kafka-connect/source-network.compose.yml")
if ! "${compose[@]}" up -d --build kafka registry-db registry connect >/dev/null 2>&1; then
  echo "Test stack startup failed; inspect the isolated test project" >&2; exit 3
fi
# Verify Compose owns the internal network; the source network must be external.
if ! docker network inspect "${COMPOSE_PROJECT_NAME}_default" "$TOHAKU_SOURCE_NETWORK" 2>/dev/null |
  uv run --project "$module" python -c '
import json, os, sys
try:
    core, source = json.load(sys.stdin)
    assert core["Labels"]["com.docker.compose.project"] == os.environ["COMPOSE_PROJECT_NAME"]
    assert core["Id"] != source["Id"]
except (KeyError, ValueError, AssertionError, TypeError):
    sys.exit(2)
' 2>/dev/null; then
  echo "Test network identity verification failed" >&2; exit 2
fi
wait_connect() {
  if ! "${compose[@]}" run --rm --build --entrypoint /app/.venv/bin/python \
    -e "TOHAKU_CONNECT_URL=$TOHAKU_CONNECT_URL" -e TOHAKU_KAFKA_BOOTSTRAP=kafka:9092 \
    -e TOHAKU_REGISTRY_URL cdc-tools -c '
import os, time, httpx, sys
deadline = time.monotonic() + 120
with httpx.Client(trust_env=False) as client:
    while time.monotonic() < deadline:
        try:
            wait = min(3, max(.01, deadline-time.monotonic()))
            response = client.get(os.environ["TOHAKU_CONNECT_URL"]+"/connectors", timeout=wait)
            registry = client.get(os.environ["TOHAKU_REGISTRY_URL"]+"/apis/registry/v3/system/info", timeout=wait)
            if response.status_code == 200 and isinstance(response.json(), list) and registry.status_code == 200:
                sys.exit(0)
        except (httpx.HTTPError, ValueError):
            pass
        time.sleep(min(.5, max(0, deadline-time.monotonic())))
sys.exit(3)
' >/dev/null 2>&1; then
    echo "Connect readiness failed within 120 seconds" >&2; exit 3
  fi
}
wait_connect
tools_run=("${compose[@]}" run --rm
  -v "$TOHAKU_SOURCE_HANDOFF_FILE:$TOHAKU_SOURCE_HANDOFF_FILE:ro"
  -v "$TOHAKU_ADMIN_PASSWORD_FILE:$TOHAKU_ADMIN_PASSWORD_FILE:ro"
  -e "TOHAKU_CONNECT_URL=$TOHAKU_CONNECT_URL" -e TOHAKU_KAFKA_BOOTSTRAP=kafka:9092 -e TOHAKU_REGISTRY_URL
  -e TOHAKU_PROMETHEUS_URL -e TOHAKU_SOURCE_HANDOFF_FILE -e TOHAKU_ADMIN_PASSWORD_FILE -e TOHAKU_ADMIN_USER
  -e TOHAKU_SOURCE_HOST -e TOHAKU_SOURCE_PORT -e TOHAKU_SOURCE_DATABASE -e TOHAKU_SOURCE_USER
  -e TOHAKU_SOURCE_PASSWORD_FILE -e TOHAKU_SOURCE_SSLMODE)
pytest_run=("${tools_run[@]}" --entrypoint /app/.venv/bin/pytest)
if [[ $mode == source ]]; then
  exec "${pytest_run[@]}" cdc-tools /app/tests/integration -m source -q "${@:2}"
fi

# Fault and benchmark modes: each scenario owns a run namespace and keeps its evidence
# on failure. Only the kafka and connect services of the verified test project are stopped.
evidence_root="$root/.data/cdc/tests"
[[ $mode == benchmark ]] && evidence_root="$root/.data/cdc/benchmarks"
base_run=r$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
mkdir -p "$evidence_root"
record() { # run service action
  mkdir -p "$evidence_root/$1"
  printf '{"service":"%s","action":"%s","ns":%s}\n' "$2" "$3" "$(date +%s%N)" >> "$evidence_root/$1/timeline.jsonl"
}
fault_service() { # action run service
  case $3 in kafka|connect|registry) ;; *) echo "Refusing fault on $3" >&2; exit 2 ;; esac
  [[ $1 == stop || $1 == pause ]] && record "$2" "$3" stop
  "${compose[@]}" "$1" "$3" >/dev/null
  [[ $1 == start || $1 == unpause ]] && record "$2" "$3" start
  return 0
}
phase() { # run test_file scenario phase
  "${pytest_run[@]}" --user "$(id -u):$(id -g)" -v "$evidence_root:/evidence" \
    -e TOHAKU_EVIDENCE_ROOT=/evidence -e "TOHAKU_RECOVERY_RUN_ID=$1" -e "TOHAKU_RECOVERY_PHASE=$4" \
    cdc-tools "/app/tests/integration/$2" -k "$3" -m fault -q
}
# Never leave the test stack stopped when a phase fails.
trap '"${compose[@]}" unpause registry >/dev/null 2>&1 || true; "${compose[@]}" start kafka registry-db registry connect >/dev/null 2>&1 || true' EXIT
outage() { # run test_file scenario service seconds [down-action up-action]
  phase "$1" "$2" "$3" prepare
  fault_service "${6:-stop}" "$1" "$4"
  local started; started=$(date +%s)
  phase "$1" "$2" "$3" write
  local left=$(( started + $5 - $(date +%s) ))
  if (( left > 0 )); then sleep "$left"; fi
  fault_service "${7:-start}" "$1" "$4"
  wait_connect
  phase "$1" "$2" "$3" assert-recovered
}
if [[ $mode == benchmark ]]; then
  rates=${TOHAKU_BENCH_RATES:-10,100,500}
  lead=${TOHAKU_BENCH_OUTAGE_LEAD_S:-15}
  outage_s=${TOHAKU_BENCH_OUTAGE_S:-10}
  marker_timeout=${TOHAKU_BENCH_MARKER_TIMEOUT_S:-600}
  if [[ ! $rates =~ ^[0-9]{1,5}(,[0-9]{1,5})*$ || ! $lead =~ ^[0-9]{1,4}$ || ! $outage_s =~ ^[0-9]{1,4}$ ||
        ! $marker_timeout =~ ^[0-9]{1,4}$ ]]; then
    echo "Invalid benchmark rates or outage timing" >&2; exit 2
  fi
  out="$evidence_root/$base_run"
  mkdir -p "$out"
  docker image inspect --format '{{.RepoTags}} {{.Id}}' tohaku-cdc-kafka:4.1.1 tohaku-cdc-connect:4.1.1-3.3.2-iceberg1.9.2 \
    tohaku-cdc-tools:0.1.0 > "$out/images.txt" 2>/dev/null || true
  bench() { # name mode [benchmark args]
    "${tools_run[@]}" --user "$(id -u):$(id -g)" -v "$out:/evidence" -e "TOHAKU_BENCH_RUN_ID=${base_run}_$1" \
      --entrypoint /app/.venv/bin/tohaku-cdc cdc-tools benchmark --mode "$2" --output "/evidence/$1" "${@:3}"
  }
  bench s snapshot
  bench t stream --rates "$rates"
  # Separate recovery phase per level: a 10s Connect outage while the workload runs.
  IFS=, read -ra levels <<< "$rates"
  for rate in "${levels[@]}"; do
    bench "c$rate" recovery --rates "$rate" --warmup 0 --duration 40 &
    pid=$!
    # Stop Connect only inside the measured window, never during register/initial snapshot.
    waited=0
    until [[ -f "$out/c$rate/measuring" ]]; do
      if (( waited >= marker_timeout )) || ! kill -0 "$pid" 2>/dev/null && [[ ! -f "$out/c$rate/measuring" ]]; then
        wait "$pid" || true
        echo "Recovery benchmark at $rate/s never reached its measuring window; no outage injected" >&2
        exit 3
      fi
      sleep 1; waited=$((waited + 1))
    done
    sleep "$lead"
    fault_service stop "$base_run" connect
    sleep "$outage_s"
    fault_service start "$base_run" connect
    wait "$pid"
  done
  exit 0
fi
if [[ $mode == registry ]]; then
  # AV-04: the registry is restarted. AV-05: its database is rebuilt from a dump, with the ids intact.
  scenarios=" ${TOHAKU_REGISTRY_SCENARIOS:-restart restore hang stop} "
  want() { [[ $scenarios == *" $1 "* ]]; }
  want restart && outage "${base_run}_g" test_registry_durability.py test_schemas_survive_registry_restart registry 5
  run="${base_run}_u"
  if want restore; then
  phase "$run" test_registry_durability.py test_schemas_survive_backup_and_restore prepare
  dump=$(bash "$module/scripts/registry-backup.sh" "$COMPOSE_PROJECT_NAME")
  record "$run" registry stop
  "${compose[@]}" rm -sf registry registry-db >/dev/null
  docker volume rm "${COMPOSE_PROJECT_NAME}_registry-db-data" >/dev/null   # owned test volume: project name verified above
  bash "$module/scripts/registry-restore.sh" "$dump" "$COMPOSE_PROJECT_NAME"
  record "$run" registry start
  wait_connect
  phase "$run" test_registry_durability.py test_schemas_survive_backup_and_restore assert-recovered
  fi
  # AV-09: hang (requests never answer) and refusal (service stopped). TOHAKU_REGISTRY_ALERT_CHECK=1
  # also starts Prometheus and holds the hang for 7 minutes so both stall alerts can fire.
  hold=${TOHAKU_REGISTRY_HOLD_S:-45}
  hang_hold=$hold
  if [[ ${TOHAKU_REGISTRY_ALERT_CHECK:-} == 1 ]]; then
    # The exporter reports the state of one connector name; point it at this run's throwaway connector.
    TOHAKU_CONNECTOR_NAME="tohaku-payments-cdc-${base_run}_h" \
      "${compose[@]}" --profile monitoring up -d --build --force-recreate connect-status-exporter prometheus >/dev/null
    export TOHAKU_PROMETHEUS_URL=http://prometheus:9090
    hang_hold=420
  fi
  want hang && outage "${base_run}_h" test_registry_outage.py test_registry_hang_stalls_then_recovers registry "$hang_hold" pause unpause
  want stop && outage "${base_run}_c" test_registry_outage.py test_registry_stop_refuses_then_recovers registry "$hold" stop start
  echo "registry scenarios done" >&2
  exit 0
fi
if [[ $mode == wal-loss ]]; then
  outage "${base_run}_l" test_wal_loss.py test_lost_slot_is_reported connect 0
  exit 0
fi
outage "${base_run}_b" test_recovery.py test_broker_outage_catch_up kafka "$fault_seconds"
outage "${base_run}_w" test_recovery.py test_worker_restart_after_offset_flush connect "$fault_seconds"
outage "${base_run}_s" test_recovery.py test_interrupted_initial_snapshot_converges connect 0
