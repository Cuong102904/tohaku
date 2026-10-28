#!/usr/bin/env bash
# Host wrapper for the CDC benchmark. Like test-stack.sh it refuses anything that is not a TEST
# namespace, then runs `tohaku-cdc benchmark` inside the cdc-tools container.
#
#   benchmark.sh snapshot|stream     extra CLI options via TOHAKU_BENCH_ARGS, e.g. "--rates 10 --warmup 2 --duration 10"
#
# Say where the numbers come from with TOHAKU_BENCH_PROVENANCE and TOHAKU_BENCH_TOPOLOGY: a number
# without its hardware and topology is not reproducible.
# Exit codes: 0 done | 1 benchmark failed or incomplete | 2 refused | 3 BLOCKED (no source handoff)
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

[[ "$MODE" == "snapshot" || "$MODE" == "stream" ]] || refuse "usage: benchmark.sh snapshot|stream"
[[ "$PROJECT" =~ ^tohaku-cdc-test-[a-z0-9-]+$ ]] \
  || refuse "TOHAKU_COMPOSE_PROJECT must look like tohaku-cdc-test-<name>, got '${PROJECT}'"
for var in TOHAKU_TEST_RUN_ID TOHAKU_SOURCE_NETWORK TOHAKU_SOURCE_HOST TOHAKU_SOURCE_DATABASE TOHAKU_ADMIN_USER; do
  [[ -n "${!var:-}" ]] || blocked "no test source handed over: $var is not set"
done
[[ "$TOHAKU_SOURCE_DATABASE" == *_test ]] || refuse "TOHAKU_SOURCE_DATABASE must end with _test, got '${TOHAKU_SOURCE_DATABASE}'"
for secret in source-password admin-password cdc.properties; do
  [[ -f "$REPO/.secrets/$secret" ]] || blocked ".secrets/$secret is missing"
done
docker network inspect "$TOHAKU_SOURCE_NETWORK" >/dev/null 2>&1 || blocked "Docker network '$TOHAKU_SOURCE_NETWORK' does not exist"

export TOHAKU_SOURCE_USER="${TOHAKU_SOURCE_USER:-tohaku_${RUN_ID}}"
export TOHAKU_SLOT_NAME="${TOHAKU_SLOT_NAME:-tohaku_${RUN_ID}_cdc}"
export TOHAKU_PUBLICATION_NAME="${TOHAKU_PUBLICATION_NAME:-tohaku_${RUN_ID}_pub}"
export TOHAKU_CONNECTOR_NAME="${TOHAKU_CONNECTOR_NAME:-tohaku-${RUN_ID}-cdc}"
export TOHAKU_TOPIC_PREFIX="${TOHAKU_TOPIC_PREFIX:-tohaku.${RUN_ID}}"
export TOHAKU_UID="${TOHAKU_UID:-$(id -u)}" TOHAKU_GID="${TOHAKU_GID:-$(id -g)}"

COMPOSE=(docker compose -p "$PROJECT" -f "$REPO/docker-compose.yml" \
         -f "$REPO/infra/services/kafka-connect/source-network.compose.yml")
"${COMPOSE[@]}" up -d --build kafka kafka-init connect
"${COMPOSE[@]}" --profile tools build cdc-tools
for _ in $(seq 1 60); do
  [[ "$("${COMPOSE[@]}" ps --format '{{.Health}}' connect)" == "healthy" ]] && break
  sleep 3
done

IMAGES="${TOHAKU_BENCH_IMAGES:-$("${COMPOSE[@]}" config --images | sort -u | paste -sd, -)}"
OUT="/app/.data/cdc/benchmarks/$RUN_ID/$MODE"
mkdir -p "$REPO/.data/cdc/benchmarks/$RUN_ID"
set +e
# shellcheck disable=SC2086
"${COMPOSE[@]}" --profile tools run --rm -T \
  -e TOHAKU_SOURCE_HOST -e TOHAKU_SOURCE_PORT -e TOHAKU_SOURCE_DATABASE -e TOHAKU_SOURCE_USER \
  -e TOHAKU_ADMIN_USER -e TOHAKU_TEST_RUN_ID -e TOHAKU_SLOT_NAME -e TOHAKU_PUBLICATION_NAME \
  -e TOHAKU_CONNECTOR_NAME -e TOHAKU_TOPIC_PREFIX \
  -e TOHAKU_BENCH_PROVENANCE -e TOHAKU_BENCH_TOPOLOGY -e TOHAKU_BENCH_IMAGES="$IMAGES" \
  cdc-tools tohaku-cdc benchmark --mode "$MODE" --output "$OUT" ${TOHAKU_BENCH_ARGS:-} 2>&1 \
  | tee "$REPO/.data/cdc/benchmarks/$RUN_ID/$MODE.log"
code=${PIPESTATUS[0]}
set -e
exit $(( code == 0 ? 0 : 1 ))
