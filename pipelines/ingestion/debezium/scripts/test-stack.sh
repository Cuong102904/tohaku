#!/usr/bin/env bash
# Host wrapper for the CDC integration suites. It proves the target is a test namespace, then runs
# pytest inside the cdc-tools container. It holds no business logic and never touches the source
# database or its Docker resources itself.
#
# Exit codes: 0 passed | 1 tests failed | 2 refused (unsafe target or bad usage) | 3 BLOCKED (no source handoff)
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
  source) TESTS=(tests/integration/test_source_bootstrap.py tests/integration/test_registration.py \
                 tests/integration/test_snapshot.py tests/integration/test_streaming.py \
                 tests/integration/test_privacy.py) ;;
  *) refuse "unknown mode '${MODE}' (expected: source)" ;;
esac

[[ "$PROJECT" =~ ^tohaku-cdc-test-[a-z0-9-]+$ ]] \
  || refuse "TOHAKU_COMPOSE_PROJECT must look like tohaku-cdc-test-<name>, got '${PROJECT}'"

for var in TOHAKU_TEST_RUN_ID TOHAKU_SOURCE_NETWORK TOHAKU_SOURCE_HOST TOHAKU_SOURCE_DATABASE TOHAKU_ADMIN_USER; do
  [[ -n "${!var:-}" ]] || blocked "no test source handed over: $var is not set"
done
[[ "$TOHAKU_SOURCE_DATABASE" == *_test ]] || refuse "TOHAKU_SOURCE_DATABASE must end with _test, got '${TOHAKU_SOURCE_DATABASE}'"
for secret in source-password admin-password cdc.properties; do
  [[ -f "$REPO/.secrets/$secret" ]] || blocked ".secrets/$secret is missing"
done
docker network inspect "$TOHAKU_SOURCE_NETWORK" >/dev/null 2>&1 \
  || blocked "Docker network '$TOHAKU_SOURCE_NETWORK' does not exist"

export TOHAKU_SOURCE_USER="${TOHAKU_SOURCE_USER:-tohaku_${RUN_ID}}"
export TOHAKU_SLOT_NAME="${TOHAKU_SLOT_NAME:-tohaku_${RUN_ID}_cdc}"
export TOHAKU_PUBLICATION_NAME="${TOHAKU_PUBLICATION_NAME:-tohaku_${RUN_ID}_pub}"
export TOHAKU_CONNECTOR_NAME="${TOHAKU_CONNECTOR_NAME:-tohaku-${RUN_ID}-cdc}"
export TOHAKU_TOPIC_PREFIX="${TOHAKU_TOPIC_PREFIX:-tohaku.${RUN_ID}}"

COMPOSE=(docker compose -p "$PROJECT" -f "$REPO/docker-compose.yml" \
         -f "$REPO/infra/services/kafka-connect/source-network.compose.yml")
"${COMPOSE[@]}" up -d --build kafka kafka-init connect

for _ in $(seq 1 60); do
  [[ "$("${COMPOSE[@]}" ps --format '{{.Health}}' connect)" == "healthy" ]] && break
  sleep 3
done

mkdir -p "$EVIDENCE/$RUN_ID"
set +e
"${COMPOSE[@]}" --profile tools run --rm -T \
  -e TOHAKU_SOURCE_HOST -e TOHAKU_SOURCE_PORT -e TOHAKU_SOURCE_DATABASE -e TOHAKU_SOURCE_USER \
  -e TOHAKU_ADMIN_USER -e TOHAKU_TEST_RUN_ID -e TOHAKU_SLOT_NAME -e TOHAKU_PUBLICATION_NAME \
  -e TOHAKU_CONNECTOR_NAME -e TOHAKU_TOPIC_PREFIX \
  cdc-tools pytest "${TESTS[@]}" -m source -rs 2>&1 | tee "$EVIDENCE/$RUN_ID/pytest.log"
code=${PIPESTATUS[0]}
set -e
if [[ $code -eq 0 ]]; then echo "PASSED" > "$EVIDENCE/$RUN_ID/STATUS"; exit 0; fi
echo "FAILED (pytest exit $code)" > "$EVIDENCE/$RUN_ID/STATUS"
exit 1
