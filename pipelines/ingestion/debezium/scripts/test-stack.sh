#!/usr/bin/env bash
set -euo pipefail
mode=${1:-unit}
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
module="$root/pipelines/ingestion/debezium"
case "$mode" in
  unit) exec uv run --project "$module" pytest "$module/tests/unit" -q ;;
  source) ;;
  *) echo "Usage: test-stack.sh unit|source" >&2; exit 2 ;;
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
# Validate endpoint identity and database namespace before invoking Docker.
uv run --project "$module" python - "$module/tests" <<'PYCODE'
import os, sys
sys.path.insert(0, sys.argv[1])
from tohaku_cdc.settings import load_settings, CdcError
from support import validate_handoff
try:
    settings = load_settings(os.environ)
    validate_handoff(settings, os.environ["TOHAKU_SOURCE_HANDOFF_FILE"])
    if not settings.source_database.endswith("_test"):
        raise CdcError("OWNERSHIP", "Test requires a _test database")
except CdcError as error:
    print(error.public_message, file=sys.stderr)
    sys.exit(3 if error.code == "DEPENDENCY" else 2)
PYCODE
# Pin service DNS independently of endpoint values in .env.
export TOHAKU_CONNECT_URL="http://${COMPOSE_PROJECT_NAME}-connect:8083"
export TOHAKU_KAFKA_BOOTSTRAP=kafka:9092
compose=(docker compose --project-directory "$root" -p "$COMPOSE_PROJECT_NAME"
  -f "$root/docker-compose.yml" -f "$root/infra/services/kafka-connect/source-network.compose.yml")
if ! "${compose[@]}" up -d --build kafka connect >/dev/null 2>&1; then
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
if ! "${compose[@]}" run --rm --build --entrypoint /app/.venv/bin/python \
  -e "TOHAKU_CONNECT_URL=$TOHAKU_CONNECT_URL" -e TOHAKU_KAFKA_BOOTSTRAP=kafka:9092 \
  cdc-tools -c '
import os, time, httpx, sys
deadline = time.monotonic() + 120
with httpx.Client(trust_env=False) as client:
    while time.monotonic() < deadline:
        try:
            response = client.get(os.environ["TOHAKU_CONNECT_URL"]+"/connectors", timeout=min(3, max(.01, deadline-time.monotonic())))
            if response.status_code == 200 and isinstance(response.json(), list):
                sys.exit(0)
        except (httpx.HTTPError, ValueError):
            pass
        time.sleep(min(.5, max(0, deadline-time.monotonic())))
sys.exit(3)
' >/dev/null 2>&1; then
  echo "Connect readiness failed within 120 seconds" >&2; exit 3
fi
exec "${compose[@]}" run --rm --entrypoint /app/.venv/bin/pytest \
  -v "$TOHAKU_SOURCE_HANDOFF_FILE:$TOHAKU_SOURCE_HANDOFF_FILE:ro" \
  -v "$TOHAKU_ADMIN_PASSWORD_FILE:$TOHAKU_ADMIN_PASSWORD_FILE:ro" \
  -e "TOHAKU_CONNECT_URL=$TOHAKU_CONNECT_URL" -e TOHAKU_KAFKA_BOOTSTRAP=kafka:9092 \
  -e TOHAKU_SOURCE_HANDOFF_FILE -e TOHAKU_ADMIN_PASSWORD_FILE -e TOHAKU_ADMIN_USER \
  -e TOHAKU_SOURCE_HOST -e TOHAKU_SOURCE_PORT -e TOHAKU_SOURCE_DATABASE -e TOHAKU_SOURCE_USER \
  -e TOHAKU_SOURCE_PASSWORD_FILE -e TOHAKU_SOURCE_SSLMODE \
  cdc-tools /app/tests/integration -m source -q
