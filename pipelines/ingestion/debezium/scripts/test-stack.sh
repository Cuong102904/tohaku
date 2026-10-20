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
docker compose --project-directory "$root" -p "$COMPOSE_PROJECT_NAME" \
  -f "$root/docker-compose.yml" -f "$root/infra/services/kafka-connect/source-network.compose.yml" \
  up -d --build kafka connect
exec docker compose --project-directory "$root" -p "$COMPOSE_PROJECT_NAME"   -f "$root/docker-compose.yml" -f "$root/infra/services/kafka-connect/source-network.compose.yml"   run --rm --build --entrypoint /app/.venv/bin/pytest   -v "$TOHAKU_SOURCE_HANDOFF_FILE:$TOHAKU_SOURCE_HANDOFF_FILE:ro"   -v "$TOHAKU_ADMIN_PASSWORD_FILE:$TOHAKU_ADMIN_PASSWORD_FILE:ro"   -e TOHAKU_SOURCE_HANDOFF_FILE -e TOHAKU_ADMIN_PASSWORD_FILE -e TOHAKU_ADMIN_USER   -e TOHAKU_SOURCE_HOST -e TOHAKU_SOURCE_PORT -e TOHAKU_SOURCE_DATABASE -e TOHAKU_SOURCE_USER   -e TOHAKU_SOURCE_PASSWORD_FILE -e TOHAKU_SOURCE_SSLMODE   cdc-tools /app/tests/integration -m source -q
