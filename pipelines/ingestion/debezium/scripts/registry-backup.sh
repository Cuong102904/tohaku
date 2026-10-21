#!/usr/bin/env bash
# Dump the schema registry database and record the registry's newest id next to it.
# Usage: registry-backup.sh <compose-project>   (env TOHAKU_REGISTRY_URL = host URL of that registry)
# Output: .data/cdc/registry-backup/<project>-<UTC time>.sql and .sql.meta.json (mode 600, gitignored).
# Schedule (spec §5): daily, right before every source migration, and after every new schema version.
set -euo pipefail
project=${1:-}
[[ $project =~ ^[a-z0-9][a-z0-9_-]{0,60}$ ]] || { echo "Usage: registry-backup.sh <compose-project>" >&2; exit 2; }
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
module="$root/pipelines/ingestion/debezium"
out="$root/.data/cdc/registry-backup"
umask 077
mkdir -p "$out"
file="$out/$project-$(date -u +%Y%m%dT%H%M%SZ).sql"
docker compose --project-directory "$root" -p "$project" -f "$root/docker-compose.yml" \
  exec -T registry-db pg_dump -U registry -d registry --clean --if-exists --no-owner > "$file.partial"
# Metadata is taken after the dump: a version registered in between makes the backup look stale, never fresh.
TOHAKU_REGISTRY_URL=${TOHAKU_REGISTRY_URL:?Set the host URL of the registry} \
  uv run --project "$module" tohaku-cdc registry-meta --output "$file.meta.json" >/dev/null
mv "$file.partial" "$file"
echo "$file"
