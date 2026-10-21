#!/usr/bin/env bash
# Dump the schema registry database and record the registry's newest id next to it.
# Usage: registry-backup.sh <compose-project>   (the registry's host port is read from that project)
# Output: .data/cdc/registry-backup/<project>-<UTC time>.sql and .sql.meta.json (mode 600, gitignored).
# Schedule (spec §5): daily, right before every source migration, and after every new schema version.
set -euo pipefail
project=${1:-}
[[ $project =~ ^[a-z0-9][a-z0-9_-]{0,60}$ ]] || { echo "Usage: registry-backup.sh <compose-project>" >&2; exit 2; }
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
module="$root/pipelines/ingestion/debezium"
out=${TOHAKU_BACKUP_DIR:-$root/.data/cdc/registry-backup}
compose=(docker compose --project-directory "$root" -p "$project" -f "$root/docker-compose.yml")
# The metadata must describe the registry that is being dumped: read its host port from the project itself.
port=$("${compose[@]}" port registry 8080 | sed 's/.*://')
[[ $port =~ ^[0-9]{2,5}$ ]] || { echo "Cannot find the published registry port of project $project" >&2; exit 2; }
umask 077
mkdir -p "$out"
file="$out/$project-$(date -u +%Y%m%dT%H%M%SZ).sql"
# Metadata first: a schema registered during the dump can only make the backup look stale, never fresh.
TOHAKU_REGISTRY_URL="http://127.0.0.1:$port" \
  uv run --project "$module" tohaku-cdc registry-meta --output "$file.meta.json" >/dev/null
"${compose[@]}" exec -T registry-db pg_dump -U registry -d registry --clean --if-exists --no-owner > "$file.partial"
mv "$file.partial" "$file"
echo "$file"
