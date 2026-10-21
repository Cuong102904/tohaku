#!/usr/bin/env bash
# Restore a registry dump into an EMPTY registry-db of a Compose project and start the registry.
# Ids are preserved because the whole database is restored (never re-register schemas by hand).
# Usage: registry-restore.sh <dump.sql> <compose-project>
# Only tohaku-cdc-test-* projects, or exactly tohaku-cdc when TOHAKU_RESTORE_MAIN=1 says so deliberately.
set -euo pipefail
dump=${1:-}; project=${2:-}
[[ -f $dump && $project =~ ^[a-z0-9][a-z0-9_-]{0,60}$ ]] || { echo "Usage: registry-restore.sh <dump.sql> <compose-project>" >&2; exit 2; }
if [[ $project =~ ^tohaku-cdc-test-[a-z0-9_-]+$ ]]; then :
elif [[ $project == tohaku-cdc && ${TOHAKU_RESTORE_MAIN:-} == 1 ]]; then :
else
  echo "Refusing project $project (test projects, or the main project tohaku-cdc with TOHAKU_RESTORE_MAIN=1)" >&2; exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
compose=(docker compose --project-directory "$root" -p "$project" -f "$root/docker-compose.yml")
"${compose[@]}" up -d --wait registry-db >/dev/null
tables=$("${compose[@]}" exec -T registry-db psql -U registry -d registry -Atc \
  "select count(*) from information_schema.tables where table_schema='public'")
if [[ $tables != 0 ]]; then echo "Refusing: registry-db of $project is not empty ($tables tables)" >&2; exit 2; fi
"${compose[@]}" exec -T registry-db psql -q -v ON_ERROR_STOP=1 -U registry -d registry < "$dump" >/dev/null
"${compose[@]}" up -d registry >/dev/null
echo "restored $dump into $project"
