#!/usr/bin/env bash
# Restore a catalog dump made by backup.sh into a database of the lakekeeper-db server.
# Usage: restore.sh <dump> <target_db> [--force]
# The target is created empty. Restoring over the live database `lakekeeper` needs --force and a
# stopped Lakekeeper (docker compose stop lakekeeper); the usual drill restores into a new name
# and points a second Lakekeeper at it (README "Backup và khôi phục").
set -euo pipefail
usage="usage: restore.sh <dump> <target_db> [--force]"
dump=${1:?$usage}
target=${2:?$usage}
force=${3:-}
[[ -s $dump ]] || { echo "restore: $dump is missing or empty" >&2; exit 2; }
[[ $target =~ ^[a-z][a-z0-9_]{0,62}$ ]] || { echo "restore: target must be a plain database name" >&2; exit 2; }
if [[ $target == lakekeeper && $force != --force ]]; then
  echo "restore: refusing to overwrite the live catalog database without --force" >&2
  exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
compose=(docker compose --project-directory "$root" -f "$root/docker-compose.yml")
psql=("${compose[@]}" exec -T lakekeeper-db psql -U lakekeeper -d postgres -v ON_ERROR_STOP=1)
"${psql[@]}" -c "DROP DATABASE IF EXISTS \"$target\"" >/dev/null
"${psql[@]}" -c "CREATE DATABASE \"$target\" OWNER lakekeeper" >/dev/null
"${compose[@]}" exec -T lakekeeper-db pg_restore -U lakekeeper -d "$target" --no-owner --exit-on-error < "$dump"
echo "restored $dump into $target"
