#!/usr/bin/env bash
# Dump the Lakekeeper catalog database (spec 2026-11-12 section 5.1 item 2).
# Usage: backup.sh [out_dir]   (default ${TOHAKU_CATALOG_BACKUP_DIR:-<repo>/.data/lake/catalog-backup})
# Output: <UTC time>.dump (pg_dump custom format) and <UTC time>.meta.json
#   {"created_at": ISO8601, "tables": <rows of tabular>}; mode 600, gitignored.
# The .meta.json is written after the dump is complete: the exporter's backup age
# (tohaku_lake_catalog_backup_age_seconds) only ever counts finished backups.
# Schedule: daily and before every catalog change (bootstrap, rebuild, Lakekeeper upgrade).
# Local only: the backup sits on the machine that runs the catalog; production keeps it off-host
# (infra/README.md, "Yêu cầu môi trường thật").
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
out=${1:-${TOHAKU_CATALOG_BACKUP_DIR:-$root/.data/lake/catalog-backup}}
compose=(docker compose --project-directory "$root" -f "$root/docker-compose.yml")
umask 077
mkdir -p "$out"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
file="$out/$stamp.dump"
tables=$("${compose[@]}" exec -T lakekeeper-db psql -U lakekeeper -d lakekeeper -Atc "SELECT count(*) FROM tabular")
[[ $tables =~ ^[0-9]+$ ]] || { echo "backup: cannot count catalog tables" >&2; exit 1; }
"${compose[@]}" exec -T lakekeeper-db pg_dump -U lakekeeper -d lakekeeper -Fc --no-owner > "$file.partial"
[[ -s $file.partial ]] || { echo "backup: empty dump" >&2; rm -f "$file.partial"; exit 1; }
mv "$file.partial" "$file"
printf '{"created_at": "%s", "tables": %s}\n' "$(date -u +%Y-%m-%dT%H:%M:%S+00:00)" "$tables" > "$out/$stamp.meta.json.partial"
mv "$out/$stamp.meta.json.partial" "$out/$stamp.meta.json"
echo "$file"
