#!/usr/bin/env bash
# Smoke test for the lake profile: Trino must list the bronze schema through Lakekeeper.
# Run from the repository root after `docker compose --profile lake up -d`.
set -euo pipefail
schemas=$(docker compose exec -T trino trino --execute "SHOW SCHEMAS FROM iceberg")
echo "$schemas"
grep -q '"bronze"' <<<"$schemas" || { echo "smoke: schema bronze not found" >&2; exit 1; }
echo "smoke: ok"
