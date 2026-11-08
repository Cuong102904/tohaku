#!/usr/bin/env bash
# Smoke test for the lake profile: Trino must list the raw, events and core schemas through Lakekeeper.
# Run from the repository root after `docker compose --profile lake up -d`.
set -euo pipefail
schemas=$(docker compose exec -T trino trino --execute "SHOW SCHEMAS FROM iceberg")
echo "$schemas"
for schema in raw events core; do
  grep -q "\"$schema\"" <<<"$schemas" || { echo "smoke: schema $schema not found" >&2; exit 1; }
done
echo "smoke: ok"
