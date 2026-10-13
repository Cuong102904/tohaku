#!/usr/bin/env bash
# Apply Hyperswitch v1 migrations to one database inside the oltp container.
# Usage: apply_migrations.sh [database]   (default: $POSTGRES_DB)
# Migrations with metadata.toml (run_in_transaction = false) run outside a transaction, as diesel does.
set -euo pipefail

DB="${1:-$POSTGRES_DB}"
if [ "$(psql -U "$POSTGRES_USER" -d postgres -Atc "select 1 from pg_database where datname = '$DB'")" != "1" ]; then
  createdb -U "$POSTGRES_USER" "$DB"
fi

PSQL=(psql -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$DB")
if [ "$("${PSQL[@]}" -Atc "select to_regclass('public.payment_intent') is not null")" = "t" ]; then
  echo "$DB: schema already applied, skipping"
  exit 0
fi

count=0
for dir in $(ls -d /hyperswitch-migrations/*/ | sort); do
  if [ -f "${dir}metadata.toml" ]; then
    "${PSQL[@]}" -f "${dir}up.sql" > /dev/null
  else
    "${PSQL[@]}" -1 -f "${dir}up.sql" > /dev/null
  fi
  count=$((count + 1))
done
echo "$DB: applied $count migrations"
