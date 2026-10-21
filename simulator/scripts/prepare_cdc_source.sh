#!/usr/bin/env bash
# Hand the simulator's oltp_test over as the CDC source: secrets, monitor role, handoff and .env.
# Safe to rerun. Never truncates, drops or runs ALTER SYSTEM; the replication role, publication
# and slot are created later by `tohaku-cdc bootstrap`.
# Usage: simulator/scripts/prepare_cdc_source.sh [database]   (default: oltp_test)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DB="${1:-oltp_test}"
SECRETS="$ROOT/.secrets"
NETWORK=tohaku-psp_default
MONITOR_USER=tohaku_cdc_monitor
COMPOSE=(docker compose -f "$ROOT/simulator/compose.yml")

psql_admin() { "${COMPOSE[@]}" exec -T oltp psql -q -v ON_ERROR_STOP=1 -U tohaku -d "$@"; }

umask 077
mkdir -p "$SECRETS"
secret() {  # secret NAME [VALUE]: create once, never overwrite
  local path="$SECRETS/$1"
  if [ ! -s "$path" ]; then
    if [ $# -ge 2 ]; then printf '%s\n' "$2" > "$path"; else openssl rand -hex 24 > "$path"; fi
  fi
  chmod 600 "$path"
}
secret admin-password tohaku
secret source-password
secret monitor-password
secret grafana-admin-password
secret registry-db-password
printf 'password=%s\n' "$(cat "$SECRETS/source-password")" > "$SECRETS/connect.properties"
chmod 600 "$SECRETS/connect.properties"
printf 'apicurio.datasource.password=%s\n' "$(cat "$SECRETS/registry-db-password")" > "$SECRETS/registry.properties"
chmod 600 "$SECRETS/registry.properties"

if [ "$(psql_admin oltp -Atc "show wal_level")" != "logical" ]; then
  echo "wal_level is not logical: recreate the container with simulator/compose.yml first" >&2
  exit 1
fi
if [ "$(psql_admin postgres -Atc "select 1 from pg_database where datname = '$DB'")" != "1" ]; then
  echo "database $DB does not exist: run apply_migrations.sh $DB first" >&2
  exit 1
fi

# Monitor role: password through stdin so it never shows in a process list.
exists="$(psql_admin postgres -Atc "select 1 from pg_roles where rolname = '$MONITOR_USER'")"
verb=$([ "$exists" = "1" ] && echo ALTER || echo CREATE)
{
  printf '\\set pw %s\n' "$(cat "$SECRETS/monitor-password")"
  printf '%s ROLE %s LOGIN NOSUPERUSER NOREPLICATION PASSWORD :'"'"'pw'"'"';\n' "$verb" "$MONITOR_USER"
  printf 'GRANT CONNECT ON DATABASE %s TO %s;\n' "$DB" "$MONITOR_USER"
  printf 'GRANT pg_monitor TO %s;\n' "$MONITOR_USER"
} | psql_admin postgres -f -

sysid="$(psql_admin postgres -Atc "select system_identifier from pg_control_system()")"
cat > "$SECRETS/source-handoff.json" <<EOF
{"host": "oltp", "port": 5432, "database": "$DB", "system_identifier": "$sysid", "network": "$NETWORK"}
EOF
chmod 600 "$SECRETS/source-handoff.json"

# Password files are mounted at the same path inside containers, so they must be absolute.
wanted="$(sed \
  -e "s|^TOHAKU_SOURCE_HOST=.*|TOHAKU_SOURCE_HOST=oltp|" \
  -e "s|^TOHAKU_SOURCE_NETWORK=.*|TOHAKU_SOURCE_NETWORK=$NETWORK|" \
  -e "s|^TOHAKU_SOURCE_DATABASE=.*|TOHAKU_SOURCE_DATABASE=$DB|" \
  -e "s|^TOHAKU_SOURCE_USER=.*|TOHAKU_SOURCE_USER=tohaku_cdc|" \
  -e "s|^TOHAKU_SOURCE_PASSWORD_FILE=.*|TOHAKU_SOURCE_PASSWORD_FILE=$SECRETS/source-password|" \
  -e "s|^TOHAKU_ADMIN_USER=.*|TOHAKU_ADMIN_USER=tohaku|" \
  -e "s|^TOHAKU_ADMIN_PASSWORD_FILE=.*|TOHAKU_ADMIN_PASSWORD_FILE=$SECRETS/admin-password|" \
  -e "s|^TOHAKU_CONNECT_SECRET_FILE=.*|TOHAKU_CONNECT_SECRET_FILE=$SECRETS/connect.properties|" \
  -e "s|^TOHAKU_REGISTRY_DB_PASSWORD_FILE=.*|TOHAKU_REGISTRY_DB_PASSWORD_FILE=$SECRETS/registry-db-password|" \
  -e "s|^TOHAKU_REGISTRY_SECRET_FILE=.*|TOHAKU_REGISTRY_SECRET_FILE=$SECRETS/registry.properties|" \
  -e "s|^TOHAKU_GRAFANA_PASSWORD_FILE=.*|TOHAKU_GRAFANA_PASSWORD_FILE=$SECRETS/grafana-admin-password|" \
  -e "s|^TOHAKU_MONITOR_PASSWORD_FILE=.*|TOHAKU_MONITOR_PASSWORD_FILE=$SECRETS/monitor-password|" \
  "$ROOT/.env.example")"
if [ ! -e "$ROOT/.env" ]; then
  printf '%s\n' "$wanted" > "$ROOT/.env"
  echo "wrote $ROOT/.env"
elif ! diff -u <(grep -E '^TOHAKU_(SOURCE|ADMIN)_' "$ROOT/.env") <(printf '%s\n' "$wanted" | grep -E '^TOHAKU_(SOURCE|ADMIN)_'); then
  echo ".env exists and its source keys differ from the simulator source (diff above); not overwriting" >&2
  exit 1
fi
echo "source $DB ready: system_identifier $sysid, handoff $SECRETS/source-handoff.json"
