#!/bin/sh
# Entrypoint of every Dagster container (code server, webserver, daemon, status exporter):
# export the Postgres password from the mounted secret file, then run the given command.
# dagster.yaml reads it as {env: DAGSTER_PG_PASSWORD}; Dagster has no file-based secret source.
set -eu
secret=${TOHAKU_DAGSTER_DB_PASSWORD_PATH:-/run/secrets/dagster-db-password}
[ -r "$secret" ] || { echo "entrypoint: cannot read $secret" >&2; exit 1; }
DAGSTER_PG_PASSWORD=$(cat "$secret")
export DAGSTER_PG_PASSWORD
exec "$@"
