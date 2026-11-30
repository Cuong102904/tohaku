#!/bin/sh
# Entrypoint of every Dagster container (code server, webserver, daemon, status exporter):
# export the Postgres password from the mounted secret file, then run the given command.
# dagster.yaml reads it as {env: DAGSTER_PG_PASSWORD}; Dagster has no file-based secret source.
set -eu
secret=${TOHAKU_DAGSTER_DB_PASSWORD_PATH:-/run/secrets/dagster-db-password}
[ -r "$secret" ] || { echo "entrypoint: cannot read $secret" >&2; exit 1; }
DAGSTER_PG_PASSWORD=$(cat "$secret")
export DAGSTER_PG_PASSWORD

s3_secret=${TOHAKU_S3_CREDENTIALS_PATH:-/run/secrets/s3-credentials}
if [ -r "$s3_secret" ]; then
  TOHAKU_S3_ACCESS_KEY=$(sed -n 's/^access-key=//p' "$s3_secret")
  TOHAKU_S3_SECRET_KEY=$(sed -n 's/^secret-key=//p' "$s3_secret")
  [ -n "$TOHAKU_S3_ACCESS_KEY" ] && [ -n "$TOHAKU_S3_SECRET_KEY" ] || {
    echo "entrypoint: $s3_secret must contain access-key= and secret-key= lines" >&2
    exit 1
  }
  export TOHAKU_S3_ACCESS_KEY TOHAKU_S3_SECRET_KEY
fi

exec "$@"
