#!/usr/bin/env bash
# Create throw-away secrets for one CI run of the lake integration tests (mode 600, in
# <repo>/.secrets, gitignored). Formats follow the service READMEs. Refuses to overwrite an
# existing .secrets directory: on a dev machine those are the real local secrets.
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
dir=${TOHAKU_SECRETS_DIR:-$root/.secrets}
[[ ! -e $dir ]] || { echo "make-secrets: $dir exists; refusing to overwrite" >&2; exit 2; }
umask 077
mkdir -p "$dir"
hex() { openssl rand -hex "$1"; }
s3_access=$(hex 10)
s3_secret=$(hex 20)
lk_db=$(hex 16)
printf '%s\n' "$(hex 16)" >"$dir/registry-db-password"
printf 'apicurio.datasource.password=%s\n' "$(cat "$dir/registry-db-password")" >"$dir/registry.properties"
printf 'access-key=%s\nsecret-key=%s\n' "$s3_access" "$s3_secret" >"$dir/rustfs-root"
cp "$dir/rustfs-root" "$dir/iceberg-sink.properties"
printf 'TRINO_S3_ACCESS_KEY=%s\nTRINO_S3_SECRET_KEY=%s\n' "$s3_access" "$s3_secret" >"$dir/trino-iceberg.properties"
printf '%s\n' "$lk_db" >"$dir/lakekeeper-db-password"
url="postgresql://lakekeeper:$lk_db@lakekeeper-db:5432/lakekeeper"
printf 'LAKEKEEPER__PG_ENCRYPTION_KEY=%s\nLAKEKEEPER__PG_DATABASE_URL_READ=%s\nLAKEKEEPER__PG_DATABASE_URL_WRITE=%s\n' \
  "$(hex 16)" "$url" "$url" >"$dir/lakekeeper.properties"
printf '%s\n' "$(hex 16)" >"$dir/dagster-db-password"
echo "make-secrets: wrote $(ls "$dir" | wc -l) files to $dir"
