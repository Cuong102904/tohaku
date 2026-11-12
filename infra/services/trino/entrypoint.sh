#!/bin/sh
# Export the S3 key pair for the iceberg catalog from the secret file (KEY=VALUE lines), so
# iceberg.properties can use ${ENV:...}. Then run the stock Trino launcher. The file is parsed
# with shell builtins only (the Trino image has no sed/awk), never sourced: a value with shell
# metacharacters ($, `, ;, spaces) is taken literally. Fails loudly on a malformed file instead of
# starting Trino with an empty credential.
set -eu
creds=${TOHAKU_TRINO_CREDS_FILE:-/run/secrets/trino-iceberg.properties}
TRINO_S3_ACCESS_KEY=
TRINO_S3_SECRET_KEY=
while IFS= read -r line || [ -n "$line" ]; do
  case $line in
    TRINO_S3_ACCESS_KEY=*) TRINO_S3_ACCESS_KEY=${line#TRINO_S3_ACCESS_KEY=} ;;
    TRINO_S3_SECRET_KEY=*) TRINO_S3_SECRET_KEY=${line#TRINO_S3_SECRET_KEY=} ;;
  esac
done <"$creds"
[ -n "$TRINO_S3_ACCESS_KEY" ] && [ -n "$TRINO_S3_SECRET_KEY" ] || {
  echo "trino-iceberg.properties must contain TRINO_S3_ACCESS_KEY= and TRINO_S3_SECRET_KEY= lines" >&2
  exit 1
}
export TRINO_S3_ACCESS_KEY TRINO_S3_SECRET_KEY
exec /usr/lib/trino/bin/launcher run --etc-dir /etc/trino
