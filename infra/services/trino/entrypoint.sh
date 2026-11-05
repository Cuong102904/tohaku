#!/bin/sh
# Load the S3 key pair for the iceberg catalog from the secret file (KEY=VALUE lines) into the
# environment, so iceberg.properties can use ${ENV:...}. Then run the stock Trino launcher.
set -eu
set -a
. /run/secrets/trino-iceberg.properties
set +a
exec /usr/lib/trino/bin/launcher run --etc-dir /etc/trino
