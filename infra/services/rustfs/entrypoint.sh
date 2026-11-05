#!/bin/sh
# Export the RustFS root credential from the two-line secret file, then run the stock entrypoint.
set -eu
creds=/run/secrets/rustfs-root
RUSTFS_ACCESS_KEY=$(sed -n 's/^access-key=//p' "$creds")
RUSTFS_SECRET_KEY=$(sed -n 's/^secret-key=//p' "$creds")
export RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY
exec /entrypoint.sh "$@"
