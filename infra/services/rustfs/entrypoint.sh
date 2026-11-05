#!/bin/sh
# Export the RustFS root credential from the two-line secret file, then run the stock entrypoint.
# Fails loudly on a malformed file: RustFS would otherwise fall back to its built-in default credential.
set -eu
creds=${TOHAKU_RUSTFS_CREDS_FILE:-/run/secrets/rustfs-root}
RUSTFS_ACCESS_KEY=$(sed -n 's/^access-key=//p' "$creds")
RUSTFS_SECRET_KEY=$(sed -n 's/^secret-key=//p' "$creds")
[ -n "$RUSTFS_ACCESS_KEY" ] && [ -n "$RUSTFS_SECRET_KEY" ] || {
  echo "rustfs-root must contain access-key= and secret-key= lines" >&2
  exit 1
}
export RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY
exec /entrypoint.sh "$@"
