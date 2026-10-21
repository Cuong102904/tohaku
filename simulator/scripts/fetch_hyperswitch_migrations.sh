#!/usr/bin/env bash
# Download Hyperswitch v1 migrations at the pinned commit into .data/vendor (never committed).
set -euo pipefail

COMMIT=1592793d526a62dc08e70f4480ea16eed1728301
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DEST="$ROOT/.data/vendor/hyperswitch"

if [ -f "$DEST/COMMIT" ] && [ "$(cat "$DEST/COMMIT")" = "$COMMIT" ]; then
  echo "migrations already fetched at $COMMIT"
  exit 0
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
git -C "$TMP" init -q
git -C "$TMP" remote add origin https://github.com/juspay/hyperswitch.git
git -C "$TMP" sparse-checkout set --no-cone /migrations/
git -C "$TMP" fetch -q --depth 1 origin "$COMMIT"
git -C "$TMP" checkout -q FETCH_HEAD

rm -rf "$DEST"
mkdir -p "$DEST"
mv "$TMP/migrations" "$DEST/migrations"
echo "$COMMIT" > "$DEST/COMMIT"
echo "fetched $(ls "$DEST/migrations" | wc -l) migrations at $COMMIT"
