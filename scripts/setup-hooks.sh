#!/usr/bin/env bash
# Configure local git hooks (.githooks/) and lock down push to 'origin'.
# Safe to re-run (idempotent).
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

chmod +x .githooks/pre-commit .githooks/commit-msg .githooks/pre-push
git config core.hooksPath .githooks

if git remote get-url origin >/dev/null 2>&1; then
  git remote set-url --push origin no_push
  echo "Configured: core.hooksPath=.githooks, origin push URL=no_push"
else
  echo "Configured: core.hooksPath=.githooks (no 'origin' remote found)"
fi
