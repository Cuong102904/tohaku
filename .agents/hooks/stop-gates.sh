#!/usr/bin/env bash
# Antigravity Stop hook wrapper around scripts/check-gates.sh.
# Reads Antigravity Stop JSON on stdin and emits {"decision": "continue", "reason": ...} on failure.
set -uo pipefail

command -v jq >/dev/null 2>&1 || { printf '{}\n'; exit 0; }

payload=$(cat)
continuation=$(printf '%s' "$payload" | jq -r '.continuationActive // false' 2>/dev/null || echo false)
reason=$(printf '%s' "$payload" | jq -r '.terminationReason // ""' 2>/dev/null || echo "")

# Avoid infinite loops and only gate normal turn completion.
if [[ "$continuation" == "true" || ( -n "$reason" && "$reason" != "NO_TOOL_CALL" ) ]]; then
  printf '{}\n'
  exit 0
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
if out=$("$root/scripts/check-gates.sh" --no-stdin 2>&1); then
  printf '{}\n'
else
  jq -n --arg r "$out" '{decision: "continue", reason: ("Mechanical gates failed. Fix before finishing:\n" + $r)}'
fi
exit 0
