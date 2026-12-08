#!/usr/bin/env bash
# Fast mechanical gates that must be green before an agent reports "done".
# Run by the Stop hook in .claude/settings.json and usable by hand. Exit 2 = blocked, with
# the reason on stderr (the agent reads it and fixes the cause). Heavy checks (unit,
# integration) stay in CI and scripts/init.sh.
set -uo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root" || exit 0

# The Claude Code Stop hook re-runs after the agent tried to fix; never loop forever.
# stdin is read with a timeout so other agents or a plain shell never hang here.
payload=""
[[ -t 0 ]] || IFS= read -r -t 1 -d '' payload || true
[[ $payload =~ \"stop_hook_active\"[[:space:]]*:[[:space:]]*true ]] && exit 0

# Nothing Python/config changed: nothing to gate.
[[ -z $(git status --porcelain -- '*.py' '*.toml' '*.yml' 2>/dev/null) ]] && exit 0

fail=0
run() { # label command...
  local label=$1 out
  shift
  if ! out=$("$@" 2>&1); then
    printf 'GATE FAILED: %s\n%s\n\n' "$label" "$(printf '%s\n' "$out" | tail -n 25)" >&2
    fail=1
  fi
}

for proj in simulator pipelines/ingestion/debezium pipelines/orchestration/dagster; do
  run "ruff check $proj (module boundaries live in its pyproject: banned-api)" \
    uv run --project "$proj" --group lint ruff check "$proj"
done
# simulator is not format-enforced yet (see simulator.yml)
for proj in pipelines/ingestion/debezium pipelines/orchestration/dagster; do
  run "ruff format $proj (fix with: uv run --project $proj ruff format $proj)" \
    uv run --project "$proj" ruff format --check "$proj"
done
run "no sensitive column captured (column-policy.yaml)" \
  uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit/test_policy.py -q

((fail)) && exit 2
exit 0
