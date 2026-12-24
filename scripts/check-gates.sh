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
# Pass --no-stdin (e.g. from .githooks/pre-commit) to skip stdin reading and avoid the 1s wait.
no_stdin=0
[[ ${1:-} == "--no-stdin" ]] && no_stdin=1
payload=""
if ((no_stdin == 0)); then
  [[ -t 0 ]] || IFS= read -r -t 1 -d '' payload || true
  [[ $payload =~ \"stop_hook_active\"[[:space:]]*:[[:space:]]*true ]] && exit 0
fi

# Nothing Python/config/dbt changed: nothing to gate. dbt models are .sql, policy files are .yaml.
[[ -z $(git status --porcelain -- '*.py' '*.toml' '*.yml' '*.yaml' '*.sql' '*.sh' 2>/dev/null) ]] && exit 0

fail=0
run() { # label command...
  local label=$1 out
  shift
  if ! out=$("$@" 2>&1); then
    printf 'GATE FAILED: %s\n%s\n\n' "$label" "$(printf '%s\n' "$out" | tail -n 25)" >&2
    fail=1
  fi
}

run "no unapproved inline comments in diff (use '# WHY:' or '-- WHY:' only for non-obvious invariants)" \
  python3 "$root/scripts/check-new-comments.py"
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

for proj in simulator pipelines/ingestion/debezium pipelines/orchestration/dagster; do
  if [[ -n $(git status --porcelain -- "$proj" 2>/dev/null) ]]; then
    run "unit tests $proj" \
      uv run --project "$proj" pytest "$proj/tests/unit" -q
  fi
done
if [[ -n $(git status --porcelain -- scripts/check-new-comments.py 2>/dev/null) ]]; then
  run "unit tests check-new-comments" \
    uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit/test_check_new_comments.py -q
fi

# Same offline check as CI job dbt-parse (lake.yml): renders the profile, opens no connection
# (port 1 fails loudly). Runs only when the dbt project changed. Idempotency and row counts need
# the lake stack, so they live in pipelines/orchestration/dagster/tests/integration/test_dbt_*.
if [[ -n $(git status --porcelain -- pipelines/transform/dbt 2>/dev/null) ]]; then
  dbt_tmp=$(mktemp -d)
  trap 'rm -rf "$dbt_tmp"' EXIT
  cp pipelines/transform/dbt/profiles.yml.example "$dbt_tmp/profiles.yml"
  run "dbt parse (offline; same as CI dbt-parse)" \
    env DBT_SEND_ANONYMOUS_USAGE_STATS=false TOHAKU_TRINO_PORT=1 \
    uv run --project pipelines/orchestration/dagster dbt parse \
    --project-dir pipelines/transform/dbt --profiles-dir "$dbt_tmp" \
    --target-path "$dbt_tmp/target" --no-partial-parse
fi

((fail)) && exit 2
exit 0
