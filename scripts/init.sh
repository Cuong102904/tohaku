#!/usr/bin/env bash
# Session baseline for humans and coding agents.
#
# Runs only offline checks: no Docker stack is started, no database is touched,
# nothing is written outside .venv/ and uv caches. It answers one question:
# "is the repo green right now, and what can I not verify without the source?"
#
# Usage: scripts/init.sh [--quick] [--install-hooks]
#   --quick          skip unit tests (tool and lockfile checks only)
#   --install-hooks  configure local .githooks/ via scripts/setup-hooks.sh before checking
#
# Exit code: 0 when every CRITICAL check passes, 1 otherwise. BLOCKED and
# WARN items never fail the run; they are listed so nobody mistakes them for PASS.
set -uo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
quick=0
install_hooks=0
for arg in "$@"; do
  case "$arg" in
    --quick) quick=1 ;;
    --install-hooks) install_hooks=1 ;;
  esac
done

if ((install_hooks == 1)); then
  "$root/scripts/setup-hooks.sh"
fi

pass=0 fail=0 warn=0 blocked=0
report=()

record() { # status label detail
  report+=("$1|$2|$3")
  case "$1" in
    PASS) pass=$((pass + 1)) ;;
    FAIL) fail=$((fail + 1)) ;;
    WARN) warn=$((warn + 1)) ;;
    BLOCKED) blocked=$((blocked + 1)) ;;
  esac
}

check_cmd() { # label command [critical|optional]
  if command -v "$2" >/dev/null 2>&1; then
    record PASS "$1" "$(command -v "$2")"
  elif [[ ${3:-critical} == critical ]]; then
    record FAIL "$1" "'$2' not found in PATH"
  else
    record WARN "$1" "'$2' not found in PATH"
  fi
}

run_check() { # label dir command...
  local label=$1 dir=$2
  shift 2
  local out
  if out=$(cd "$dir" && "$@" 2>&1); then
    record PASS "$label" "$(printf '%s\n' "$out" | tail -n 1)"
  else
    record FAIL "$label" "$(printf '%s\n' "$out" | tail -n 5 | tr '\n' ' ')"
  fi
}

echo "tohaku baseline @ $(git -C "$root" rev-parse --short HEAD 2>/dev/null || echo no-git)" \
  "on $(git -C "$root" rev-parse --abbrev-ref HEAD 2>/dev/null || echo ?)"

# --- tools -------------------------------------------------------------------
check_cmd "tool: git" git
check_cmd "tool: uv" uv
check_cmd "tool: docker" docker optional
if command -v docker >/dev/null 2>&1; then
  if docker compose version >/dev/null 2>&1; then
    record PASS "tool: docker compose" "$(docker compose version --short 2>/dev/null)"
  else
    record WARN "tool: docker compose" "plugin missing; stack and promtool checks cannot run"
  fi
fi

# --- repo state --------------------------------------------------------------
if [[ -n $(git -C "$root" status --porcelain 2>/dev/null) ]]; then
  record WARN "git: working tree" "uncommitted changes present (agents must not overwrite them)"
else
  record PASS "git: working tree" "clean"
fi

hooks_path=$(git -C "$root" config --get core.hooksPath 2>/dev/null || true)
if [[ "$hooks_path" == ".githooks" ]]; then
  record PASS "git: hooksPath" ".githooks"
else
  record WARN "git: hooksPath" "not configured (run: scripts/setup-hooks.sh or scripts/init.sh --install-hooks)"
fi

if [[ -f $root/.env ]]; then
  record PASS "config: .env" "present"
else
  record WARN "config: .env" "missing; cp .env.example .env (needed by the source-overlay unit test)"
fi

# --- python projects ---------------------------------------------------------
if command -v uv >/dev/null 2>&1; then
  for proj in simulator pipelines/ingestion/debezium pipelines/orchestration/dagster; do
    run_check "lock: $proj" "$root/$proj" uv lock --check
  done

  if ((quick == 0)); then
    run_check "unit: simulator" "$root" \
      uv run --project simulator pytest simulator/tests/unit -q
    if [[ -f $root/.env ]]; then
      run_check "unit: debezium" "$root" \
        uv run --project pipelines/ingestion/debezium pytest pipelines/ingestion/debezium/tests/unit -q
    else
      record BLOCKED "unit: debezium" "needs .env (docker compose config in test_source_overlay.py)"
    fi
    run_check "unit: dagster (lake)" "$root" \
      uv run --project pipelines/orchestration/dagster pytest pipelines/orchestration/dagster/tests/unit -q
  fi
fi

# --- things this script deliberately does not verify -------------------------
if [[ -n ${TOHAKU_SOURCE_HANDOFF_FILE:-} && -f ${TOHAKU_SOURCE_HANDOFF_FILE:-} ]]; then
  record WARN "source handoff" "file present; run pipelines/ingestion/debezium/scripts/test-stack.sh source"
else
  record BLOCKED "source handoff" "no OLTP source handed over; CDC acceptance cases cannot be verified (docs/STATUS.md)"
fi
record BLOCKED "integration + stack tests" "not run here; lake-integration.yml runs them in CI (nightly); local: see simulator/README.md and pipelines/ingestion/debezium/scripts/test-stack.sh"

# --- report ------------------------------------------------------------------
echo
printf '%-8s %-30s %s\n' STATUS CHECK DETAIL
for line in "${report[@]}"; do
  IFS='|' read -r s l d <<<"$line"
  printf '%-8s %-30s %s\n' "$s" "$l" "$d"
done
echo
echo "PASS=$pass FAIL=$fail WARN=$warn BLOCKED=$blocked"
if ((fail > 0)); then
  echo "RESULT: RED (fix FAIL items before starting new work)"
  exit 1
fi
echo "RESULT: GREEN (offline baseline). BLOCKED items are unverified, not passing."
