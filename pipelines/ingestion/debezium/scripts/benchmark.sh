#!/usr/bin/env bash
# Benchmark reuses the test-stack guards: handoff, tohaku-cdc-test-* project, _test DB.
set -euo pipefail
exec bash "$(dirname "${BASH_SOURCE[0]}")/test-stack.sh" benchmark "$@"
