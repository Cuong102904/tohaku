#!/usr/bin/env bash
# Antigravity PostToolUse(write_file) hook: reminds the agent to run plan-critic
# after writing a spec or plan under docs/superpowers/.
set -uo pipefail

command -v jq >/dev/null 2>&1 || { printf '{}\n'; exit 0; }

f=$(jq -r '.toolCall.args.Path // empty' 2>/dev/null || true)
case "${f//\\//}" in
  */docs/superpowers/specs/*.md|*/docs/superpowers/plans/*.md)
    jq -n --arg f "$f" '{
      overwriteResult: ("File " + $f + " vừa được ghi. Trước khi trình bày cho người dùng: đọc docs/agents/plan-critic.md và gọi subagent plan-critic review file này, sửa mọi BLOCKER và MAJOR, tối đa 2 vòng. Sau đó báo cho người dùng VERDICT, những gì đã sửa, và mục UNVERIFIED.")
    }' ;;
  *)
    printf '{}\n' ;;
esac
exit 0
