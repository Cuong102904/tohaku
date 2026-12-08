#!/usr/bin/env bash
# PostToolUse(Write): after a spec or plan under docs/superpowers is written, tell the agent to run
# the plan-critic subagent before presenting it. Claude Code only; other agents rely on AGENTS.md.
# Never blocks other files. Needs jq; without it the hook stays silent instead of failing.
command -v jq >/dev/null 2>&1 || exit 0
f=$(jq -r '.tool_input.file_path // empty' 2>/dev/null) || exit 0
case "${f//\\//}" in
  */docs/superpowers/specs/*.md|*/docs/superpowers/plans/*.md)
    jq -n --arg f "$f" '{
      decision: "block",
      reason: ("File " + $f + " vừa được ghi. Trước khi trình bày cho người dùng: gọi subagent plan-critic review file này, sửa mọi BLOCKER và MAJOR bằng Edit, tối đa 2 vòng. Sau đó báo cho người dùng VERDICT, những gì đã sửa, và mục UNVERIFIED.")
    }' ;;
esac
exit 0
