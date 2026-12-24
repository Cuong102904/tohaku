---
name: code-comments
description: Guidance on when to write, keep, or delete code comments during implementation and code review. Prefer self-explanatory code over narrating logic; keep only non-obvious invariants, external constraints, or spec references.
---

# code-comments

Use this skill when writing new code, reviewing diffs, or cleaning up comments before handoff.

## Core Rule

**Read and write self-explanatory code instead of narrating logic with comments.** Commented-out code is blocked mechanically by Ruff `ERA001` in `pyproject.toml` and `scripts/check-gates.sh`.

## When NOT to Write (or When to Delete) a Comment

Delete or omit a comment when it:
- Restates *what* the next line/block does (e.g., `# filter valid rows`, `# convert minor units to VND`, `# return early if empty`).
- Explains a bug fix in the diff that already belongs in the commit message or regression test name.
- Repeats information already clear from function/variable names, type annotations, SQL CTE names, or assertions.
- Leaves commented-out code behind (delete it; git history preserves it).

## When a Comment IS Justified

Keep or write a concise English comment **only** when removing it would hide a non-obvious *why* that cannot be expressed cleanly in code:
- **External / runtime quirks:** OS, library, or engine workarounds (e.g., Trino memory limits, Linux `fork()` / `VmHWM` behavior, Kafka Connect state transitions).
- **Non-obvious invariants or ordering constraints:** why two steps must run in a specific order, or why a seemingly redundant guard prevents data corruption.
- **Spec / ADR pointers:** short reference to a business decision (e.g., `docs/decisions/014`, `spec §4.2`) when the rule looks arbitrary in isolation.
- **Tooling directives:** shebangs (`#!`), `# noqa`, `# type: ignore`, `# pragma: no cover`.

## Pre-Handoff Diff Check

Before committing or opening a PR, inspect added comment lines in your diff:
1. For each added `#` or `--` line, ask: *"If I delete this line, would a careful engineer reading the code and tests miss a non-obvious constraint?"*
2. If **no**, delete the comment.
3. Run `scripts/check-gates.sh` (which runs Ruff `ERA001`) to verify zero commented-out code remains.
