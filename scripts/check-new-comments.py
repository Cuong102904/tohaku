#!/usr/bin/env python3
"""Fail if newly added lines in code/config diffs contain unapproved inline comments."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

HASH_EXTS = {".py", ".sh", ".yml", ".yaml"}
SQL_EXTS = {".sql"}
ALL_EXTS = HASH_EXTS | SQL_EXTS

ALLOWED_HASH_RE = re.compile(
    r"^#(?:"
    r"!|"
    r"\s*(?:WHY:|noqa\b|type:\s*|fmt:\s*|pragma:\s*|ruff:\s*|pylint:\s*|isort:\s*|pyright:\s*)"
    r")"
)
ALLOWED_SQL_RE = re.compile(r"^--\s*(?:WHY:|noqa\b)")
HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")


def is_forbidden_comment(path: str, line: str) -> bool:
    ext = Path(path).suffix.lower()
    stripped = line.lstrip()
    if ext in HASH_EXTS:
        return stripped.startswith("#") and not ALLOWED_HASH_RE.match(stripped)
    if ext in SQL_EXTS:
        return stripped.startswith("--") and not ALLOWED_SQL_RE.match(stripped)
    return False


def scan_unified_diff(diff_text: str) -> list[tuple[str, int, str]]:
    violations: list[tuple[str, int, str]] = []
    current_file: str | None = None
    line_no = 0
    for raw in diff_text.splitlines():
        if raw.startswith("+++ b/"):
            current_file = raw[6:]
            continue
        if raw.startswith("+++ /dev/null"):
            current_file = None
            continue
        m = HUNK_RE.match(raw)
        if m:
            line_no = int(m.group(1))
            continue
        if current_file is None:
            continue
        if raw.startswith("+") and not raw.startswith("+++"):
            content = raw[1:]
            if is_forbidden_comment(current_file, content):
                violations.append((current_file, line_no, content.strip()))
            line_no += 1
        elif not raw.startswith("-"):
            line_no += 1
    return violations


def scan_untracked_file(path: Path) -> list[tuple[str, int, str]]:
    if path.suffix.lower() not in ALL_EXTS or not path.is_file():
        return []
    violations: list[tuple[str, int, str]] = []
    for idx, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
        if is_forbidden_comment(str(path), line):
            violations.append((str(path), idx, line.strip()))
    return violations


def main() -> int:
    diff = subprocess.run(
        ["git", "diff", "-U0", "HEAD", "--", "*.py", "*.sh", "*.yml", "*.yaml", "*.sql"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    violations = scan_unified_diff(diff)

    untracked = subprocess.run(
        [
            "git",
            "ls-files",
            "--others",
            "--exclude-standard",
            "--",
            "*.py",
            "*.sh",
            "*.yml",
            "*.yaml",
            "*.sql",
        ],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.splitlines()
    for rel in untracked:
        violations.extend(scan_untracked_file(Path(rel)))

    if not violations:
        return 0

    for file_path, line_no, text in violations:
        print(f"{file_path}:{line_no}: {text}", file=sys.stderr)
    print(
        "\nRemove redundant inline comments; let code, names, and tests speak for themselves.\n"
        "Only keep a comment for a non-obvious external constraint or invariant, prefixed with "
        "`# WHY:` (or `-- WHY:` in SQL).",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
