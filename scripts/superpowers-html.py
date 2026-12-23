#!/usr/bin/env python3
"""Render Superpowers specs and plans (docs/superpowers/{specs,plans}/*.md) to self-contained HTML.

The .md file stays the source of truth. Each render writes <name>.html next to it: one file with
inline CSS/JS (a vendored copy of marked, MIT) and the markdown embedded as JSON, so it opens
offline from file:// with no CDN and no fetch. The .html files are git-ignored.

Usage:
  python3 scripts/superpowers-html.py                 # render every spec and plan
  python3 scripts/superpowers-html.py FILE.md ...     # render these files
  python3 scripts/superpowers-html.py --open FILE.md  # render, then open in the browser
  python3 scripts/superpowers-html.py --hook          # Claude Code PostToolUse hook (JSON on stdin)

Standard library only. Rendering is deterministic: the same .md gives byte-identical .html.
"""

from __future__ import annotations

import argparse
import html
import json
import re
import sys
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ASSETS = Path(__file__).resolve().parent / "superpowers-html"
DOC_DIRS = ("docs/superpowers/specs", "docs/superpowers/plans")
PLACEHOLDER = re.compile(r"__(TITLE|SOURCE|DOC|MARKED)__")


def is_doc(path: Path) -> bool:
    """True for a .md file directly under one of DOC_DIRS."""
    try:
        rel = path.resolve().relative_to(ROOT)
    except ValueError:
        return False
    return path.suffix == ".md" and rel.parent.as_posix() in DOC_DIRS


def title_of(markdown: str, fallback: str) -> str:
    match = re.search(r"^#\s+(.+?)\s*#*\s*$", markdown, re.MULTILINE)
    return match.group(1) if match else fallback


def render(md_path: Path) -> Path:
    """Write md_path's HTML twin and return its path. Skips the write if nothing changed."""
    markdown = md_path.read_text(encoding="utf-8")
    try:
        source = md_path.resolve().relative_to(ROOT).as_posix()
    except ValueError:
        source = md_path.name
    # JSON inside <script>: escape "<" so "</script>" in the document cannot close the tag.
    doc_json = json.dumps(markdown, ensure_ascii=False).replace("<", "\\u003c")
    values = {
        "TITLE": html.escape(title_of(markdown, md_path.stem)),
        "SOURCE": html.escape(source),
        "DOC": doc_json,
        "MARKED": (ASSETS / "marked.umd.js").read_text(encoding="utf-8"),
    }
    template = (ASSETS / "template.html").read_text(encoding="utf-8")
    # One pass, so placeholder-like text inside the values is never substituted again.
    page = PLACEHOLDER.sub(lambda m: values[m.group(1)], template)

    out = md_path.with_suffix(".html")
    if not out.exists() or out.read_text(encoding="utf-8") != page:
        tmp = out.with_name(out.name + ".tmp")
        tmp.write_text(page, encoding="utf-8")
        tmp.replace(out)
    return out


def from_hook() -> list[Path]:
    """Paths from a Claude Code PostToolUse payload, filtered to spec/plan files."""
    try:
        payload = json.load(sys.stdin)
    except (json.JSONDecodeError, ValueError):
        return []
    file_path = (payload.get("tool_input") or {}).get("file_path")
    if not file_path:
        return []
    path = Path(file_path)
    return [path] if is_doc(path) and path.exists() else []


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("files", nargs="*", type=Path, help="markdown files (default: all specs and plans)")
    parser.add_argument("--open", action="store_true", help="open the rendered file(s) in the browser")
    parser.add_argument("--hook", action="store_true", help="read a Claude Code hook payload on stdin")
    args = parser.parse_args()

    if args.hook:
        files = from_hook()
    elif args.files:
        files = args.files
    else:
        files = sorted(p for d in DOC_DIRS for p in (ROOT / d).glob("*.md"))

    for md_path in files:
        if md_path.suffix != ".md" or not md_path.is_file():
            print(f"skip (not a .md file): {md_path}", file=sys.stderr)
            continue
        out = render(md_path)
        if not args.hook:
            print(out.relative_to(ROOT) if out.is_relative_to(ROOT) else out)
        if args.open:
            webbrowser.open(out.resolve().as_uri())
    return 0


if __name__ == "__main__":
    sys.exit(main())
