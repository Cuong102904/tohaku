from __future__ import annotations

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[5]
SCRIPT = ROOT / "scripts" / "check-new-comments.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("check_new_comments", SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_blocks_narrating_comments_in_py_sh_yaml_sql() -> None:
    mod = _load_module()
    assert mod.is_forbidden_comment("a.py", "    # filter valid rows")
    assert mod.is_forbidden_comment("a.py", "x = 1  # set default")
    assert mod.is_forbidden_comment("a.sh", "# stop the connector")
    assert mod.is_forbidden_comment("a.sh", "echo ok  # trailing note")
    assert mod.is_forbidden_comment("a.yml", "  # Schema mismatch test")
    assert mod.is_forbidden_comment("a.yml", "interval: 4m  # poll every 4m")
    assert mod.is_forbidden_comment("a.sql", "    -- convert minor units")
    assert mod.is_forbidden_comment("a.sql", "SELECT 1  -- trailing note")


def test_allows_why_tooling_directives_and_non_comment_tokens() -> None:
    mod = _load_module()
    assert not mod.is_forbidden_comment("a.py", "#!/usr/bin/env python3")
    assert not mod.is_forbidden_comment("a.py", "    # WHY: Linux fork() inherits parent ru_maxrss")
    assert not mod.is_forbidden_comment("a.py", "x = 1  # WHY: sentinel value")
    assert not mod.is_forbidden_comment("a.py", "x = 1  # noqa: E501")
    assert not mod.is_forbidden_comment("a.py", "x = 1  # type: ignore[arg-type]")
    assert not mod.is_forbidden_comment("a.py", "    # fmt: off")
    assert not mod.is_forbidden_comment("a.py", 'url = "https://example.com/#anchor"')
    assert not mod.is_forbidden_comment("a.sh", 'echo "${#arr[@]}" "$#"')
    assert not mod.is_forbidden_comment("a.yml", 'color: "#ffffff"')
    assert not mod.is_forbidden_comment("a.sql", "    -- WHY: preserve sign before subtracting")
    assert not mod.is_forbidden_comment("a.sql", "SELECT 1  -- noqa: LT05")
    assert not mod.is_forbidden_comment("a.sql", "SELECT 'a -- b'")


def test_scan_unified_diff_only_flags_added_lines() -> None:
    mod = _load_module()
    diff = "\n".join(
        [
            "diff --git a/foo.py b/foo.py",
            "--- a/foo.py",
            "+++ b/foo.py",
            "@@ -1,2 +1,4 @@",
            " # existing untouched comment",
            "-# removed old comment",
            "+# newly added narrating comment",
            "+# WHY: justified invariant",
            "+x = 1",
        ]
    )
    assert mod.scan_unified_diff(diff) == [("foo.py", 2, "# newly added narrating comment")]
