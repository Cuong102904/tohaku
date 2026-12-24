"""Static repository contract guards (ADR numbering, agent hooks, CI triggers)."""

import json
import os
import re
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[5]


def test_adr_filenames_have_unique_numeric_prefixes_and_no_stale_012_ibis_refs():
    decisions_dir = REPO / "docs" / "decisions"
    adr_files = sorted(p for p in decisions_dir.iterdir() if re.match(r"^\d{3}-.*\.md$", p.name))
    assert adr_files
    prefixes = [p.name[:3] for p in adr_files]
    assert len(prefixes) == len(set(prefixes)), f"duplicate ADR numeric prefixes: {prefixes}"

    assert not (decisions_dir / "012-ibis-cost-region-independent.md").exists()
    assert (decisions_dir / "015-ibis-cost-region-independent.md").is_file()

    for md_file in (REPO / "docs").rglob("*.md"):
        assert "012-ibis-cost-region-independent" not in md_file.read_text(encoding="utf-8"), (
            f"stale 012-ibis-cost-region-independent reference in {md_file.relative_to(REPO)}"
        )


def test_agent_hooks_commands_resolve_to_executable_files():
    hooks_cfg = json.loads((REPO / ".agents" / "hooks.json").read_text(encoding="utf-8"))
    commands: list[str] = []
    for events in hooks_cfg.values():
        for entries in events.values():
            for entry in entries:
                if "command" in entry:
                    commands.append(entry["command"])
                for nested in entry.get("hooks", ()):
                    if "command" in nested:
                        commands.append(nested["command"])

    assert commands
    for cmd in commands:
        target = (REPO / cmd).resolve()
        assert target.is_file(), f"hook command does not exist: {cmd}"
        assert os.access(target, os.X_OK), f"hook command is not executable: {cmd}"


def test_lake_workflow_triggers_on_debezium_changes():
    workflow = yaml.safe_load((REPO / ".github" / "workflows" / "lake.yml").read_text())
    on_block = workflow.get("on") if "on" in workflow else workflow[True]
    assert "pipelines/ingestion/debezium/**" in on_block["pull_request"]["paths"]
    assert "pipelines/ingestion/debezium/**" in on_block["push"]["paths"]
