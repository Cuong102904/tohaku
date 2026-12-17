"""Wiring of the S10 performance marts in the dbt project (spec 2026-12-10-perf-analytics, no stack)."""

import json
import os
import re
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[5]
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"
_VOCAB = {"customer_card", "issuer", "fraud_suspect", "authentication", "technical"}
# Codes the simulator deliberately leaves out of the gateway map (docs/05 section 10.3): the marts
# must report them as `unclassified`, so the seed must not know them.
_UNMAPPED = {
    ("ibis", "77"),
    ("ibis", "88"),
    ("heron", "card_declined/reenter_transaction"),
    ("heron", "card_declined/unknown_q7"),
    ("kestrel", "Refused 913"),
    ("kestrel", "Refused 950"),
}


def _project() -> dict:
    return yaml.safe_load((DBT_PROJECT / "dbt_project.yml").read_text(encoding="utf-8"))


def _seed_rows() -> list[dict[str, str]]:
    """Rows of core.perf_error_group (inline VALUES of the model)."""
    sql = (DBT_PROJECT / "models" / "core" / "perf_error_group.sql").read_text(encoding="utf-8")
    pattern = r"\(\s*'([^']*)',\s*'([^']*)',\s*'([^']*)',\s*'([^']*)'\s*\)"
    return [
        dict(zip(("connector", "error_code", "error_group", "error_hardness"), m, strict=True))
        for m in re.findall(pattern, sql.split("FROM (VALUES", 1)[1])
    ]


def test_error_groups_are_well_formed_and_leave_unmapped_codes_out():
    rows = _seed_rows()
    assert len(rows) == 36
    keys = [(r["connector"], r["error_code"]) for r in rows]
    assert len(keys) == len(set(keys))
    assert {r["connector"] for r in rows} <= {"ibis", "heron", "kestrel"}
    assert {r["error_group"] for r in rows} <= _VOCAB
    assert {r["error_hardness"] for r in rows} <= {"soft", "hard"}
    assert not set(keys) & _UNMAPPED


def test_perf_models_and_seed_carry_the_perf_tag_and_fee_models_keep_fee():
    models = _project()["models"]["tohaku_lake"]
    assert models["marts"]["perf"]["+tags"] == ["perf"]
    assert models["marts"]["fee_cost"]["+tags"] == ["fee"]
    assert models["marts"]["fee_variance"]["+tags"] == ["fee"]
    assert "+tags" not in models["marts"]
    for name in ("attempt_current", "intent_current", "perf_error_group"):
        assert models["core"][name]["+tags"] == ["perf"]
    assert not (DBT_PROJECT / "seeds" / "perf_error_group.csv").exists(), (
        "a second seed load fails on Lakekeeper (drop then create); the table is a model"
    )


def _ls(tmp_path: Path, *args: str) -> set[str]:
    """Unique ids selected by ``dbt ls`` (offline parse; port 1 fails any connection attempt)."""
    from dbt.cli.main import dbtRunner

    profiles = tmp_path / "profiles"
    profiles.mkdir(exist_ok=True)
    (profiles / "profiles.yml").write_text(
        (DBT_PROJECT / "profiles.yml.example").read_text(encoding="utf-8"), encoding="utf-8"
    )
    os.environ["TOHAKU_TRINO_PORT"] = "1"
    result = dbtRunner().invoke(
        [
            "ls",
            "--resource-type",
            "all",
            "--output",
            "json",
            "--output-keys",
            "unique_id",
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(profiles),
            "--target-path",
            str(tmp_path / "target"),
            "--no-partial-parse",
            *args,
        ]
    )
    assert result.success, result.exception
    return {json.loads(line)["unique_id"] for line in result.result if line.startswith("{")}


def test_perf_selection_has_error_groups_and_currents_and_lake_dbt_has_neither(tmp_path):
    perf = _ls(tmp_path, "--select", "tag:perf")
    assert "model.tohaku_lake.perf_error_group" in perf
    assert "model.tohaku_lake.attempt_current" in perf
    assert "model.tohaku_lake.intent_current" in perf
    lake = _ls(tmp_path, "--select", "events core", "--exclude", "tag:recon tag:perf")
    assert not lake & {
        "model.tohaku_lake.perf_error_group",
        "model.tohaku_lake.attempt_current",
        "model.tohaku_lake.intent_current",
    }
    fee = _ls(tmp_path, "--select", "tag:fee")
    assert not fee & perf
