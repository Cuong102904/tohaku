"""The marts layer is wired in without touching recon (spec 2026-12-08-fee-margin, Task 3)."""

import re
from pathlib import Path

import yaml

from tohaku_lake.sources import qualified

REPO = Path(__file__).resolve().parents[5]
DBT_PROJECT = REPO / "pipelines" / "transform" / "dbt"


def _marts_config() -> dict:
    project = yaml.safe_load((DBT_PROJECT / "dbt_project.yml").read_text(encoding="utf-8"))
    return project["models"]["tohaku_lake"]["marts"]


def test_marts_use_their_own_schema_and_the_fee_tag_not_recon():
    config = _marts_config()
    assert config["+schema"] == "marts"
    # Tags add up in dbt: `fee` is set on the four fee models only, never on the whole folder.
    assert "+tags" not in config
    assert config["fee_cost"]["+tags"] == ["fee"]
    assert config["fee_variance"]["+tags"] == ["fee"]
    assert config["fee_revenue"]["+tags"] == ["fee"]
    assert config["fee_margin_daily"]["+tags"] == ["fee"]
    assert config["perf"]["+tags"] == ["perf"]


def test_marts_are_rebuilt_in_full_by_default():
    config = _marts_config()
    assert config["+materialized"] == "table"
    assert config["+on_table_exists"] == "replace"


def test_lakekeeper_bootstrap_creates_marts():
    script = (REPO / "infra" / "services" / "lakekeeper" / "bootstrap.sh").read_text(
        encoding="utf-8"
    )
    assert 'namespaces="raw events core marts"' in script


def test_no_model_outside_marts_carries_the_fee_tag():
    for path in (DBT_PROJECT / "models").rglob("*.sql"):
        if "marts" in path.parts:
            continue
        assert not re.search(
            r"tags\s*=\s*\[[^\]]*['\"]fee['\"]", path.read_text(encoding="utf-8")
        ), path


def test_qualified_accepts_the_marts_layer():
    assert qualified("marts", "fee_cost", "p_") == 'iceberg.p_marts."fee_cost"'
